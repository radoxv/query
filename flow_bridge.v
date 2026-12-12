module query

import base.context as bctx
import base.errors
import flow
import query.columnar

struct ChannelSourceState {
mut:
	ch    flow.Channel[columnar.Batch]
	alive bool
}

// ChannelBatchSource bridges an owned cloned handle of flow.Channel[columnar.Batch]
// stored in an address-stable heap state block into flow.SourceRef[columnar.Batch].
// Single owner; call destroy() idempotently AFTER all plans/cursors using as_source_ref() finish.
pub struct ChannelBatchSource {
mut:
	state &ChannelSourceState = unsafe { nil }
}

// new_channel_batch_source clones a ref-counted handle from ch into address-stable state.
pub fn new_channel_batch_source(ch &flow.Channel[columnar.Batch]) !ChannelBatchSource {
	if ch == unsafe { nil } || ch.cap() <= 0 {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized flow channel')
	}
	mut cloned := ch.clone_handle() or {
		errors.destroy_error(err)
		return errors.new_literal(err_uninitialized, .invalid_input, 'failed to clone flow channel handle')
	}
	mut st := unsafe { &ChannelSourceState(vcalloc(int(sizeof(ChannelSourceState)))) }
	if st == unsafe { nil } {
		cloned.destroy()
		return errors.new_literal(err_limit_exceeded, .unavailable, 'channel source allocation failed')
	}
	st.ch = cloned
	st.alive = true
	return ChannelBatchSource{
		state: st
	}
}

fn channel_batch_source_next(mut ctx bctx.Context, user_data voidptr) !(columnar.Batch, bool) {
	if user_data == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'nil channel source')
	}
	mut st := unsafe { &ChannelSourceState(user_data) }
	if !st.alive {
		return errors.new_literal(err_closed, .closed, 'channel batch source destroyed')
	}
	return st.ch.recv(mut ctx)
}

// as_source_ref returns a zero-boxing flow.SourceRef[columnar.Batch] bound to the
// address-stable heap state (immune to moving the ChannelBatchSource struct by value).
pub fn (s &ChannelBatchSource) as_source_ref() !flow.SourceRef[columnar.Batch] {
	if s.state == unsafe { nil } || !s.state.alive {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized channel source')
	}
	return flow.new_source_ref[columnar.Batch](channel_batch_source_next, voidptr(s.state))
}

// destroy releases the cloned channel handle and heap state block idempotently.
pub fn (mut s ChannelBatchSource) destroy() {
	if s.state != unsafe { nil } {
		s.state.alive = false
		s.state.ch.destroy()
		unsafe { free(s.state) }
		s.state = unsafe { nil }
	}
}

// drain_and_destroy_channel drains all queued columnar.Batch items from ch,
// destroys each batch to prevent leaks under -gc none, and destroys ch.
// Returns the number of drained batches.
pub fn drain_and_destroy_channel(mut ch flow.Channel[columnar.Batch]) int {
	if ch.cap() <= 0 {
		return 0
	}
	mut drained := 0
	for {
		res := ch.try_recv() or {
			errors.destroy_error(err)
			break
		}
		if res.status != .item {
			break
		}
		mut b := res.value
		b.destroy()
		drained++
	}
	ch.destroy()
	return drained
}

// execute_to_channel streams bounded output batches from plan into ch obeying close_policy.
// Handles every flow.SendResult outcome with 0 leaks:
// - .accepted: ownership transfers to ch; any evicted batch (.drop_oldest) is destroyed.
// - .dropped_newest: unsent batch is destroyed immediately and counted in batches_dropped.
// - send error (.fail_fast full / closed / canceled): unsent batch is destroyed before returning error.
pub fn execute_to_channel(mut ctx bctx.Context, plan &Plan, cfg ExecConfig, mut ch flow.Channel[columnar.Batch], close_policy ChannelClosePolicy) !ExecStats {
	cfg.validate()!
	if close_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'channel close policy must not be unset')
	}
	if plan == unsafe { nil } || !plan.is_valid() || ch.cap() <= 0 {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan or channel')
	}
	check_ctx_ready(&ctx)!
	mut cur := plan.execute(mut ctx, cfg)!
	defer {
		cur.destroy()
	}
	mut evicted := u64(0)
	mut dropped := u64(0)
	for {
		mut batch, has := cur.next(mut ctx)!
		if !has {
			break
		}
		res := ch.send(mut ctx, batch) or {
			batch.destroy()
			return err
		}
		if res.status == .dropped_newest {
			batch.destroy()
			dropped++
		} else if res.has_evicted {
			mut ev := res.evicted
			ev.destroy()
			evicted++
		}
	}
	if close_policy == .close_on_finish {
		ch.close()
	}
	st := cur.stats()
	return ExecStats{
		batches_in:        st.batches_in
		batches_out:       st.batches_out
		rows_in:           st.rows_in
		rows_out:          st.rows_out
		peak_memory_bytes: st.peak_memory_bytes
		spilled_batches:   st.spilled_batches
		spilled_bytes:     st.spilled_bytes
		batches_evicted:   evicted
		batches_dropped:   dropped
	}
}
