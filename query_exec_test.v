module query

import base.context as bctx
import base.errors
import base.resources
import codec
import codec.schema
import collections.hash
import flow
import math
import os
import query.columnar
import time

fn qe_make_i64_f64_batch(ids []i64, vals []f64, val_nulls []bool) !columnar.Batch {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'id'
			kind:        .i64_t
			requirement: .required
		},
		schema.FieldSpec{
			id:          2
			name:        'val'
			kind:        .f64_t
			requirement: .optional
		},
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := alloc_slot[schema.Schema]()!
	unsafe {
		*s = schema.new_schema('t', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
			max_fields:     8
			max_name_bytes: 32
		}) or {
			free_slot(s)
			return err
		}
	}
	defer {
		s.destroy()
		free_slot(s)
	}
	max_r := if ids.len > 0 { ids.len } else { 1 }
	mut bb := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb = columnar.new_batch_builder(s, columnar.BatchConfig{
			max_rows:         max_r
			max_string_bytes: 1024
			nan_policy:       .allow_nan
		}) or {
			free_slot(bb)
			return err
		}
	}
	defer {
		bb.destroy()
		free_slot(bb)
	}
	for i in 0 .. ids.len {
		bb.append_i64(0, ids[i])!
		if val_nulls.len > i && val_nulls[i] {
			bb.append_null(1)!
		} else {
			bb.append_f64(1, vals[i])!
		}
	}
	return bb.finish()
}

fn qe_make_kv_batch(keys []i64, key_nulls []bool, vals []i64) !columnar.Batch {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'k'
			kind:        .i64_t
			requirement: .optional
		},
		schema.FieldSpec{
			id:          2
			name:        'v'
			kind:        .i64_t
			requirement: .optional
		},
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := alloc_slot[schema.Schema]()!
	unsafe {
		*s = schema.new_schema('kv', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
			max_fields:     8
			max_name_bytes: 32
		}) or {
			free_slot(s)
			return err
		}
	}
	defer {
		s.destroy()
		free_slot(s)
	}
	max_r := if keys.len > 0 { keys.len } else { 1 }
	mut bb := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb = columnar.new_batch_builder(s, columnar.BatchConfig{
			max_rows:         max_r
			max_string_bytes: 1024
			nan_policy:       .allow_nan
		}) or {
			free_slot(bb)
			return err
		}
	}
	defer {
		bb.destroy()
		free_slot(bb)
	}
	for i in 0 .. keys.len {
		if key_nulls.len > i && key_nulls[i] {
			bb.append_null(0)!
		} else {
			bb.append_i64(0, keys[i])!
		}
		bb.append_i64(1, vals[i])!
	}
	return bb.finish()
}

fn qe_default_exec_cfg(batch_size int) ExecConfig {
	return ExecConfig{
		batch_size:          batch_size
		memory_budget_bytes: 1 << 20
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{
			k0: 0x123456789abcdef0
			k1: 0x0fedcba987654321
		}
	}
}

fn qe_default_plan_cfg(nan_pol NaNComparePolicy) PlanConfig {
	return PlanConfig{
		max_nodes:      32
		max_expr_nodes: 64
		semantics:      PlanSemantics{
			nan_policy:      nan_pol
			overflow_policy: .checked_error
		}
	}
}

fn test_cursor_bounded_eos_closed_and_plan_destroy_independence() ! {
	ids := [i64(30), 10, 50, 20, 40, 60, 70]
	vals := [f64(1), 2, 3, 4, 5, 6, 7]
	defer {
		unsafe {
			ids.free()
			vals.free()
		}
	}
	mut b := qe_make_i64_f64_batch(ids, vals, []bool{})!
	defer {
		b.destroy()
	}
	mut p := scan_batch(&b, qe_default_plan_cfg(.ieee_754))!
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut cur := p.execute(mut ctx, qe_default_exec_cfg(3))!
	defer {
		cur.destroy()
	}
	// Destroy Plan while BatchCursor is open: cursor must remain valid!
	p.destroy()

	mut sizes := []int{cap: 3}
	defer {
		unsafe { sizes.free() }
	}
	for {
		mut cb, ok := cur.next(mut ctx)!
		if !ok {
			break
		}
		assert cb.row_count() > 0 && cb.row_count() <= 3
		sizes << cb.row_count()
		cb.destroy()
	}
	assert sizes.len == 3 && sizes[0] == 3 && sizes[1] == 3 && sizes[2] == 1
	// Clean EOS repeats cleanly.
	_, ok2 := cur.next(mut ctx)!
	assert !ok2

	cur.close()
	assert cur.is_closed()
	if _, err_after := cur.next(mut ctx) {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}

	// Zero-value cursor rejects next() with err_uninitialized.
	mut zcur := BatchCursor{}
	if _, err_z := zcur.next(mut ctx) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
}

fn test_sort_nulls_order_nan_and_limit_offset() ! {
	ids := [i64(1), 2, 3, 4, 5, 6, 7]
	vals := [f64(30.0), 0.0, 10.0, 50.0, 20.0, 40.0, 0.0]
	nulls := [false, true, false, false, false, false, true]
	defer {
		unsafe {
			ids.free()
			vals.free()
			nulls.free()
		}
	}
	mut b := qe_make_i64_f64_batch(ids, vals, nulls)!
	defer {
		b.destroy()
	}
	mut p := scan_batch(&b, qe_default_plan_cfg(.ieee_754))!
	defer {
		p.destroy()
	}
	skeys := [
		SortKey{
			column:    'val'
			direction: .desc
			nulls:     .nulls_first
		},
	]
	defer {
		unsafe { skeys.free() }
	}
	p.sort(skeys)!
	p.limit(2, 3)!

	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut res := p.collect(mut ctx, qe_default_exec_cfg(4))!
	defer {
		res.destroy()
	}
	assert res.row_count() == 3
	vc := res.column[f64]('val')!
	v0, ok0 := vc.at(0)!
	v1, ok1 := vc.at(1)!
	v2, ok2 := vc.at(2)!
	assert ok0 && v0 == 50.0
	assert ok1 && v1 == 40.0
	assert ok2 && v2 == 30.0
}

fn test_exec_context_cancel_deadline_and_uninitialized() ! {
	ids := [i64(1), 2]
	vals := [f64(10), 20]
	defer {
		unsafe {
			ids.free()
			vals.free()
		}
	}
	mut b := qe_make_i64_f64_batch(ids, vals, []bool{})!
	defer {
		b.destroy()
	}
	mut p := scan_batch(&b, qe_default_plan_cfg(.ieee_754))!
	defer {
		p.destroy()
	}
	cfg := qe_default_exec_cfg(4)

	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	mut canceled, mut cancel_fn := bctx.with_cancel_bounded(mut bg, 4, 4)!
	defer {
		cancel_fn.close()
		canceled.destroy()
	}
	cancel_fn.cancel()
	if _ := p.collect(mut canceled, cfg) {
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}

	mut dl, mut dl_cancel := bctx.with_timeout_bounded(mut bg, 1 * time.millisecond, 4, 4)!
	defer {
		dl_cancel.close()
		dl.destroy()
	}
	time.sleep(5 * time.millisecond)
	if _ := p.collect(mut dl, cfg) {
		assert false
	} else {
		assert errors.code_of(err) == err_deadline_exceeded
		errors.destroy_error(err)
	}

	mut zctx := bctx.Context{}
	if _ := p.collect(mut zctx, cfg) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_context
		errors.destroy_error(err)
	}
}

fn test_hash_aggregate_and_agg_state_extreme_i64_and_moments() ! {
	keys := [i64(1), 1, 2, 0, 0, 1]
	knulls := [false, false, false, true, true, false]
	vals := [i64(10), 20, 30, 40, 50, 60]
	defer {
		unsafe {
			keys.free()
			knulls.free()
			vals.free()
		}
	}
	mut b := qe_make_kv_batch(keys, knulls, vals)!
	defer {
		b.destroy()
	}
	mut p := scan_batch(&b, qe_default_plan_cfg(.ieee_754))!
	defer {
		p.destroy()
	}
	gkeys := ['k']
	aggs := [
		AggSpec{
			kind:        .count_all
			output_name: 'cnt'
		},
		AggSpec{
			kind:        .sum
			input_col:   'v'
			output_name: 's'
		},
	]
	defer {
		unsafe {
			(&array(&gkeys)).free()
			aggs.free()
		}
	}
	p.group_by(gkeys, aggs)!
	skeys := [
		SortKey{
			column:    'k'
			direction: .asc
			nulls:     .nulls_first
		},
	]
	defer {
		unsafe { skeys.free() }
	}
	p.sort(skeys)!

	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut res := p.collect(mut ctx, qe_default_exec_cfg(2))!
	defer {
		res.destroy()
	}
	assert res.row_count() == 3
	kc := res.column[i64]('k')!
	cc := res.column[i64]('cnt')!
	sc := res.column[i64]('s')!
	_, k0_ok := kc.at(0)!
	assert !k0_ok
	c0, _ := cc.at(0)!
	s0, _ := sc.at(0)!
	assert c0 == 2 && s0 == 90
	k1, k1_ok := kc.at(1)!
	c1, _ := cc.at(1)!
	s1, _ := sc.at(1)!
	assert k1_ok && k1 == 1 && c1 == 3 && s1 == 90
	k2, k2_ok := kc.at(2)!
	c2, _ := cc.at(2)!
	s2, _ := sc.at(2)!
	assert k2_ok && k2 == 2 && c2 == 1 && s2 == 30

	// Global empty vs keyed empty
	mut eb := qe_make_kv_batch([]i64{}, []bool{}, []i64{})!
	defer {
		eb.destroy()
	}
	mut gp := scan_batch(&eb, qe_default_plan_cfg(.ieee_754))!
	defer {
		gp.destroy()
	}
	empty_keys := []string{}
	empty_aggs := [AggSpec{
		kind:        .count_all
		output_name: 'cnt'
	}]
	defer {
		unsafe { empty_aggs.free() }
	}
	gp.group_by(empty_keys, empty_aggs)!
	mut gres := gp.collect(mut ctx, qe_default_exec_cfg(4))!
	defer {
		gres.destroy()
	}
	assert gres.row_count() == 1
	gc, _ := gres.column[i64]('cnt')!.at(0)!
	assert gc == 0

	mut kp := scan_batch(&eb, qe_default_plan_cfg(.ieee_754))!
	defer {
		kp.destroy()
	}
	kp.group_by(gkeys, empty_aggs)!
	mut kres := kp.collect(mut ctx, qe_default_exec_cfg(4))!
	defer {
		kres.destroy()
	}
	assert kres.row_count() == 0

	// Extreme [max_i64, 1, -1] associative 128-bit merge
	mut a := new_agg_state(.sum, .i64_t, .ieee_754, .checked_error)!
	defer {
		a.destroy()
	}
	mut b_st := new_agg_state(.sum, .i64_t, .ieee_754, .checked_error)!
	defer {
		b_st.destroy()
	}
	mut c_st := new_agg_state(.sum, .i64_t, .ieee_754, .checked_error)!
	defer {
		c_st.destroy()
	}
	a.update_i64(max_i64)!
	b_st.update_i64(1)!
	c_st.update_i64(-1)!
	mut ab := a.merge(&b_st)!
	defer {
		ab.destroy()
	}
	mut abc := ab.merge(&c_st)!
	defer {
		abc.destroy()
	}
	mut sc_res := abc.finalize()!
	defer {
		sc_res.destroy()
	}
	assert sc_res.as_i64()! == max_i64

	// Overflow on finalize when [max_i64, 1]
	if _ := ab.finalize() {
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}

	// Singleton variance_sample == NULL, variance_pop == 0.0
	mut vs := new_agg_state(.variance_sample, .f64_t, .ieee_754, .checked_error)!
	defer {
		vs.destroy()
	}
	vs.update_f64(42.0)!
	mut vs_fin := vs.finalize()!
	defer {
		vs_fin.destroy()
	}
	assert vs_fin.is_null()

	mut vp := new_agg_state(.variance_pop, .f64_t, .ieee_754, .checked_error)!
	defer {
		vp.destroy()
	}
	vp.update_f64(42.0)!
	mut vp_fin := vp.finalize()!
	defer {
		vp_fin.destroy()
	}
	assert vp_fin.as_f64()! == 0.0
}

fn test_hash_join_all_6_kinds_and_null_match() ! {
	lk := [i64(1), 1, 2, 0]
	ln := [false, false, false, true]
	lv := [i64(100), 101, 102, 103]
	rk := [i64(1), 1, 3, 0]
	rn := [false, false, false, true]
	rv := [i64(10), 11, 12, 13]
	defer {
		unsafe {
			lk.free()
			ln.free()
			lv.free()
			rk.free()
			rn.free()
			rv.free()
		}
	}
	mut lb := qe_make_kv_batch(lk, ln, lv)!
	defer {
		lb.destroy()
	}
	mut rb := qe_make_kv_batch(rk, rn, rv)!
	defer {
		rb.destroy()
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	sem := PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	}
	ecfg := qe_default_exec_cfg(16)
	on_l := ['k']
	on_r := ['k']
	kinds := [JoinKind.inner, .left_outer, .right_outer, .full_outer, .left_semi, .left_anti]
	expected := [4, 6, 6, 8, 2, 2]
	defer {
		unsafe {
			(&array(&on_l)).free()
			(&array(&on_r)).free()
			kinds.free()
			expected.free()
		}
	}
	for idx in 0 .. kinds.len {
		mut jb := hash_join_batches(mut ctx, &lb, &rb, JoinConfig{
			kind:         kinds[idx]
			on_left:      on_l
			on_right:     on_r
			null_match:   .sql_null_ne_null
			left_prefix:  'l_'
			right_prefix: 'r_'
		}, sem, ecfg)!
		assert jb.row_count() == expected[idx]
		jb.destroy()
	}

	mut jb_null := hash_join_batches(mut ctx, &lb, &rb, JoinConfig{
		kind:         .inner
		on_left:      on_l
		on_right:     on_r
		null_match:   .null_equals_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	}, sem, ecfg)!
	defer {
		jb_null.destroy()
	}
	assert jb_null.row_count() == 5
}

fn test_spill_codec_dir_corrupt_trailing_and_cleanup() ! {
	spill_dir := '.build/test_spill_unit_${os.getpid()}'
	defer {
		os.rmdir(spill_dir) or { errors.destroy_error(err) }
		unsafe { spill_dir.free() }
	}
	spill_ensure_dir(spill_dir)!
	ids := [i64(1), 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
	vals := [f64(1), 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
	defer {
		unsafe {
			ids.free()
			vals.free()
		}
	}
	mut b := qe_make_i64_f64_batch(ids, vals, []bool{})!
	defer {
		b.destroy()
	}

	// Encode + decode roundtrip + bit-flip + trailing-byte fail closed
	mut frame := encode_batch_frame(&b, 1 << 20)!
	defer {
		if frame.cap > 0 {
			unsafe { frame.free() }
		}
	}
	mut dec := decode_batch_frame(frame, 1 << 20, .allow_nan)!
	assert dec.row_count() == 12
	dec.destroy()

	mut flipped := frame.clone()
	defer {
		unsafe { flipped.free() }
	}
	flipped[20] ^= 0x01
	if _ := decode_batch_frame(flipped, 1 << 20, .allow_nan) {
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_spill
		errors.destroy_error(err)
	}

	mut trailing := []u8{len: frame.len + 4, cap: frame.len + 4}
	defer {
		unsafe { trailing.free() }
	}
	for i in 0 .. frame.len {
		trailing[i] = frame[i]
	}
	trailing[frame.len] = 0xaa
	if _ := decode_batch_frame(trailing, 1 << 20, .allow_nan) {
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_spill
		errors.destroy_error(err)
	}

	// SpillStore .spill_to_dir cleans up all files on close()
	mut st := new_spill_store(.spill_to_dir, spill_dir, 1 << 20)!
	_ = st.spill_batch(&b)!
	assert st.spilled_batches() == 1
	assert st.spilled_bytes() > 0
	st.close()!
	rem := os.ls(spill_dir)!
	defer {
		unsafe { rem.free() }
	}
	assert rem.len == 0

	// .forbid_spill rejects join exceeding budget
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	sem := PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	}
	id_cols := ['id']
	defer {
		unsafe { (&array(&id_cols)).free() }
	}
	if _ := hash_join_batches(mut ctx, &b, &b, JoinConfig{
		kind:         .inner
		on_left:      id_cols
		on_right:     id_cols
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	}, sem, ExecConfig{
		batch_size:          4
		memory_budget_bytes: 64
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{
			k0: 1
			k1: 2
		}
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_memory_budget_exceeded
		errors.destroy_error(err)
	}

	// .spill_to_dir join succeeds and cleans up temp files
	mut jres := hash_join_batches(mut ctx, &b, &b, JoinConfig{
		kind:         .inner
		on_left:      id_cols
		on_right:     id_cols
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	}, sem, ExecConfig{
		batch_size:          4
		memory_budget_bytes: 384
		spill_policy:        .spill_to_dir
		spill_dir:           spill_dir
		max_spill_bytes:     1 << 20
		hash_seed:           hash.HashSeed{
			k0: 1
			k1: 2
		}
	})!
	defer {
		jres.destroy()
	}
	assert jres.row_count() == 12
	rem2 := os.ls(spill_dir)!
	defer {
		unsafe { rem2.free() }
	}
	assert rem2.len == 0
}

fn test_flow_bridge_policies_and_drain() ! {
	ids := [i64(1), 2, 3, 4, 5]
	vals := [f64(10), 20, 30, 40, 50]
	defer {
		unsafe {
			ids.free()
			vals.free()
		}
	}
	mut b := qe_make_i64_f64_batch(ids, vals, []bool{})!
	defer {
		b.destroy()
	}
	mut p := scan_batch(&b, qe_default_plan_cfg(.ieee_754))!
	defer {
		p.destroy()
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	ecfg := qe_default_exec_cfg(2) // emits 3 batches: 2, 2, 1

	// 1) Roundtrip through ChannelBatchSource
	mut ch1 := flow.new_channel[columnar.Batch](flow.ChannelConfig{
		capacity:     4
		backpressure: .fail_fast
	})!
	defer {
		_ = drain_and_destroy_channel(mut ch1)
	}
	st1 := execute_to_channel(mut ctx, &p, ecfg, mut ch1, .close_on_finish)!
	assert st1.rows_out == 5
	mut src := new_channel_batch_source(&ch1)!
	defer {
		src.destroy()
	}
	sref := src.as_source_ref()!
	mut bs := b.clone_schema()!
	defer {
		bs.destroy()
	}
	mut p2 := scan_source(&bs, sref, qe_default_plan_cfg(.ieee_754))!
	defer {
		p2.destroy()
	}
	mut res2 := p2.collect(mut ctx, ecfg)!
	defer {
		res2.destroy()
	}
	assert res2.row_count() == 5

	// Second execute() on scan_source fails with err_closed.
	if _ := p2.collect(mut ctx, ecfg) {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}

	// 2) .drop_oldest evicts 1 batch with 0 leaks
	mut ch2 := flow.new_channel[columnar.Batch](flow.ChannelConfig{
		capacity:     2
		backpressure: .drop_oldest
	})!
	defer {
		_ = drain_and_destroy_channel(mut ch2)
	}
	st2 := execute_to_channel(mut ctx, &p, ecfg, mut ch2, .leave_open)!
	assert st2.batches_evicted == 1

	// 3) .drop_newest drops 1 batch with 0 leaks
	mut ch3 := flow.new_channel[columnar.Batch](flow.ChannelConfig{
		capacity:     2
		backpressure: .drop_newest
	})!
	defer {
		_ = drain_and_destroy_channel(mut ch3)
	}
	st3 := execute_to_channel(mut ctx, &p, ecfg, mut ch3, .leave_open)!
	assert st3.batches_dropped == 1

	// 4) .fail_fast destroys unsent batch on error
	mut ch4 := flow.new_channel[columnar.Batch](flow.ChannelConfig{
		capacity:     2
		backpressure: .fail_fast
	})!
	defer {
		_ = drain_and_destroy_channel(mut ch4)
	}
	if _ := execute_to_channel(mut ctx, &p, ecfg, mut ch4, .leave_open) {
		assert false
	} else {
		errors.destroy_error(err)
	}
}

fn mock_ext_engine(mut _ bctx.Context, desc &PlanDescriptor, inputs []&columnar.ArrowBatchExport, user_data voidptr) !columnar.ArrowBatchExport {
	_ = user_data
	if desc.op_count() == 0 || inputs.len == 0 {
		return errors.new_literal(err_engine_failed, .internal, 'empty descriptor or inputs')
	}
	mut exp := columnar.export_arrow_batch(&columnar.Batch{}) or {
		errors.destroy_error(err)
		// Re-import borrowed input with copy or slice and re-export:
		raw_s := unsafe { inputs[0].raw_schema()! }
		raw_a := unsafe { inputs[0].raw_array()! }
		_ = raw_s
		_ = raw_a
		return errors.new_literal(err_engine_failed, .internal, 'unexpected')
	}
	return exp
}

fn mock_filter_gt20_engine(mut ctx bctx.Context, desc &PlanDescriptor, inputs []&columnar.ArrowBatchExport, user_data voidptr) !columnar.ArrowBatchExport {
	_ = ctx
	_ = desc
	_ = inputs
	wrong_schema := user_data != unsafe { nil }
	if wrong_schema {
		fields := [
			schema.FieldSpec{
				id:          1
				name:        'wrong_col'
				kind:        .i64_t
				requirement: .required
			},
		]
		defer {
			unsafe { fields.free() }
		}
		mut s := alloc_slot[schema.Schema]()!
		unsafe {
			*s = schema.new_schema('w', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
				max_fields:     4
				max_name_bytes: 16
			}) or {
				free_slot(s)
				return err
			}
		}
		defer {
			s.destroy()
			free_slot(s)
		}
		mut bb := alloc_slot[columnar.BatchBuilder]()!
		unsafe {
			*bb = columnar.new_batch_builder(s, columnar.BatchConfig{
				max_rows:   2
				nan_policy: .allow_nan
			}) or {
				free_slot(bb)
				return err
			}
		}
		defer {
			bb.destroy()
			free_slot(bb)
		}
		bb.append_i64(0, 1)!
		mut b := alloc_slot[columnar.Batch]()!
		unsafe {
			*b = bb.finish() or {
				free_slot(b)
				return err
			}
		}
		defer {
			b.destroy()
			free_slot(b)
		}
		return columnar.export_arrow_batch(b)
	}
	ids := [i64(2), 3]
	vals := [f64(25.0), 30.0]
	defer {
		unsafe {
			ids.free()
			vals.free()
		}
	}
	mut b := alloc_slot[columnar.Batch]()!
	unsafe {
		*b = qe_make_i64_f64_batch(ids, vals, []bool{}) or {
			free_slot(b)
			return err
		}
	}
	defer {
		b.destroy()
		free_slot(b)
	}
	return columnar.export_arrow_batch(b)
}

fn test_external_engine_adapter_capabilities_and_schema_check() ! {
	ids := [i64(1), 2, 3]
	vals := [f64(10.0), 25.0, 30.0]
	defer {
		unsafe {
			ids.free()
			vals.free()
		}
	}
	mut b := qe_make_i64_f64_batch(ids, vals, []bool{})!
	defer {
		b.destroy()
	}
	mut pred := gt('val', scalar_f64(20.0))!
	defer {
		pred.destroy()
	}
	mut p := scan_batch(&b, qe_default_plan_cfg(.ieee_754))!
	defer {
		p.destroy()
	}
	p.filter(&pred)!

	icfg := columnar.ArrowImportConfig{
		policy:        .zero_copy_adopt
		nan_policy:    .allow_nan
		max_rows:      1024
		max_bytes:     1 << 20
		schema_limits: schema.SchemaLimits{
			max_fields:     8
			max_name_bytes: 32
		}
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}

	// Unset trust fails closed
	if _ := new_external_engine_ref('duck', EngineCapabilities{
		supports_filter: true
	}, .unset, mock_filter_gt20_engine, unsafe { nil })
	{
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	eng := new_external_engine_ref('duck', EngineCapabilities{
		supports_filter: true
	}, .explicit_external_engine, mock_filter_gt20_engine, unsafe { nil })!
	mut res := execute_with_engine(mut ctx, &p, eng, icfg)!
	defer {
		res.destroy()
	}
	assert res.row_count() == 2

	// Wrong schema fails closed with err_schema_mismatch
	eng_bad := new_external_engine_ref('duck_bad', EngineCapabilities{
		supports_filter: true
	}, .explicit_external_engine, mock_filter_gt20_engine, voidptr(&b))!
	if _ := execute_with_engine(mut ctx, &p, eng_bad, icfg) {
		assert false
	} else {
		assert errors.code_of(err) == err_schema_mismatch
		errors.destroy_error(err)
	}

	// Unsupported operator fails closed with err_unsupported
	mut p_join := scan_batch(&b, qe_default_plan_cfg(.ieee_754))!
	defer {
		p_join.destroy()
	}
	id_cols := ['id']
	defer {
		unsafe { (&array(&id_cols)).free() }
	}
	p_join.join(&p, JoinConfig{
		kind:         .inner
		on_left:      id_cols
		on_right:     id_cols
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	})!
	if _ := execute_with_engine(mut ctx, &p_join, eng, icfg) {
		assert false
	} else {
		assert errors.code_of(err) == err_unsupported
		errors.destroy_error(err)
	}
	_ = math.is_nan(0.0)
	_ = mock_ext_engine
}

fn test_regression_narrow_ints_and_variance_nan() ! {
	specs := [
		schema.FieldSpec{ id: 1, name: 'c_i8', kind: .i8_t, requirement: .optional },
		schema.FieldSpec{ id: 2, name: 'c_i16', kind: .i16_t, requirement: .optional },
		schema.FieldSpec{ id: 3, name: 'c_u8', kind: .u8_t, requirement: .optional },
		schema.FieldSpec{ id: 4, name: 'c_u16', kind: .u16_t, requirement: .optional },
		schema.FieldSpec{ id: 5, name: 'c_u32', kind: .u32_t, requirement: .optional },
	]
	defer {
		unsafe { specs.free() }
	}
	mut s := schema.new_schema('narrow_ints', schema.SchemaVersion{ major: 1 }, specs,
		schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })!
	defer {
		s.destroy()
	}
	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         4
		max_string_bytes: 16
		nan_policy:       .allow_nan
	})!
	defer {
		bb.destroy()
	}
	bb.append_i8(0, -10)!
	bb.append_i16(1, -1000)!
	bb.append_u8(2, 200)!
	bb.append_u16(3, 50000)!
	bb.append_u32(4, 30)!

	bb.append_i8(0, 5)!
	bb.append_i16(1, 500)!
	bb.append_u8(2, 10)!
	bb.append_u16(3, 100)!
	bb.append_u32(4, 10)!

	bb.append_null(0)!
	bb.append_null(1)!
	bb.append_null(2)!
	bb.append_null(3)!
	bb.append_null(4)!

	mut b := bb.finish()!
	defer {
		b.destroy()
	}

	// 1) Spill round-trip with narrow integer columns + NULLs
	frame := encode_batch_frame(&b, 64 << 10)!
	defer {
		unsafe { frame.free() }
	}
	mut dec := decode_batch_frame(frame, 64 << 10, .allow_nan)!
	defer {
		dec.destroy()
	}
	assert dec.row_count() == 3
	v_u32_0, ok_u32_0 := dec.column[u32]('c_u32')!.at(0)!
	assert ok_u32_0 && v_u32_0 == 30
	_, ok_i8_2 := dec.column[i8]('c_i8')!.at(2)!
	assert !ok_i8_2

	// 2) scan_batch -> sort(c_u32) -> collect()
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut p := scan_batch(&b, qe_default_plan_cfg(.ieee_754))!
	defer {
		p.destroy()
	}
	skeys := [SortKey{ column: 'c_u32', direction: .asc, nulls: .nulls_last }]
	defer {
		unsafe { skeys.free() }
	}
	p.sort(skeys)!
	mut res := p.collect(mut ctx, qe_default_exec_cfg(4))!
	defer {
		res.destroy()
	}
	assert res.row_count() == 3
	s0, oks0 := res.column[u32]('c_u32')!.at(0)!
	assert oks0 && s0 == 10
	s1, oks1 := res.column[u32]('c_u32')!.at(1)!
	assert oks1 && s1 == 30
	_, oks2 := res.column[u32]('c_u32')!.at(2)!
	assert !oks2

	// 3) variance_pop on single NaN returns NaN (not 0.0), and rejects under .reject_nan
	mut st_ieee := new_agg_state(.variance_pop, .f64_t, .ieee_754, .checked_error)!
	defer {
		st_ieee.destroy()
	}
	st_ieee.update_f64(math.nan())!
	mut f_ieee := st_ieee.finalize()!
	defer {
		f_ieee.destroy()
	}
	assert math.is_nan(f_ieee.as_f64()!)

	mut st_rej := new_agg_state(.variance_pop, .f64_t, .reject_nan, .checked_error)!
	defer {
		st_rej.destroy()
	}
	if _ := st_rej.update_f64(math.nan()) {
		assert false
	} else {
		assert errors.code_of(err) == err_non_finite
		errors.destroy_error(err)
	}
}

fn test_regression_400_string_groups_small_batch_size() ! {
	specs := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .string_t, requirement: .required },
		schema.FieldSpec{ id: 2, name: 'v', kind: .i64_t, requirement: .required },
	]
	defer {
		unsafe { specs.free() }
	}
	mut s := schema.new_schema('str_groups', schema.SchemaVersion{ major: 1 }, specs,
		schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	defer {
		s.destroy()
	}
	n := 400
	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         n
		max_string_bytes: 8192
		nan_policy:       .allow_nan
	})!
	defer {
		bb.destroy()
	}
	mut grp_buf := [u8(`g`), `r`, `p`, `_`, `0`, `0`, `0`]!
	for i in 0 .. n {
		grp_buf[4] = u8(`0` + (i / 100) % 10)
		grp_buf[5] = u8(`0` + (i / 10) % 10)
		grp_buf[6] = u8(`0` + i % 10)
		gs := unsafe { tos(&grp_buf[0], 7) }
		bb.append_string(0, gs)!
		bb.append_i64(1, i64(i))!
	}
	mut b := bb.finish()!
	defer {
		b.destroy()
	}
	mut p := scan_batch(&b, qe_default_plan_cfg(.ieee_754))!
	defer {
		p.destroy()
	}
	gkeys := ['k']
	gaggs := [AggSpec{ kind: .sum, input_col: 'v', output_name: 'sv' }]
	defer {
		unsafe {
			(&array(&gkeys)).free()
			gaggs.free()
		}
	}
	p.group_by(gkeys, gaggs)!

	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut cur := p.execute(mut ctx, ExecConfig{
		batch_size:          1
		memory_budget_bytes: 256 << 10
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 11, k1: 22 }
	})!
	defer {
		cur.destroy()
	}
	mut cnt := 0
	for {
		mut chunk, ok := cur.next(mut ctx)!
		if !ok {
			break
		}
		assert chunk.row_count() == 1
		cnt++
		chunk.destroy()
	}
	assert cnt == n
}

fn test_spill_all_kinds_and_deprecated_roundtrip_plus_string_grace_join() ! {
	fields := [
		schema.FieldSpec{ id: 1, name: 'b', kind: .bool_t, requirement: .required },
		schema.FieldSpec{ id: 2, name: 'i8c', kind: .i8_t, requirement: .optional },
		schema.FieldSpec{ id: 3, name: 'i16c', kind: .i16_t, requirement: .required },
		schema.FieldSpec{ id: 4, name: 'i32c', kind: .i32_t, requirement: .optional },
		schema.FieldSpec{ id: 5, name: 'i64c', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 6, name: 'u8c', kind: .u8_t, requirement: .optional },
		schema.FieldSpec{ id: 7, name: 'u16c', kind: .u16_t, requirement: .required },
		schema.FieldSpec{ id: 8, name: 'u32c', kind: .u32_t, requirement: .optional },
		schema.FieldSpec{ id: 9, name: 'u64c', kind: .u64_t, requirement: .required },
		schema.FieldSpec{ id: 10, name: 'f32c', kind: .f32_t, requirement: .optional },
		schema.FieldSpec{ id: 11, name: 'f64c', kind: .f64_t, requirement: .required },
		schema.FieldSpec{ id: 12, name: 'raw', kind: .bytes_t, requirement: .optional },
		schema.FieldSpec{ id: 13, name: 'sreq', kind: .string_t, requirement: .required },
		schema.FieldSpec{ id: 14, name: 'sopt', kind: .string_t, requirement: .optional },
		schema.FieldSpec{ id: 15, name: 'dep', kind: .i64_t, requirement: .deprecated },
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('all_kinds', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{ max_fields: 32, max_name_bytes: 32 })!
	defer {
		s.destroy()
	}
	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         2
		max_string_bytes: 128
		nan_policy:       .allow_nan
	})!
	defer {
		bb.destroy()
	}
	raw0 := [u8(0xab), 0xcd]
	defer {
		unsafe { raw0.free() }
	}
	bb.append_bool(0, true)!
	bb.append_i8(1, -5)!
	bb.append_i16(2, -123)!
	bb.append_i32(3, 456)!
	bb.append_i64(4, 1000)!
	bb.append_u8(5, 250)!
	bb.append_u16(6, 65000)!
	bb.append_u32(7, 123456)!
	bb.append_u64(8, 999999)!
	bb.append_f32(9, 1.5)!
	bb.append_f64(10, 2.25)!
	bb.append_bytes(11, raw0)!
	bb.append_string(12, 'hello')!
	bb.append_string(13, 'opt_val')!
	bb.append_i64(14, 77)!

	bb.append_bool(0, false)!
	bb.append_null(1)!
	bb.append_i16(2, 123)!
	bb.append_null(3)!
	bb.append_i64(4, 2000)!
	bb.append_null(5)!
	bb.append_u16(6, 1)!
	bb.append_null(7)!
	bb.append_u64(8, 2)!
	bb.append_null(9)!
	bb.append_f64(10, 3.5)!
	bb.append_null(11)!
	bb.append_string(12, 'world')!
	bb.append_null(13)!
	bb.append_null(14)!

	mut b := bb.finish()!
	defer {
		b.destroy()
	}
	mut frame := encode_batch_frame(&b, 1 << 20)!
	defer {
		if frame.cap > 0 {
			unsafe { frame.free() }
		}
	}
	mut dec := decode_batch_frame(frame, 1 << 20, .allow_nan)!
	defer {
		dec.destroy()
	}
	assert dec.row_count() == 2
	assert dec.field_at(14)!.requirement == .deprecated
	s0, oks0 := dec.string_column('sreq')!.clone_at(0)!
	assert oks0 && s0 == 'hello'
	unsafe { s0.free() }
	_, oks1 := dec.string_column('sopt')!.at(1)!
	assert !oks1

	// Grace hash join with string payload columns
	jfields := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 2, name: 'pay', kind: .string_t, requirement: .optional },
	]
	defer {
		unsafe { jfields.free() }
	}
	mut js := schema.new_schema('str_join', schema.SchemaVersion{ major: 1 }, jfields,
		schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	defer {
		js.destroy()
	}
	mut jbb := columnar.new_batch_builder(&js, columnar.BatchConfig{
		max_rows:         16
		max_string_bytes: 512
		nan_policy:       .allow_nan
	})!
	defer {
		jbb.destroy()
	}
	mut pbuf := [u8(`p`), `a`, `y`, `_`, `0`, `0`]!
	for i in 0 .. 16 {
		jbb.append_i64(0, i64(i % 8))!
		if i % 3 == 0 {
			jbb.append_null(1)!
		} else {
			pbuf[4] = u8(`0` + (i / 10) % 10)
			pbuf[5] = u8(`0` + i % 10)
			pstr := unsafe { tos(&pbuf[0], 6) }
			jbb.append_string(1, pstr)!
		}
	}
	mut jb := jbb.finish()!
	defer {
		jb.destroy()
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	jkeys := ['k']
	defer {
		unsafe { (&array(&jkeys)).free() }
	}
	mut jout := hash_join_batches(mut ctx, &jb, &jb, JoinConfig{
		kind:         .inner
		on_left:      jkeys
		on_right:     jkeys
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	}, PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	}, ExecConfig{
		batch_size:          8
		memory_budget_bytes: 512
		spill_policy:        .spill_memory_codec
		max_spill_bytes:     1 << 20
		hash_seed:           hash.HashSeed{ k0: 5, k1: 6 }
	})!
	defer {
		jout.destroy()
	}
	assert jout.row_count() == 32
}

fn test_optimizer_no_pushdown_below_fallible_aggregate() ! {
	ids := [i64(0), 0, 1]
	vals := [i64(max_i64), 1, 7]
	defer {
		unsafe {
			ids.free()
			vals.free()
		}
	}
	mut b := qe_make_kv_batch(ids, []bool{}, vals)!
	defer {
		b.destroy()
	}
	mut p := scan_batch(&b, qe_default_plan_cfg(.ieee_754))!
	defer {
		p.destroy()
	}
	keys := ['k']
	aggs := [AggSpec{ kind: .sum, input_col: 'v', output_name: 's' }]
	defer {
		unsafe {
			(&array(&keys)).free()
			aggs.free()
		}
	}
	p.group_by(keys, aggs)!
	mut pred := eq('k', scalar_i64(1))!
	defer {
		pred.destroy()
	}
	p.filter(&pred)!

	mut opt := optimize(&p, OptimizerConfig{
		mode:                .enabled
		predicate_pushdown:  true
		projection_pushdown: true
		filter_fusion:       true
		constant_folding:    true
	})!
	defer {
		opt.destroy()
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	ecfg := qe_default_exec_cfg(4)
	if mut r1 := p.collect(mut ctx, ecfg) {
		r1.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	if mut r2 := opt.collect(mut ctx, ecfg) {
		r2.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
}

fn test_scan_source_projection_pushdown() ! {
	fields := [
		schema.FieldSpec{ id: 1, name: 'a', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 2, name: 'b', kind: .i64_t, requirement: .required },
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('src_proj', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	defer {
		s.destroy()
	}
	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         2
		max_string_bytes: 16
		nan_policy:       .allow_nan
	})!
	defer {
		bb.destroy()
	}
	bb.append_i64(0, 11)!
	bb.append_i64(1, 22)!
	mut b := bb.finish()!
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut ch := flow.new_channel[columnar.Batch](flow.ChannelConfig{
		capacity:     4
		backpressure: .fail_fast
	})!
	defer {
		_ = drain_and_destroy_channel(mut ch)
	}
	sres := ch.send(mut ctx, b) or {
		b.destroy()
		errors.destroy_error(err)
		return error('send failed')
	}
	if sres.status == .dropped_newest {
		b.destroy()
		return error('send rejected')
	}
	ch.close()
	mut src := new_channel_batch_source(&ch)!
	defer {
		src.destroy()
	}
	sref := src.as_source_ref()!
	mut p := scan_source(&s, sref, qe_default_plan_cfg(.ieee_754))!
	defer {
		p.destroy()
	}
	pcols := ['a']
	defer {
		unsafe { (&array(&pcols)).free() }
	}
	p.project(pcols)!
	mut opt := optimize(&p, OptimizerConfig{
		mode:                .enabled
		predicate_pushdown:  true
		projection_pushdown: true
		filter_fusion:       true
		constant_folding:    true
	})!
	defer {
		opt.destroy()
	}
	mut out := opt.collect(mut ctx, qe_default_exec_cfg(4))!
	defer {
		out.destroy()
	}
	assert out.column_count() == 1
	assert out.row_count() == 1
	v, ok := out.column[i64]('a')!.at(0)!
	assert ok && v == 11
}

fn test_memory_budget_enforced_on_sort_global_string_agg_and_join_pairs() ! {
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	// 1) Sort budget enforcement
	ids := [i64(3), 1, 2, 4]
	vals := [f64(3.0), 1.0, 2.0, 4.0]
	defer {
		unsafe {
			ids.free()
			vals.free()
		}
	}
	mut b := qe_make_i64_f64_batch(ids, vals, []bool{})!
	defer {
		b.destroy()
	}
	mut ps := scan_batch(&b, qe_default_plan_cfg(.ieee_754))!
	defer {
		ps.destroy()
	}
	skeys := [SortKey{ column: 'id', direction: .asc, nulls: .nulls_first }]
	defer {
		unsafe { skeys.free() }
	}
	ps.sort(skeys)!
	if mut sr := ps.collect(mut ctx, ExecConfig{
		batch_size:          4
		memory_budget_bytes: 32
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})
	{
		sr.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_memory_budget_exceeded
		errors.destroy_error(err)
	}

	// 2) Global aggregate + string agg budget enforcement
	sfields := [
		schema.FieldSpec{ id: 1, name: 's', kind: .string_t, requirement: .required },
	]
	defer {
		unsafe { sfields.free() }
	}
	mut ss := schema.new_schema('sagg', schema.SchemaVersion{ major: 1 }, sfields,
		schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	defer {
		ss.destroy()
	}
	mut sbb := columnar.new_batch_builder(&ss, columnar.BatchConfig{
		max_rows:         2
		max_string_bytes: 512
		nan_policy:       .allow_nan
	})!
	defer {
		sbb.destroy()
	}
	sbb.append_string(0, 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa')!
	mut sb := sbb.finish()!
	defer {
		sb.destroy()
	}
	mut pa := scan_batch(&sb, qe_default_plan_cfg(.ieee_754))!
	defer {
		pa.destroy()
	}
	empty_keys := []string{}
	aggs := [AggSpec{ kind: .min, input_col: 's', output_name: 'ms' }]
	defer {
		unsafe { aggs.free() }
	}
	pa.group_by(empty_keys, aggs)!
	if mut ar := pa.collect(mut ctx, ExecConfig{
		batch_size:          4
		memory_budget_bytes: 160
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})
	{
		ar.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_memory_budget_exceeded
		errors.destroy_error(err)
	}

	// 3) Join pairs budget enforcement (.forbid_spill rejects; .spill_memory_codec falls back to Grace spill)
	jvals := [i64(1), 1, 2, 2, 3, 3]
	jfvals := [f64(1), 2, 3, 4, 5, 6]
	defer {
		unsafe {
			jvals.free()
			jfvals.free()
		}
	}
	mut jb := qe_make_i64_f64_batch(jvals, jfvals, []bool{})!
	defer {
		jb.destroy()
	}
	jcols := ['id']
	defer {
		unsafe { (&array(&jcols)).free() }
	}
	mut jid := jb.project(jcols)!
	defer {
		jid.destroy()
	}
	jcfg := JoinConfig{
		kind:         .inner
		on_left:      jcols
		on_right:     jcols
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	}
	jsem := PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	}
	// build_mem = 49 + 96 + 64 = 209 <= 256, but 12 JoinPairs exceed 256 bytes
	if mut jr := hash_join_batches(mut ctx, &jid, &jid, jcfg, jsem, ExecConfig{
		batch_size:          4
		memory_budget_bytes: 256
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})
	{
		jr.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_memory_budget_exceeded
		errors.destroy_error(err)
	}
	mut jr_spilled := hash_join_batches(mut ctx, &jid, &jid, jcfg, jsem, ExecConfig{
		batch_size:          4
		memory_budget_bytes: 256
		spill_policy:        .spill_memory_codec
		max_spill_bytes:     1 << 20
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})!
	defer {
		jr_spilled.destroy()
	}
	assert jr_spilled.row_count() == 12
}

fn test_required_column_nullability_enforced_on_source_and_adapter() ! {
	exp_fields := [
		schema.FieldSpec{ id: 1, name: 'id', kind: .i64_t, requirement: .required },
	]
	opt_fields := [
		schema.FieldSpec{ id: 1, name: 'id', kind: .i64_t, requirement: .optional },
	]
	defer {
		unsafe {
			exp_fields.free()
			opt_fields.free()
		}
	}
	mut exp_s := schema.new_schema('req_s', schema.SchemaVersion{ major: 1 }, exp_fields,
		schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	defer {
		exp_s.destroy()
	}
	mut opt_s := schema.new_schema('opt_s', schema.SchemaVersion{ major: 1 }, opt_fields,
		schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	defer {
		opt_s.destroy()
	}
	mut bb := columnar.new_batch_builder(&opt_s, columnar.BatchConfig{
		max_rows:         2
		max_string_bytes: 16
		nan_policy:       .allow_nan
	})!
	defer {
		bb.destroy()
	}
	bb.append_i64(0, 1)!
	mut b := bb.finish()!
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut ch := flow.new_channel[columnar.Batch](flow.ChannelConfig{
		capacity:     4
		backpressure: .fail_fast
	})!
	defer {
		_ = drain_and_destroy_channel(mut ch)
	}
	sres := ch.send(mut ctx, b) or {
		b.destroy()
		errors.destroy_error(err)
		return error('send failed')
	}
	if sres.status == .dropped_newest {
		b.destroy()
		return error('send rejected')
	}
	ch.close()
	mut src := new_channel_batch_source(&ch)!
	defer {
		src.destroy()
	}
	sref := src.as_source_ref()!
	mut p := scan_source(&exp_s, sref, qe_default_plan_cfg(.ieee_754))!
	defer {
		p.destroy()
	}
	if mut out := p.collect(mut ctx, qe_default_exec_cfg(4)) {
		out.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_schema_mismatch
		errors.destroy_error(err)
	}
}

fn test_join_left_batches_freed_when_right_errors_lsan() ! {
	mut budget := resources.new_budget(resources.BudgetOptions{
		limits:            resources.Limits{
			soft: resources.finite_limit(1 << 20)
			hard: resources.finite_limit(1 << 20)
		}
		max_active_leases: 16
	})!
	defer {
		budget.destroy()
	}
	fields := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 2, name: 'v', kind: .i64_t, requirement: .required },
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('jleak', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	defer {
		s.destroy()
	}
	mut bbl := columnar.new_batch_builder_with_budget(&s, columnar.BatchConfig{
		max_rows:         2
		max_string_bytes: 16
		nan_policy:       .allow_nan
	}, mut budget)!
	defer {
		bbl.destroy()
	}
	bbl.append_i64(0, 1)!
	bbl.append_i64(1, 10)!
	mut lb := bbl.finish()!
	defer {
		lb.destroy()
	}
	mut bbr := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         2
		max_string_bytes: 16
		nan_policy:       .allow_nan
	})!
	defer {
		bbr.destroy()
	}
	bbr.append_i64(0, 1)!
	bbr.append_i64(1, 0)!
	mut rb := bbr.finish()!
	defer {
		rb.destroy()
	}

	mut pl := scan_batch(&lb, qe_default_plan_cfg(.ieee_754))!
	defer {
		pl.destroy()
	}
	mut pr := scan_batch(&rb, qe_default_plan_cfg(.ieee_754))!
	defer {
		pr.destroy()
	}
	mut eb := new_expr_builder(ExprBuilderConfig{ max_nodes: 8, max_depth: 4 })!
	defer {
		eb.destroy()
	}
	one := eb.lit_i64(1)!
	vc := eb.col('v')!
	div_e := eb.div(one, vc)!
	mut div_expr := eb.build(div_e)!
	defer {
		div_expr.destroy()
	}
	kc := eb.col('k')!
	mut k_expr := eb.build(kc)!
	defer {
		k_expr.destroy()
	}
	pnames := ['k', 'v']
	pexprs := [&k_expr, &div_expr]
	defer {
		unsafe {
			(&array(&pnames)).free()
			pexprs.free()
		}
	}
	pr.project_exprs(pnames, pexprs)!
	jkeys := ['k']
	defer {
		unsafe { (&array(&jkeys)).free() }
	}
	pl.join(&pr, JoinConfig{
		kind:         .inner
		on_left:      jkeys
		on_right:     jkeys
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	})!

	// Drop our local ref to lb so only pl holds the lease; then destroy pl after collect fails
	lb.destroy()
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	if mut out := pl.collect(mut ctx, qe_default_exec_cfg(4)) {
		out.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_division_by_zero
		errors.destroy_error(err)
	}
	pl.destroy()
	assert budget.used() == 0
}

fn test_agg_shifted_origin_int64_variance_and_merge() ! {
	v0 := i64(9007199254740992)
	v1 := i64(9007199254740993)
	mut st_pop := new_agg_state(.variance_pop, .i64_t, .ieee_754, .checked_error)!
	defer {
		st_pop.destroy()
	}
	st_pop.update_i64(v0)!
	st_pop.update_i64(v1)!
	mut sc_pop := st_pop.finalize()!
	defer {
		sc_pop.destroy()
	}
	assert sc_pop.as_f64()! == 0.25

	mut st_samp := new_agg_state(.variance_sample, .i64_t, .ieee_754, .checked_error)!
	defer {
		st_samp.destroy()
	}
	st_samp.update_i64(v0)!
	st_samp.update_i64(v1)!
	mut sc_samp := st_samp.finalize()!
	defer {
		sc_samp.destroy()
	}
	assert sc_samp.as_f64()! == 0.5

	// 2-partition merge
	mut p1 := new_agg_state(.variance_pop, .i64_t, .ieee_754, .checked_error)!
	defer {
		p1.destroy()
	}
	p1.update_i64(v0)!
	mut p2 := new_agg_state(.variance_pop, .i64_t, .ieee_754, .checked_error)!
	defer {
		p2.destroy()
	}
	p2.update_i64(v1)!
	mut merged := p1.merge(&p2)!
	defer {
		merged.destroy()
	}
	mut sc_m := merged.finalize()!
	defer {
		sc_m.destroy()
	}
	assert sc_m.as_f64()! == 0.25
}

fn test_agg_count_overflow_above_max_i64() ! {
	// Build exact boundary cnt == max_i64 (2^63 - 1) via binary doubling of .count_all
	mut one := new_agg_state(.count_all, .unset, .ieee_754, .checked_error)!
	defer {
		one.destroy()
	}
	one.update_null()!
	mut acc := alloc_slot[AggState]()!
	unsafe {
		*acc = new_agg_state(.count_all, .unset, .ieee_754, .checked_error) or {
			free_slot(acc)
			return err
		}
	}
	mut pow2 := alloc_slot[AggState]()!
	unsafe {
		*pow2 = new_agg_state(.count_all, .unset, .ieee_754, .checked_error) or {
			acc.destroy()
			free_slot(acc)
			free_slot(pow2)
			return err
		}
	}
	defer {
		acc.destroy()
		pow2.destroy()
		free_slot(acc)
		free_slot(pow2)
	}
	pow2.update_null()!
	for i in 0 .. 63 {
		next_acc := acc.merge(pow2)!
		acc.destroy()
		unsafe {
			*acc = next_acc
		}
		if i < 62 {
			next_pow := pow2.merge(pow2)!
			pow2.destroy()
			unsafe {
				*pow2 = next_pow
			}
		}
	}
	// Boundary max_i64 succeeds on finalize()
	assert acc.count() == u64(max_i64)
	mut sc_max := acc.finalize()!
	assert sc_max.as_i64()! == max_i64
	sc_max.destroy()

	// max_i64 + 1 (2^63) fails finalize() with err_overflow
	mut over := acc.merge(&one)!
	defer {
		over.destroy()
	}
	assert over.count() == u64(max_i64) + 1
	if mut sc := over.finalize() {
		sc.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}

	// 2^63 + 2^63 overflows u64 in merge() under .checked_error without mutating over
	if mut m_ovf := over.merge(&over) {
		m_ovf.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	assert over.count() == u64(max_i64) + 1

	// Also verify .count on .i64_t rejects finalize() above max_i64 and merge() above max_u64
	mut c_cur := alloc_slot[AggState]()!
	unsafe {
		*c_cur = new_agg_state(.count, .i64_t, .ieee_754, .checked_error) or {
			free_slot(c_cur)
			return err
		}
	}
	defer {
		c_cur.destroy()
		free_slot(c_cur)
	}
	c_cur.update_i64(42)!
	for _ in 0 .. 63 {
		next := c_cur.merge(c_cur)!
		c_cur.destroy()
		unsafe {
			*c_cur = next
		}
	}
	if mut sc_c := c_cur.finalize() {
		sc_c.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	if mut cm_ovf := c_cur.merge(c_cur) {
		cm_ovf.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
}

fn test_spill_close_error_retry_and_destroy_no_leak() ! {
	spill_dir := '.build/test_spill_close_retry_${os.getpid()}'
	defer {
		if os.exists(spill_dir) {
			os.rmdir(spill_dir) or {
				mut msg := err.msg()
				unsafe {
					err.free()
					msg.free()
				}
			}
		}
		unsafe { spill_dir.free() }
	}
	spill_ensure_dir(spill_dir)!
	ids := [i64(1), 2]
	vals := [f64(10.0), 20.0]
	defer {
		unsafe {
			ids.free()
			vals.free()
		}
	}
	mut b := qe_make_i64_f64_batch(ids, vals, []bool{})!
	defer {
		b.destroy()
	}

	// (a) Partial unlink failure retains failed path for retry and returns err_io_failed (not raw errno)
	mut st := new_spill_store(.spill_to_dir, spill_dir, 1 << 20)!
	defer {
		st.destroy()
	}
	_ = st.spill_batch(&b)!
	_ = st.spill_batch(&b)!
	assert st.spilled_batches() == 2
	p0 := clone_owned_str(st.file_paths[0])
	p1 := clone_owned_str(st.file_paths[1])
	defer {
		unsafe {
			p0.free()
			p1.free()
		}
	}
	// Replace p1 with a non-empty directory so unlink(p1) fails with ENOTEMPTY (portable even as root)
	os.rm(p1)!
	spill_ensure_dir(p1)!
	lock_file := '${p1}/lock'
	defer {
		if os.exists(lock_file) {
			os.rm(lock_file) or {
				mut msg := err.msg()
				unsafe {
					err.free()
					msg.free()
				}
			}
		}
		if os.exists(p1) {
			os.rmdir(p1) or {
				mut msg := err.msg()
				unsafe {
					err.free()
					msg.free()
				}
			}
		}
		unsafe { lock_file.free() }
	}
	os.write_file(lock_file, 'busy')!

	if _ := st.close() {
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		assert errors.category_of(err) == .unavailable
		errors.destroy_error(err)
	}
	// p0 was unlinked, p1 was retained for retry without resetting SpillStore
	assert !os.exists(p0)
	assert st.initialized
	assert st.spilled_batches() == 1
	assert st.spilled_bytes() > 0
	assert st.file_paths.len == 1 && st.file_paths[0] == p1
	// Partially-closed store rejects new spill/read operations
	if _ := st.spill_batch(&b) {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}
	if mut rb := st.read_batch(0, .allow_nan) {
		rb.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}
	// Restore p1 as a removable file and retry close()
	os.rm(lock_file)!
	os.rmdir(p1)!
	os.write_file(p1, 'retry')!
	st.close()!
	assert !os.exists(p1)
	assert !st.initialized
	assert st.spilled_batches() == 0
	assert st.spilled_bytes() == 0
	// Idempotent after clean close
	st.close()!

	// (b) ENOENT on already-removed scratch file is idempotent success
	mut st_gone := new_spill_store(.spill_to_dir, spill_dir, 1 << 20)!
	_ = st_gone.spill_batch(&b)!
	p_gone := clone_owned_str(st_gone.file_paths[0])
	defer {
		unsafe { p_gone.free() }
	}
	os.rm(p_gone)!
	st_gone.close()!
	assert !st_gone.initialized

	// (c) Unrecoverable unlink failure (ENOTEMPTY) returns err_io_failed, then destroy() frees all memory cleanly
	mut st2 := new_spill_store(.spill_to_dir, spill_dir, 1 << 20)!
	_ = st2.spill_batch(&b)!
	p2 := clone_owned_str(st2.file_paths[0])
	lock2 := '${p2}/lock'
	defer {
		if os.exists(lock2) {
			os.rm(lock2) or {
				mut msg := err.msg()
				unsafe {
					err.free()
					msg.free()
				}
			}
		}
		if os.exists(p2) {
			os.rmdir(p2) or {
				mut msg := err.msg()
				unsafe {
					err.free()
					msg.free()
				}
			}
		}
		unsafe {
			lock2.free()
			p2.free()
		}
	}
	os.rm(p2)!
	spill_ensure_dir(p2)!
	os.write_file(lock2, 'stuck')!
	if _ := st2.close() {
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		assert errors.category_of(err) == .unavailable
		errors.destroy_error(err)
	}
	assert st2.initialized
	assert st2.spilled_batches() == 1
	assert st2.spilled_bytes() > 0
	st2.destroy()
	assert !st2.initialized
	st2.destroy()
}

fn test_spill_corrupt_terminal_offset_on_null_bytes_row() ! {
	fields := [
		schema.FieldSpec{ id: 1, name: 'raw', kind: .bytes_t, requirement: .optional },
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('corrupt_off', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	defer {
		s.destroy()
	}
	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         1
		max_string_bytes: 16
		nan_policy:       .allow_nan
	})!
	defer {
		bb.destroy()
	}
	bb.append_null(0)!
	mut b := bb.finish()!
	defer {
		b.destroy()
	}
	// Craft payload with valid CRC32C but corrupt terminal offset (99 > data_len=0) on NULL row
	mut payload := []u8{cap: 64}
	defer {
		if payload.cap > 0 {
			unsafe { payload.free() }
		}
	}
	for ch in spill_magic {
		payload << ch
	}
	spill_write_u16_le(mut payload, spill_version)
	spill_write_u32_le(mut payload, 1) // rows = 1
	spill_write_u32_le(mut payload, 1) // cols = 1
	spill_write_str(mut payload, 'corrupt_off')
	spill_write_u32_le(mut payload, 1) // fid
	payload << u8(schema.FieldKind.bytes_t)
	payload << u8(schema.FieldRequirement.optional)
	spill_write_str(mut payload, 'raw')
	spill_write_u32_le(mut payload, 1) // bm_len = 1
	payload << u8(0) // row 0 is NULL
	spill_write_u32_le(mut payload, 2) // off_count = 2
	spill_write_u32_le(mut payload, 0) // off[0] = 0
	spill_write_u32_le(mut payload, 99) // off[1] = 99 (> data_len=0)
	spill_write_u32_le(mut payload, 0) // data_len = 0

	limits := codec.Limits{
		max_frame_bytes:   1 << 16
		max_nesting_depth: 16
		max_elements:      1024
		max_string_bytes:  1 << 16
	}
	total_cap := payload.len + codec.frame_header_bytes + codec.frame_checksum_bytes
	mut frame := []u8{len: total_cap, cap: total_cap}
	defer {
		if frame.cap > 0 {
			unsafe { frame.free() }
		}
	}
	written := codec.encode_frame_into(mut frame, payload, .crc32c, limits)!
	if mut dec := decode_batch_frame(frame[..written], 1 << 16, .allow_nan) {
		dec.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_spill
		errors.destroy_error(err)
	}
}

fn test_regression_rev_adv_spill_large_open_fail_nul_dir_and_cap() ! {
	// 1) Large spill frame (> 2 KiB, 1000 i64 rows) must not leak under -gc none + LSan
	fields := [
		schema.FieldSpec{ id: 1, name: 'id', kind: .i64_t, requirement: .required },
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('big_spill', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{ max_fields: 4, max_name_bytes: 32 })!
	defer {
		s.destroy()
	}
	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         1000
		max_string_bytes: 16
		nan_policy:       .allow_nan
	})!
	defer {
		bb.destroy()
	}
	for i in 0 .. 1000 {
		bb.append_i64(0, i64(i))!
	}
	mut big := bb.finish()!
	defer {
		big.destroy()
	}
	mut frame := encode_batch_frame(&big, 1 << 20)!
	defer {
		if frame.cap > 0 {
			unsafe { frame.free() }
		}
	}
	assert frame.len > 8000
	// Exact frame cap enforced on decode_batch_frame (frame.len - 1 fails with err_limit_exceeded)
	if mut over_dec := decode_batch_frame(frame, u64(frame.len - 1), .allow_nan) {
		over_dec.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	mut dec := decode_batch_frame(frame, u64(frame.len), .allow_nan)!
	defer {
		dec.destroy()
	}
	assert dec.row_count() == 1000
	v999, ok999 := dec.column[i64]('id')!.at(999)!
	assert ok999 && v999 == 999

	// 2) Open failure when spill_dir disappears returns err_io_failed without invalid free under ASan
	vanish_dir := '.build/test_spill_vanish_${os.getpid()}'
	defer {
		if os.exists(vanish_dir) {
			os.rmdir(vanish_dir) or {
				mut msg := err.msg()
				unsafe {
					err.free()
					msg.free()
				}
			}
		}
		unsafe { vanish_dir.free() }
	}
	mut st := new_spill_store(.spill_to_dir, vanish_dir, 1 << 20)!
	defer {
		st.destroy()
	}
	os.rmdir(vanish_dir)!
	if _ := st.spill_batch(&big) {
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	assert st.spilled_batches() == 0
	assert st.spilled_bytes() == 0

	// 3) Spill dir pointing to a regular file or containing NUL fails closed without truncating
	reg_file := '.build/test_spill_regfile_${os.getpid()}'
	defer {
		if os.exists(reg_file) {
			os.rm(reg_file) or {
				mut msg := err.msg()
				unsafe {
					err.free()
					msg.free()
				}
			}
		}
		unsafe { reg_file.free() }
	}
	os.write_file(reg_file, 'keep-me')!
	if mut bad_f := new_spill_store(.spill_to_dir, reg_file, 1 << 20) {
		bad_f.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	mut nul_bytes := []u8{cap: reg_file.len + 5}
	defer {
		unsafe { nul_bytes.free() }
	}
	for i in 0 .. reg_file.len {
		nul_bytes << reg_file[i]
	}
	nul_bytes << u8(0)
	nul_bytes << u8(`x`)
	nul_path := nul_bytes.bytestr()
	defer {
		unsafe { nul_path.free() }
	}
	if mut bad_n := new_spill_store(.spill_to_dir, nul_path, 1 << 20) {
		bad_n.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	kept := os.read_file(reg_file)!
	defer {
		unsafe { kept.free() }
	}
	assert kept == 'keep-me'
}

fn test_regression_rev_adv_long_keys_double_opt_avg_max_batch_and_plan_join_spill() ! {
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}

	// 1) Keys > 64 bytes (250-byte string) in both hash_join_batches and Plan.group_by -> 0 leaks under LSan
	long_k := 'k'.repeat(250)
	defer {
		unsafe { long_k.free() }
	}
	sfields := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .string_t, requirement: .required },
		schema.FieldSpec{ id: 2, name: 'v', kind: .i64_t, requirement: .required },
	]
	defer {
		unsafe { sfields.free() }
	}
	mut ss := schema.new_schema('longk', schema.SchemaVersion{ major: 1 }, sfields,
		schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	defer {
		ss.destroy()
	}
	mut sbb := columnar.new_batch_builder(&ss, columnar.BatchConfig{
		max_rows:         2
		max_string_bytes: 1024
		nan_policy:       .allow_nan
	})!
	defer {
		sbb.destroy()
	}
	sbb.append_string(0, long_k)!
	sbb.append_i64(1, 7)!
	sbb.append_string(0, long_k)!
	sbb.append_i64(1, 5)!
	mut sb := sbb.finish()!
	defer {
		sb.destroy()
	}
	kcols := ['k']
	defer {
		unsafe { (&array(&kcols)).free() }
	}
	aggs := [AggSpec{ kind: .sum, input_col: 'v', output_name: 'sv' }]
	defer {
		unsafe { aggs.free() }
	}
	mut pg := scan_batch(&sb, qe_default_plan_cfg(.ieee_754))!
	defer {
		pg.destroy()
	}
	pg.group_by(kcols, aggs)!
	mut gres := pg.collect(mut ctx, qe_default_exec_cfg(4))!
	defer {
		gres.destroy()
	}
	assert gres.row_count() == 1
	sv0, oksv := gres.column[i64]('sv')!.at(0)!
	assert oksv && sv0 == 12
	mut jres := hash_join_batches(mut ctx, &sb, &sb, JoinConfig{
		kind:         .inner
		on_left:      kcols
		on_right:     kcols
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	}, PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	}, qe_default_exec_cfg(4))!
	defer {
		jres.destroy()
	}
	assert jres.row_count() == 4

	// 2) Double optimization on Join + Project preserves pruned scan projection
	mut pl := scan_batch(&sb, qe_default_plan_cfg(.ieee_754))!
	defer {
		pl.destroy()
	}
	mut pr := scan_batch(&sb, qe_default_plan_cfg(.ieee_754))!
	defer {
		pr.destroy()
	}
	pl.join(&pr, JoinConfig{
		kind:         .inner
		on_left:      kcols
		on_right:     kcols
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	})!
	pproj := ['l_k']
	defer {
		unsafe { (&array(&pproj)).free() }
	}
	pl.project(pproj)!
	ocfg := OptimizerConfig{
		mode:                .enabled
		predicate_pushdown:  true
		projection_pushdown: true
		filter_fusion:       true
		constant_folding:    true
	}
	mut opt1 := optimize(&pl, ocfg)!
	defer {
		opt1.destroy()
	}
	mut opt2 := optimize(&opt1, ocfg)!
	defer {
		opt2.destroy()
	}
	mut r_opt2 := opt2.collect(mut ctx, qe_default_exec_cfg(4))!
	defer {
		r_opt2.destroy()
	}
	assert r_opt2.row_count() == 4
	assert r_opt2.column_count() == 1

	// 3) Plan.join pairs-overflow spill fallback exercises exec_hash_join and reports spilled_batches > 0
	pvals := [i64(1), 1, 2, 2, 3, 3]
	pfvals := [f64(1), 2, 3, 4, 5, 6]
	defer {
		unsafe {
			pvals.free()
			pfvals.free()
		}
	}
	mut pb_full := qe_make_i64_f64_batch(pvals, pfvals, []bool{})!
	defer {
		pb_full.destroy()
	}
	id_only := ['id']
	defer {
		unsafe { (&array(&id_only)).free() }
	}
	mut pb := pb_full.project(id_only)!
	defer {
		pb.destroy()
	}
	mut pjl := scan_batch(&pb, qe_default_plan_cfg(.ieee_754))!
	defer {
		pjl.destroy()
	}
	mut pjr := scan_batch(&pb, qe_default_plan_cfg(.ieee_754))!
	defer {
		pjr.destroy()
	}
	pjl.join(&pjr, JoinConfig{
		kind:         .inner
		on_left:      id_only
		on_right:     id_only
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	})!
	mut cur_sp := pjl.execute(mut ctx, ExecConfig{
		batch_size:          4
		memory_budget_bytes: 256
		spill_policy:        .spill_memory_codec
		max_spill_bytes:     1 << 20
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})!
	defer {
		cur_sp.destroy()
	}
	mut sum_sp := i64(0)
	mut cnt_sp := 0
	for {
		mut ch, more := cur_sp.next(mut ctx)!
		if !more {
			break
		}
		lc := ch.column[i64]('l_id')!
		rc := ch.column[i64]('r_id')!
		for ri in 0 .. ch.row_count() {
			lv, lok := lc.at(ri)!
			rv, rok := rc.at(ri)!
			assert lok && rok && lv == rv
			sum_sp += lv
			cnt_sp++
		}
		ch.destroy()
	}
	assert cnt_sp == 12
	assert sum_sp == 24
	assert cur_sp.stats().spilled_batches > 0

	// 4) batch_size == max_int must not overflow chunk count arithmetic
	mut ps_max := scan_batch(&pb, qe_default_plan_cfg(.ieee_754))!
	defer {
		ps_max.destroy()
	}
	mut r_max := ps_max.collect(mut ctx, ExecConfig{
		batch_size:          max_int
		memory_budget_bytes: 1 << 20
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})!
	defer {
		r_max.destroy()
	}
	assert r_max.row_count() == 6

	// 5) Exact AVG(min_i64, max_i64) == -0.5 (single-state and merged) + narrow i32 range check
	mut avg_st := new_agg_state(.avg, .i64_t, .ieee_754, .checked_error)!
	defer {
		avg_st.destroy()
	}
	avg_st.update_i64(min_i64)!
	avg_st.update_i64(max_i64)!
	mut avg_sc := avg_st.finalize()!
	assert avg_sc.as_f64()! == -0.5
	avg_sc.destroy()

	mut a_lo := new_agg_state(.avg, .i64_t, .ieee_754, .checked_error)!
	mut a_hi := new_agg_state(.avg, .i64_t, .ieee_754, .checked_error)!
	defer {
		a_lo.destroy()
		a_hi.destroy()
	}
	a_lo.update_i64(min_i64)!
	a_hi.update_i64(max_i64)!
	mut a_m := a_lo.merge(&a_hi)!
	defer {
		a_m.destroy()
	}
	mut a_msc := a_m.finalize()!
	assert a_msc.as_f64()! == -0.5
	a_msc.destroy()

	mut min32 := new_agg_state(.min, .i32_t, .ieee_754, .checked_error)!
	defer {
		min32.destroy()
	}
	if _ := min32.update_i64(i64(max_i32) + 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
}

fn qe_assert_ac50_expr_matches_scalar(ep &Expr, b &columnar.Batch, proj []string, sem PlanSemantics, mut ctx bctx.Context) ! {
	mut scalar_res := eval_expr(ep, b, sem)!
	defer {
		scalar_res.destroy()
	}
	sbv := scalar_res.bool_column_at(0)!
	mut expected_ids := []i64{cap: b.row_count()}
	defer {
		unsafe { expected_ids.free() }
	}
	iv := b.column[i64]('id')!
	for r in 0 .. b.row_count() {
		v, ok := sbv.at(r)!
		if ok && v {
			id_v, _ := iv.at(r)!
			expected_ids << id_v
		}
	}
	mut p := scan_batch(b, qe_default_plan_cfg(sem.nan_policy))!
	defer {
		p.destroy()
	}
	p.filter(ep)!
	p.project(proj)!
	mut out := p.collect(mut ctx, qe_default_exec_cfg(32))!
	defer {
		out.destroy()
	}
	assert out.row_count() == expected_ids.len
	out_iv := out.column[i64]('id')!
	for r in 0 .. expected_ids.len {
		got_id, ok := out_iv.at(r)!
		assert ok && got_id == expected_ids[r]
	}
}

fn qe_assert_ac51_topn_parity_case(b_ptrs []&columnar.Batch, d1 SortDirection, n1 NullOrder, off int, cnt int, ecfg ExecConfig, mut ctx bctx.Context) ! {
	skeys := [
		SortKey{ column: 'k1', direction: d1, nulls: n1 },
		SortKey{ column: 'k2', direction: .desc, nulls: .nulls_first },
	]
	defer {
		unsafe { skeys.free() }
	}
	mut p := scan_batches(b_ptrs, qe_default_plan_cfg(.ieee_754))!
	defer {
		p.destroy()
	}
	p.sort(skeys)!
	p.limit(off, cnt)!
	exp_before := p.explain()!
	defer {
		unsafe { exp_before.free() }
	}
	mut opt, rep := optimize_with_report(&p, OptimizerConfig{
		mode:          .enabled
		topn_pushdown: true
	})!
	defer {
		opt.destroy()
	}
	exp_after := opt.explain()!
	defer {
		unsafe { exp_after.free() }
	}
	assert rep.topn_fused == 1
	assert exp_before == exp_after
	mut full_res := p.collect(mut ctx, ecfg)!
	defer {
		full_res.destroy()
	}
	mut topn_res := opt.collect(mut ctx, ecfg)!
	defer {
		topn_res.destroy()
	}
	assert topn_res.row_count() == full_res.row_count()
	for r in 0 .. full_res.row_count() {
		id1, ok1 := full_res.column[i64]('id')!.at(r)!
		id2, ok2 := topn_res.column[i64]('id')!.at(r)!
		assert ok1 == ok2 && id1 == id2
		t1, to1 := full_res.string_column('pay')!.at(r)!
		t2, to2 := topn_res.string_column('pay')!.at(r)!
		assert to1 == to2 && (!to1 || t1.equals(t2))
	}
}

fn qe_assert_ac51_reject_nan_case(nb &columnar.Batch, lim_cnt int, ecfg ExecConfig, mut ctx bctx.Context) ! {
	mut p_nan := scan_batch(nb, qe_default_plan_cfg(.reject_nan))!
	defer {
		p_nan.destroy()
	}
	nk := [SortKey{ column: 'k', direction: .asc, nulls: .nulls_last }]
	defer {
		unsafe { nk.free() }
	}
	p_nan.sort(nk)!
	p_nan.limit(0, lim_cnt)!
	mut opt_nan := optimize(&p_nan, OptimizerConfig{
		mode:          .enabled
		topn_pushdown: true
	})!
	defer {
		opt_nan.destroy()
	}
	if mut r1 := p_nan.collect(mut ctx, ecfg) {
		r1.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_non_finite
		errors.destroy_error(err)
	}
	if mut r2 := opt_nan.collect(mut ctx, ecfg) {
		r2.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_non_finite
		errors.destroy_error(err)
	}
}

fn test_ac50_three_valued_bitmask_and_error_precedence_oracle() ! {
	// 1) Kleene 3-valued NULL inside AND / OR / NOT and late-materialized Filter -> Project.
	fields := [
		schema.FieldSpec{ id: 1, name: 'id', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 2, name: 'a', kind: .bool_t, requirement: .optional },
		schema.FieldSpec{ id: 3, name: 'b', kind: .bool_t, requirement: .optional },
		schema.FieldSpec{ id: 4, name: 'x', kind: .i64_t, requirement: .optional },
		schema.FieldSpec{ id: 5, name: 'y', kind: .f64_t, requirement: .optional },
		schema.FieldSpec{ id: 6, name: 'tag', kind: .string_t, requirement: .optional },
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('ac50_tbl', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })!
	defer {
		s.destroy()
	}
	// 145 rows spanning 3 u64 words, covering all 9 (a,b) combinations repeatedly + NULLs + zeros.
	nrows := 145
	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         nrows
		max_string_bytes: 1024
		nan_policy:       .allow_nan
	})!
	defer {
		bb.destroy()
	}
	for r in 0 .. nrows {
		bb.append_i64(0, i64(r))!
		av := r % 3
		bv := (r / 3) % 3
		if av == 2 {
			bb.append_null(1)!
		} else {
			bb.append_bool(1, av == 1)!
		}
		if bv == 2 {
			bb.append_null(2)!
		} else {
			bb.append_bool(2, bv == 1)!
		}
		if r % 9 == 0 {
			bb.append_null(3)!
		} else {
			bb.append_i64(3, i64((r % 11) - 3))!
		}
		if r % 10 == 0 {
			bb.append_null(4)!
		} else if r == 7 {
			bb.append_f64(4, math.nan())!
		} else {
			bb.append_f64(4, f64(r % 20) - 5.0)!
		}
		if r % 6 == 0 {
			bb.append_null(5)!
		} else if (r & 1) == 0 {
			bb.append_string(5, 'keep')!
		} else {
			bb.append_string(5, 'drop')!
		}
	}
	mut full := bb.finish()!
	defer {
		full.destroy()
	}
	// Non-byte-aligned slice (offset 5, length 135) to stress word shifting & tail masking.
	mut b := full.slice(5, 135)!
	defer {
		b.destroy()
	}

	mut eb := new_expr_builder(ExprBuilderConfig{ max_nodes: 64, max_depth: 16 })!
	defer {
		eb.destroy()
	}
	ca := eb.col('a')!
	cb := eb.col('b')!
	cx := eb.col('x')!
	cy := eb.col('y')!
	ct := eb.col('tag')!

	// NOT(a AND b): TRUE when a=NULL, b=FALSE (because NULL AND FALSE = FALSE -> NOT FALSE = TRUE)!
	// Also test (a OR b), ((x >= 0) AND (y < 10.0)) OR (tag == 'keep'), IS NULL(x), IS NOT NULL(y).
	and_ab := eb.and(ca, cb)!
	not_and_ab := eb.not(and_ab)!
	or_ab := eb.or_expr(ca, cb)!
	not_or_ab := eb.not(or_ab)!
	l0 := eb.lit_i64(0)!
	x_ge_0 := eb.ge(cx, l0)!
	lf10 := eb.lit_f64(10.0)!
	y_lt_10 := eb.lt(cy, lf10)!
	xy_and := eb.and(x_ge_0, y_lt_10)!
	lkeep := eb.lit_str('keep')!
	t_eq := eb.eq(ct, lkeep)!
	compound := eb.or_expr(xy_and, t_eq)!
	is_n := eb.is_null(cx)!
	is_nn := eb.is_not_null(cy)!
	combo := eb.and(is_n, is_nn)!

	mut e1 := eb.build(not_and_ab)!
	mut e2 := eb.build(not_or_ab)!
	mut e3 := eb.build(compound)!
	mut e4 := eb.build(combo)!
	defer {
		e1.destroy()
		e2.destroy()
		e3.destroy()
		e4.destroy()
	}

	sem := PlanSemantics{ nan_policy: .ieee_754, overflow_policy: .checked_error }
	proj := ['id', 'tag']
	defer {
		unsafe { (&array(&proj)).free() }
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}

	// Differential oracle: scalar eval_expr row-by-row vs vectorized exec_filter_batch AND Filter->Project.
	expr_list := [&e1, &e2, &e3, &e4]
	defer {
		unsafe { expr_list.free() }
	}
	for ep in expr_list {
		qe_assert_ac50_expr_matches_scalar(ep, &b, proj, sem, mut ctx)!
	}

	// 2) Short-circuit errors: FALSE AND (10 / x > 0) and TRUE OR (10 / x > 0) MUST NOT fail on x == 0;
	// NULL AND (10 / x > 0) MUST fail with err_division_by_zero.
	efields := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .bool_t, requirement: .optional },
		schema.FieldSpec{ id: 2, name: 'x', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 3, name: 'z', kind: .i64_t, requirement: .required },
	]
	defer {
		unsafe { efields.free() }
	}
	mut es := schema.new_schema('ac50_err', schema.SchemaVersion{ major: 1 }, efields,
		schema.SchemaLimits{ max_fields: 8, max_name_bytes: 16 })!
	defer {
		es.destroy()
	}
	mut ebb := columnar.new_batch_builder(&es, columnar.BatchConfig{
		max_rows:   4
		nan_policy: .allow_nan
	})!
	defer {
		ebb.destroy()
	}
	ebb.append_bool(0, false)!
	ebb.append_i64(1, 0)!
	ebb.append_i64(2, 1)!
	ebb.append_bool(0, true)!
	ebb.append_i64(1, 2)!
	ebb.append_i64(2, 1)!
	mut eb_sc := ebb.finish()!
	defer {
		eb_sc.destroy()
	}
	mut eb2 := new_expr_builder(ExprBuilderConfig{ max_nodes: 32, max_depth: 16 })!
	defer {
		eb2.destroy()
	}
	ck := eb2.col('k')!
	cx2 := eb2.col('x')!
	c10 := eb2.lit_i64(10)!
	c0 := eb2.lit_i64(0)!
	div_x := eb2.div(c10, cx2)!
	div_gt := eb2.gt(div_x, c0)!
	sc_and := eb2.and(ck, div_gt)!
	mut e_sc_and := eb2.build(sc_and)!
	defer {
		e_sc_and.destroy()
	}
	mut p_sc := scan_batch(&eb_sc, qe_default_plan_cfg(.ieee_754))!
	defer {
		p_sc.destroy()
	}
	p_sc.filter(&e_sc_and)!
	mut r_sc := p_sc.collect(mut ctx, qe_default_exec_cfg(4))!
	defer {
		r_sc.destroy()
	}
	assert r_sc.row_count() == 1

	// TRUE OR (10 / x > 0) short-circuits on x == 0 without error.
	mut ebb_or := columnar.new_batch_builder(&es, columnar.BatchConfig{
		max_rows:   2
		nan_policy: .allow_nan
	})!
	defer {
		ebb_or.destroy()
	}
	ebb_or.append_bool(0, true)!
	ebb_or.append_i64(1, 0)!
	ebb_or.append_i64(2, 1)!
	mut b_or := ebb_or.finish()!
	defer {
		b_or.destroy()
	}
	sc_or := eb2.or_expr(ck, div_gt)!
	mut e_sc_or := eb2.build(sc_or)!
	defer {
		e_sc_or.destroy()
	}
	mut p_or := scan_batch(&b_or, qe_default_plan_cfg(.ieee_754))!
	defer {
		p_or.destroy()
	}
	p_or.filter(&e_sc_or)!
	mut r_or := p_or.collect(mut ctx, qe_default_exec_cfg(4))!
	defer {
		r_or.destroy()
	}
	assert r_or.row_count() == 1

	// NULL AND (10 / x > 0) and NULL OR (10 / x > 0) MUST evaluate right and fail with err_division_by_zero.
	mut ebb_nl := columnar.new_batch_builder(&es, columnar.BatchConfig{
		max_rows:   2
		nan_policy: .allow_nan
	})!
	defer {
		ebb_nl.destroy()
	}
	ebb_nl.append_null(0)!
	ebb_nl.append_i64(1, 0)!
	ebb_nl.append_i64(2, 1)!
	mut b_nl := ebb_nl.finish()!
	defer {
		b_nl.destroy()
	}
	mut p_nla := scan_batch(&b_nl, qe_default_plan_cfg(.ieee_754))!
	defer {
		p_nla.destroy()
	}
	p_nla.filter(&e_sc_and)!
	if mut out := p_nla.collect(mut ctx, qe_default_exec_cfg(4)) {
		out.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_division_by_zero
		errors.destroy_error(err)
	}
	mut p_nlo := scan_batch(&b_nl, qe_default_plan_cfg(.ieee_754))!
	defer {
		p_nlo.destroy()
	}
	p_nlo.filter(&e_sc_or)!
	if mut out := p_nlo.collect(mut ctx, qe_default_exec_cfg(4)) {
		out.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_division_by_zero
		errors.destroy_error(err)
	}

	// 3) First-error precedence across rows:
	// row 0: (z + 1 > 0) [ok, true] AND (10 / x > 0) [div_by_zero on row 0!]
	// row 1: (z + 1 > 0) [overflow on row 1 because z=max_i64!] AND (10 / x > 0) [ok]
	// Scalar row-by-row hits row 0's err_division_by_zero FIRST; reversing rows hits err_overflow FIRST!
	mut ebb_p := columnar.new_batch_builder(&es, columnar.BatchConfig{
		max_rows:   2
		nan_policy: .allow_nan
	})!
	defer {
		ebb_p.destroy()
	}
	ebb_p.append_bool(0, true)!
	ebb_p.append_i64(1, 0)!
	ebb_p.append_i64(2, 5)!
	ebb_p.append_bool(0, true)!
	ebb_p.append_i64(1, 2)!
	ebb_p.append_i64(2, max_i64)!
	mut b_prec := ebb_p.finish()!
	defer {
		b_prec.destroy()
	}
	cz := eb2.col('z')!
	c1 := eb2.lit_i64(1)!
	z_add := eb2.add(cz, c1)!
	z_gt := eb2.gt(z_add, c0)!
	both_fallible := eb2.and(z_gt, div_gt)!
	mut e_prec := eb2.build(both_fallible)!
	defer {
		e_prec.destroy()
	}
	mut p_prec := scan_batch(&b_prec, qe_default_plan_cfg(.ieee_754))!
	defer {
		p_prec.destroy()
	}
	p_prec.filter(&e_prec)!
	if mut out := p_prec.collect(mut ctx, qe_default_exec_cfg(4)) {
		out.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_division_by_zero
		errors.destroy_error(err)
	}
}

fn test_ac51_topn_stable_heap_differential_oracle() ! {
	fields := [
		schema.FieldSpec{ id: 1, name: 'id', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 2, name: 'k1', kind: .i64_t, requirement: .optional },
		schema.FieldSpec{ id: 3, name: 'k2', kind: .f64_t, requirement: .optional },
		schema.FieldSpec{ id: 4, name: 'pay', kind: .string_t, requirement: .optional },
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := alloc_slot[schema.Schema]()!
	unsafe {
		*s = schema.new_schema('ac51_tbl', schema.SchemaVersion{ major: 1 }, fields,
			schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }) or {
			free_slot(s)
			return err
		}
	}
	defer {
		s.destroy()
		free_slot(s)
	}
	// Build 4 separate batches (200 rows total) with heavy duplicate keys, NULLs, -0.0/+0.0, NaN.
	mut b_list := []columnar.Batch{cap: 4}
	defer {
		for i in 0 .. b_list.len {
			b_list[i].destroy()
		}
		unsafe { (&array(&b_list)).free() }
	}
	mut x := u64(987654321)
	for bi in 0 .. 4 {
		mut bb := alloc_slot[columnar.BatchBuilder]()!
		unsafe {
			*bb = columnar.new_batch_builder(s, columnar.BatchConfig{
				max_rows:         50
				max_string_bytes: 512
				nan_policy:       .allow_nan
			}) or {
				free_slot(bb)
				return err
			}
		}
		for r in 0 .. 50 {
			gid := bi * 50 + r
			x = x * 6364136223846793005 + 1442695040888963407
			bb.append_i64(0, i64(gid))!
			if gid % 11 == 0 {
				bb.append_null(1)!
			} else {
				bb.append_i64(1, i64((x >> 32) % 9))!
			}
			if gid % 13 == 0 {
				bb.append_null(2)!
			} else if gid % 29 == 0 {
				bb.append_f64(2, math.nan())!
			} else if gid % 17 == 0 {
				bb.append_f64(2, -0.0)!
			} else {
				bb.append_f64(2, f64((x >> 16) % 7))!
			}
			if gid % 5 == 0 {
				bb.append_null(3)!
			} else if (gid & 1) == 0 {
				bb.append_string(3, 'p0')!
			} else {
				bb.append_string(3, 'p1')!
			}
		}
		b_list << bb.finish()!
		bb.destroy()
		free_slot(bb)
	}
	b_ptrs := unsafe { [&b_list[0], &b_list[1], &b_list[2], &b_list[3]] }
	defer {
		unsafe { b_ptrs.free() }
	}

	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	ecfg := qe_default_exec_cfg(16)

	// Test all 4 (ASC/DESC x NULLS_FIRST/NULLS_LAST) combinations + LIMIT 0 + OFFSET + overflow boundary.
	dirs := [SortDirection.asc, .desc]
	null_ords := [NullOrder.nulls_first, .nulls_last]
	offsets := [0, 7, 195, max_int - 3]
	counts := [0, 10, 25]
	defer {
		unsafe {
			dirs.free()
			null_ords.free()
			offsets.free()
			counts.free()
		}
	}
	for d1 in dirs {
		for n1 in null_ords {
			for off in offsets {
				for cnt in counts {
					qe_assert_ac51_topn_parity_case(b_ptrs, d1, n1, off, cnt, ecfg, mut
						ctx)!
				}
			}
		}
	}

	// Verify .reject_nan parity on BOTH excluded key AND excluded non-key float columns (including LIMIT 0!).
	nfields := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 2, name: 'other_f', kind: .f64_t, requirement: .optional },
	]
	defer {
		unsafe { nfields.free() }
	}
	mut ns := schema.new_schema('ac51_nan', schema.SchemaVersion{ major: 1 }, nfields,
		schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	defer {
		ns.destroy()
	}
	mut nbb := columnar.new_batch_builder(&ns, columnar.BatchConfig{
		max_rows:   4
		nan_policy: .allow_nan
	})!
	defer {
		nbb.destroy()
	}
	nbb.append_i64(0, 1)!
	nbb.append_f64(1, 1.0)!
	nbb.append_i64(0, 999)!
	nbb.append_f64(1, math.nan())!
	mut nb := nbb.finish()!
	defer {
		nb.destroy()
	}
	lim_cnts := [0, 1]
	defer {
		unsafe { lim_cnts.free() }
	}
	for lim_cnt in lim_cnts {
		qe_assert_ac51_reject_nan_case(&nb, lim_cnt, ecfg, mut ctx)!
	}

	// Verify Top-N uses O(K) budget (succeeds under tight budget where full sort fails).
	mut p_mem := scan_batches(b_ptrs, qe_default_plan_cfg(.ieee_754))!
	defer { p_mem.destroy() }
	mk := [SortKey{ column: 'k1', direction: .asc, nulls: .nulls_last }]
	defer { unsafe { mk.free() } }
	p_mem.sort(mk)!
	p_mem.limit(0, 5)!
	mut opt_mem := optimize(&p_mem, OptimizerConfig{
		mode:          .enabled
		topn_pushdown: true
	})!
	defer { opt_mem.destroy() }
	tight := ExecConfig{
		batch_size:          5
		memory_budget_bytes: 5120
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	}
	if mut fr := p_mem.collect(mut ctx, tight) {
		fr.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_memory_budget_exceeded
		errors.destroy_error(err)
	}
	mut tr := opt_mem.collect(mut ctx, tight)!
	defer { tr.destroy() }
	assert tr.row_count() == 5

	// Verify offset + count overflow boundary (valid small offset + max_int count) matches full sort.
	qe_assert_ac51_topn_parity_case(b_ptrs, .asc, .nulls_last, 2, max_int, ecfg, mut
		ctx)!

	// Verify projection_pushdown + topn_pushdown preserves .reject_nan on pruned non-key float
	// AND on floating-point sort key.
	mut p_pp := scan_batch(&nb, qe_default_plan_cfg(.reject_nan))!
	defer { p_pp.destroy() }
	nk_pp := [SortKey{ column: 'k', direction: .asc, nulls: .nulls_last }]
	proj_k := ['k']
	defer {
		unsafe {
			nk_pp.free()
			(&array(&proj_k)).free()
		}
	}
	p_pp.sort(nk_pp)!
	p_pp.limit(0, 1)!
	p_pp.project(proj_k)!
	mut opt_pp := optimize(&p_pp, OptimizerConfig{
		mode:                .enabled
		projection_pushdown: true
		topn_pushdown:       true
	})!
	defer { opt_pp.destroy() }
	if mut rpp := opt_pp.collect(mut ctx, ecfg) {
		rpp.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_non_finite
		errors.destroy_error(err)
	}

	// Verify floating-point sort key with NaN fails with err_non_finite under .reject_nan.
	mut p_fk := scan_batch(&nb, qe_default_plan_cfg(.reject_nan))!
	defer { p_fk.destroy() }
	fk_keys := [SortKey{ column: 'other_f', direction: .asc, nulls: .nulls_last }]
	defer { unsafe { fk_keys.free() } }
	p_fk.sort(fk_keys)!
	p_fk.limit(0, 1)!
	mut opt_fk := optimize(&p_fk, OptimizerConfig{
		mode:          .enabled
		topn_pushdown: true
	})!
	defer { opt_fk.destroy() }
	if mut rfk := opt_fk.collect(mut ctx, ecfg) {
		rfk.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_non_finite
		errors.destroy_error(err)
	}

	// Verify LIMIT 0 reports peak_memory_bytes == 0 even under memory_budget_bytes == 1.
	mut p_z := scan_batches(b_ptrs, qe_default_plan_cfg(.ieee_754))!
	defer { p_z.destroy() }
	p_z.sort(mk)!
	p_z.limit(0, 0)!
	mut opt_z := optimize(&p_z, OptimizerConfig{
		mode:          .enabled
		topn_pushdown: true
	})!
	defer { opt_z.destroy() }
	mut cur_z := opt_z.execute(mut ctx, ExecConfig{
		batch_size:          4
		memory_budget_bytes: 1
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})!
	defer { cur_z.destroy() }
	assert cur_z.stats().peak_memory_bytes == 0
}
