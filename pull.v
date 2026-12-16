module query

import base.context as bctx
import base.errors
import codec.schema
import flow
import query.columnar

// PullBatch is the single-struct return type of PullFn and PullCursor.next.
// Using a single struct instead of a tuple !(Batch, bool) guarantees clean C ABI
// codegen for external V 0.5.3 consumers across module boundaries.
pub struct PullBatch {
pub mut:
	batch     columnar.Batch
	has_batch bool
}

// PullFn pulls the next columnar.Batch from a single-reader streaming source.
// Returns PullBatch{ has_batch: false } on clean EOF.
pub type PullFn = fn (mut ctx bctx.Context, user_data voidptr) !PullBatch

// SourceCloseFn releases caller-owned source resources once when a PullCursor terminates.
pub type SourceCloseFn = fn (user_data voidptr)

// SourceRef is a zero-boxing single-reader streaming batch source passed to Plan.open_pull.
// Ownership transfer: on open_pull() error, caller retains s and may call s.close();
// once open_pull() succeeds, PullCursor owns s and invokes close_fn exactly once across
// EOF, LIMIT 0, cancel, error, close(), or destroy() — callers MUST NOT call s.close()
// after open_pull() succeeds.
pub struct SourceRef {
	pull_fn   PullFn        = unsafe { nil }
	close_fn  SourceCloseFn = unsafe { nil }
	user_data voidptr       = unsafe { nil }
	valid     bool
}

// new_source_ref constructs a validated SourceRef (pull_fn must be non-nil; close_fn may be nil).
pub fn new_source_ref(pull_fn PullFn, close_fn SourceCloseFn, user_data voidptr) !SourceRef {
	if voidptr(pull_fn) == unsafe { nil } {
		return errors.new_literal(err_invalid_config, .invalid_input, 'source pull_fn must not be nil')
	}
	return SourceRef{
		pull_fn:   pull_fn
		close_fn:  close_fn
		user_data: user_data
		valid:     true
	}
}

// is_valid reports whether s holds a non-nil pull_fn.
pub fn (s SourceRef) is_valid() bool {
	return s.valid && voidptr(s.pull_fn) != unsafe { nil }
}

// close invokes close_fn at most once and invalidates s (for caller cleanup when open_pull fails).
pub fn (mut s SourceRef) close() {
	if !s.valid {
		return
	}
	cfn := s.close_fn
	ud := s.user_data
	s = SourceRef{}
	if voidptr(cfn) != unsafe { nil } {
		cfn(ud)
	}
}

enum PullSourceMode {
	source_ref
	flow_source
	retained_batches
}

enum PullStageKind {
	stage_filter
	stage_project
	stage_filter_project
	stage_project_exprs
	stage_limit
}

struct PullStage {
mut:
	kind       PullStageKind
	preds      []Expr
	proj_cols  []string
	proj_exprs []Expr
	out_schema schema.Schema
	skip_rem   int
	count_rem  int
}

fn destroy_pull_stage(mut st PullStage) {
	for i in 0 .. st.preds.len {
		st.preds[i].destroy()
	}
	if st.preds.cap > 0 {
		unsafe { st.preds.free() }
	}
	free_string_slice(mut st.proj_cols)
	for i in 0 .. st.proj_exprs.len {
		st.proj_exprs[i].destroy()
	}
	if st.proj_exprs.cap > 0 {
		unsafe { st.proj_exprs.free() }
	}
	st.out_schema.destroy()
	st = PullStage{}
}

struct PullCursorState {
mut:
	mode            PullSourceMode
	src             SourceRef
	src_closed      bool
	flow_src        flow.SourceRef[columnar.Batch]
	in_batches      []columnar.Batch
	in_batch_idx    int
	declared_schema schema.Schema
	out_schema      schema.Schema
	needed_cols     []string
	stages          []PullStage
	pending         columnar.Batch
	has_pending     bool
	sem             PlanSemantics
	cfg             ExecConfig
	st              ExecStats
	eos             bool
	failed          bool
	closed          bool
}

// PullCursor is a lazy, single-owner pull-based streaming cursor over non-blocking
// query operators (Scan, Filter, Project, ProjectExprs, Limit).
// Independent of Plan once opened; under -gc none, destroy() MUST be called (idempotently)
// to release both source resources and the internal cursor state slot.
pub struct PullCursor {
mut:
	state &PullCursorState = unsafe { nil }
}

fn close_pull_source_once(mut st PullCursorState) {
	if st.mode == .source_ref && !st.src_closed {
		st.src_closed = true
		if voidptr(st.src.close_fn) != unsafe { nil } {
			st.src.close_fn(st.src.user_data)
		}
	}
}

fn destroy_pull_cursor_state(mut st PullCursorState) {
	close_pull_source_once(mut st)
	if st.has_pending {
		st.pending.destroy()
		st.has_pending = false
	}
	free_batch_slice(mut st.in_batches)
	st.in_batches = []columnar.Batch{}
	st.declared_schema.destroy()
	st.out_schema.destroy()
	free_string_slice(mut st.needed_cols)
	for i in 0 .. st.stages.len {
		destroy_pull_stage(mut st.stages[i])
	}
	if st.stages.cap > 0 {
		unsafe { st.stages.free() }
	}
	st.stages = []PullStage{}
	st.closed = true
}

fn collect_streaming_chain_from(p &Plan, start_idx int) ![]int {
	mut rev := []int{cap: p.nodes.len}
	mut ok := false
	defer {
		if !ok && rev.cap > 0 {
			unsafe { rev.free() }
		}
	}
	mut idx := start_idx
	for idx >= 0 && idx < p.nodes.len {
		n := &p.nodes[idx]
		rev << idx
		match n.kind {
			.node_scan_batch, .node_scan_source {
				ok = true
				return rev
			}
			.node_filter, .node_project, .node_project_exprs, .node_limit {
				idx = n.left
			}
			.node_aggregate, .node_join, .node_sort {
				return errors.new_literal(err_blocking_plan, .unsupported, 'blocking operator unsupported by lazy pull cursor')
			}
		}
	}
	return errors.new_literal(err_uninitialized, .invalid_input, 'malformed plan node chain')
}

fn collect_streaming_chain(p &Plan) ![]int {
	return collect_streaming_chain_from(p, p.root_idx)
}

fn open_internal_pull_from_node_no_limit(p &Plan, start_idx int, cfg ExecConfig) !PullCursor {
	rev := collect_streaming_chain_from(p, start_idx)!
	defer {
		if rev.cap > 0 {
			unsafe { rev.free() }
		}
	}
	// Preserve eager error semantics when a LIMIT sits above potentially fallible stages
	// inside a child subplan (e.g., Scan -> ProjectExpr(1/0) -> Limit(0) -> Sort).
	for idx in rev {
		if p.nodes[idx].kind == .node_limit {
			return errors.new_literal(err_blocking_plan, .unsupported, 'child limit uses eager evaluation for error parity')
		}
	}
	leaf := &p.nodes[rev[rev.len - 1]]
	mode := if leaf.kind == .node_scan_source {
		PullSourceMode.flow_source
	} else {
		PullSourceMode.retained_batches
	}
	return build_pull_cursor_from_chain(p, rev, mode, SourceRef{}, cfg)
}

fn build_pull_cursor_from_chain(p &Plan, rev_chain []int, mode PullSourceMode, src SourceRef, cfg ExecConfig) !PullCursor {
	leaf_idx := rev_chain[rev_chain.len - 1]
	leaf := &p.nodes[leaf_idx]

	mut st := alloc_slot[PullCursorState]()!
	// Defer ownership of src until all fallible state clones succeed so error-atomic
	// rollback never invokes src.close_fn when open_pull fails.
	st.src_closed = true
	mut ok := false
	defer {
		if !ok {
			destroy_pull_cursor_state(mut st)
			free_slot(st)
		}
	}
	st.mode = mode
	st.sem = p.cfg.semantics
	st.cfg = cfg
	st.out_schema = clone_schema_exact(&p.nodes[rev_chain[0]].out_schema)!
	if leaf.declared_schema.is_valid() {
		st.declared_schema = clone_schema_exact(&leaf.declared_schema)!
	} else {
		st.declared_schema = clone_schema_exact(&leaf.out_schema)!
	}
	if leaf.needed_cols.len > 0 {
		st.needed_cols = clone_string_slice(leaf.needed_cols)
	}
	if mode == .flow_source {
		st.flow_src = leaf.source
	} else if mode == .retained_batches && leaf.batches.len > 0 {
		st.in_batches = []columnar.Batch{cap: leaf.batches.len}
		for i in 0 .. leaf.batches.len {
			st.in_batches << leaf.batches[i].slice(0, leaf.batches[i].row_count())!
		}
	}

	// Build bottom-up stage list from leaf's parent up to root, fusing adjacent
	// Filter -> Project into a single late-materialized stage_filter_project.
	n_ops := rev_chain.len - 1
	st.stages = []PullStage{cap: if n_ops > 0 { n_ops } else { 1 }}
	mut has_zero_limit := false
	mut pos := rev_chain.len - 2
	for pos >= 0 {
		cur_node := &p.nodes[rev_chain[pos]]
		if cur_node.kind == .node_filter && pos - 1 >= 0
			&& p.nodes[rev_chain[pos - 1]].kind == .node_project {
			pnode := &p.nodes[rev_chain[pos - 1]]
			mut cloned_preds := []Expr{cap: cur_node.preds.len}
			for pi in 0 .. cur_node.preds.len {
				cloned_preds << clone_expr_owned(&cur_node.preds[pi]) or {
					for j in 0 .. cloned_preds.len {
						cloned_preds[j].destroy()
					}
					if cloned_preds.cap > 0 {
						unsafe { cloned_preds.free() }
					}
					return err
				}
			}
			st.stages << PullStage{
				kind:      .stage_filter_project
				preds:     cloned_preds
				proj_cols: clone_string_slice(pnode.proj_cols)
			}
			pos -= 2
			continue
		}
		match cur_node.kind {
			.node_filter {
				mut cloned_preds := []Expr{cap: cur_node.preds.len}
				for pi in 0 .. cur_node.preds.len {
					cloned_preds << clone_expr_owned(&cur_node.preds[pi]) or {
						for j in 0 .. cloned_preds.len {
							cloned_preds[j].destroy()
						}
						if cloned_preds.cap > 0 {
							unsafe { cloned_preds.free() }
						}
						return err
					}
				}
				st.stages << PullStage{
					kind:  .stage_filter
					preds: cloned_preds
				}
			}
			.node_project {
				st.stages << PullStage{
					kind:      .stage_project
					proj_cols: clone_string_slice(cur_node.proj_cols)
				}
			}
			.node_project_exprs {
				mut cloned_exprs := []Expr{cap: cur_node.proj_exprs.len}
				for ei in 0 .. cur_node.proj_exprs.len {
					cloned_exprs << clone_expr_owned(&cur_node.proj_exprs[ei]) or {
						for j in 0 .. cloned_exprs.len {
							cloned_exprs[j].destroy()
						}
						if cloned_exprs.cap > 0 {
							unsafe { cloned_exprs.free() }
						}
						return err
					}
				}
				out_s := clone_schema_exact(&cur_node.out_schema) or {
					for j in 0 .. cloned_exprs.len {
						cloned_exprs[j].destroy()
					}
					if cloned_exprs.cap > 0 {
						unsafe { cloned_exprs.free() }
					}
					return err
				}
				st.stages << PullStage{
					kind:       .stage_project_exprs
					proj_exprs: cloned_exprs
					out_schema: out_s
				}
			}
			.node_limit {
				if cur_node.limit_count == 0 {
					has_zero_limit = true
				}
				st.stages << PullStage{
					kind:      .stage_limit
					skip_rem:  cur_node.limit_offset
					count_rem: cur_node.limit_count
				}
			}
			else {
				return errors.new_literal(err_blocking_plan, .unsupported, 'blocking operator unsupported by lazy pull cursor')
			}
		}
		pos--
	}

	// All fallible setup succeeded; take ownership of src now.
	st.src = src
	st.src_closed = false
	if has_zero_limit {
		st.eos = true
		close_pull_source_once(mut st)
	}
	ok = true
	return PullCursor{
		state: st
	}
}

// open_pull opens a lazy PullCursor over a source-neutral scan_schema Plan bound to src.
// Rejects already-bound scan_batch/scan_source plans with err_invalid_config (use execute_pull
// for bound plans) and rejects blocking operators (Sort/Join/Aggregate) with err_blocking_plan
// (72021) before performing any pull.
// Error-atomic: on error, src is not pulled and not closed (caller retains src).
// On success: PullCursor owns src and invokes src.close_fn exactly once across EOF, LIMIT 0,
// context cancellation/deadline, runtime error, close(), or destroy().
pub fn (p &Plan) open_pull(mut ctx bctx.Context, src SourceRef, cfg ExecConfig) !PullCursor {
	cfg.validate()!
	check_ctx_ready(&ctx)!
	if !p.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan')
	}
	if !src.is_valid() {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid SourceRef')
	}
	if !p.has_unbound_schema {
		return errors.new_literal(err_invalid_config, .invalid_input, 'open_pull requires a source-neutral scan_schema plan; use execute_pull for bound plans')
	}
	mut rev := collect_streaming_chain(p)!
	defer {
		unsafe { rev.free() }
	}
	return build_pull_cursor_from_chain(p, rev, .source_ref, src, cfg)
}

// execute_pull opens a lazy PullCursor over a bound scan_batch or scan_source Plan.
// Shares single-use enforcement with Plan.execute() for scan_source plans, and rejects
// blocking operators (Sort/Join/Aggregate) with err_blocking_plan (72021) without
// consuming source_used or pulling from the source.
pub fn (p &Plan) execute_pull(mut ctx bctx.Context, cfg ExecConfig) !PullCursor {
	cfg.validate()!
	check_ctx_ready(&ctx)!
	if !p.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan')
	}
	if p.has_unbound_schema {
		return errors.new_literal(err_invalid_config, .invalid_input, 'scan_schema plan requires open_pull with SourceRef')
	}
	if p.has_source && p.source_used {
		return errors.new_literal(err_closed, .closed, 'scan_source plan already executed')
	}
	mut rev := collect_streaming_chain(p)!
	defer {
		unsafe { rev.free() }
	}
	mode := if p.has_source { PullSourceMode.flow_source } else { PullSourceMode.retained_batches }
	cur := build_pull_cursor_from_chain(p, rev, mode, SourceRef{}, cfg)!
	if p.has_source {
		mut mp := unsafe { &Plan(p) }
		mp.source_used = true
	}
	return cur
}

fn pull_one_raw_batch(mut st PullCursorState, mut ctx bctx.Context) !PullBatch {
	match st.mode {
		.source_ref {
			return st.src.pull_fn(mut ctx, st.src.user_data)
		}
		.flow_source {
			b, has := st.flow_src.next(mut ctx)!
			return PullBatch{
				batch:     b
				has_batch: has
			}
		}
		.retained_batches {
			if st.in_batch_idx >= st.in_batches.len {
				return PullBatch{
					has_batch: false
				}
			}
			b := st.in_batches[st.in_batch_idx].slice(0, st.in_batches[st.in_batch_idx].row_count())!
			st.in_batch_idx++
			return PullBatch{
				batch:     b
				has_batch: true
			}
		}
	}
}

struct PullStageResult {
mut:
	batch           columnar.Batch
	has_rows        bool
	limit_exhausted bool
}

fn apply_pull_stages(mut st PullCursorState, in_b columnar.Batch) !PullStageResult {
	mut slot := alloc_slot[columnar.Batch]()!
	unsafe {
		*slot = in_b
	}
	mut limit_exhausted := false
	for si in 0 .. st.stages.len {
		mut stage := &st.stages[si]
		match stage.kind {
			.stage_filter {
				fb, has := exec_filter_batch(slot, stage.preds, st.sem) or {
					slot.destroy()
					free_slot(slot)
					return err
				}
				slot.destroy()
				if !has {
					free_slot(slot)
					return PullStageResult{
						has_rows:        false
						limit_exhausted: limit_exhausted
					}
				}
				unsafe {
					*slot = fb
				}
			}
			.stage_project {
				pb := slot.project(stage.proj_cols) or {
					slot.destroy()
					free_slot(slot)
					return err
				}
				slot.destroy()
				unsafe {
					*slot = pb
				}
			}
			.stage_filter_project {
				mut mask_res := eval_filter_mask_words(stage.preds, slot, st.sem) or {
					slot.destroy()
					free_slot(slot)
					return err
				}
				if mask_res.selected == 0 {
					mask_res.destroy()
					slot.destroy()
					free_slot(slot)
					return PullStageResult{
						has_rows:        false
						limit_exhausted: limit_exhausted
					}
				}
				mut pb_slot := alloc_slot[columnar.Batch]() or {
					mask_res.destroy()
					slot.destroy()
					free_slot(slot)
					return err
				}
				unsafe {
					*pb_slot = slot.project(stage.proj_cols) or {
						free_slot(pb_slot)
						mask_res.destroy()
						slot.destroy()
						free_slot(slot)
						return err
					}
				}
				comp := pb_slot.compact_mask(mask_res.words) or {
					pb_slot.destroy()
					free_slot(pb_slot)
					mask_res.destroy()
					slot.destroy()
					free_slot(slot)
					return err
				}
				pb_slot.destroy()
				free_slot(pb_slot)
				mask_res.destroy()
				slot.destroy()
				unsafe {
					*slot = comp
				}
			}
			.stage_project_exprs {
				pe := exec_project_exprs_batch(slot, stage.proj_exprs, &stage.out_schema,
					st.sem) or {
					slot.destroy()
					free_slot(slot)
					return err
				}
				slot.destroy()
				unsafe {
					*slot = pe
				}
			}
			.stage_limit {
				if stage.count_rem == 0 {
					slot.destroy()
					free_slot(slot)
					return PullStageResult{
						has_rows:        false
						limit_exhausted: true
					}
				}
				rc := slot.row_count()
				if stage.skip_rem >= rc {
					stage.skip_rem -= rc
					slot.destroy()
					free_slot(slot)
					return PullStageResult{
						has_rows:        false
						limit_exhausted: limit_exhausted
					}
				}
				start := stage.skip_rem
				stage.skip_rem = 0
				avail := rc - start
				take := if avail < stage.count_rem { avail } else { stage.count_rem }
				stage.count_rem -= take
				if stage.count_rem == 0 {
					limit_exhausted = true
				}
				if take == 0 {
					slot.destroy()
					free_slot(slot)
					return PullStageResult{
						has_rows:        false
						limit_exhausted: limit_exhausted
					}
				}
				if start != 0 || take != rc {
					sl := slot.slice(start, take) or {
						slot.destroy()
						free_slot(slot)
						return err
					}
					slot.destroy()
					unsafe {
						*slot = sl
					}
				}
			}
		}
	}
	res_b := *slot
	free_slot(slot)
	return PullStageResult{
		batch:           res_b
		has_rows:        true
		limit_exhausted: limit_exhausted
	}
}

// next lazily pulls and transforms the next bounded columnar.Batch (0 < rows <= batch_size).
// Returns PullBatch{ has_batch: false } on clean EOF; returns err_closed after close()
// and err_uninitialized on zero-value PullCursor{}.
pub fn (mut c PullCursor) next(mut ctx bctx.Context) !PullBatch {
	if c.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pull cursor')
	}
	mut st := c.state
	if st.closed {
		return errors.new_literal(err_closed, .closed, 'pull cursor is closed')
	}
	check_ctx_ready(&ctx) or {
		close_pull_source_once(mut st)
		st.failed = true
		return err
	}
	if st.failed {
		return errors.new_literal(err_closed, .closed, 'pull cursor terminated after error')
	}
	if st.has_pending {
		pr := st.pending.row_count()
		if pr <= st.cfg.batch_size {
			out := st.pending
			st.pending = columnar.Batch{}
			st.has_pending = false
			st.st = ExecStats{
				batches_in:        st.st.batches_in
				batches_out:       st.st.batches_out + 1
				rows_in:           st.st.rows_in
				rows_out:          st.st.rows_out + u64(out.row_count())
				peak_memory_bytes: st.st.peak_memory_bytes
			}
			return PullBatch{
				batch:     out
				has_batch: true
			}
		}
		head := st.pending.slice(0, st.cfg.batch_size) or {
			close_pull_source_once(mut st)
			st.failed = true
			return err
		}
		tail := st.pending.slice(st.cfg.batch_size, pr - st.cfg.batch_size) or {
			mut h := head
			h.destroy()
			close_pull_source_once(mut st)
			st.failed = true
			return err
		}
		st.pending.destroy()
		st.pending = tail
		st.st = ExecStats{
			batches_in:        st.st.batches_in
			batches_out:       st.st.batches_out + 1
			rows_in:           st.st.rows_in
			rows_out:          st.st.rows_out + u64(head.row_count())
			peak_memory_bytes: st.st.peak_memory_bytes
		}
		return PullBatch{
			batch:     head
			has_batch: true
		}
	}
	if st.eos {
		close_pull_source_once(mut st)
		return PullBatch{
			has_batch: false
		}
	}

	for {
		check_ctx_ready(&ctx) or {
			close_pull_source_once(mut st)
			st.failed = true
			return err
		}
		mut pulled := pull_one_raw_batch(mut st, mut ctx) or {
			close_pull_source_once(mut st)
			st.failed = true
			return err
		}
		// Recheck context immediately after pull callback so mid-pull cancellation/deadline
		// is never masked by a returned batch or EOF.
		check_ctx_ready(&ctx) or {
			if pulled.has_batch {
				pulled.batch.destroy()
			}
			close_pull_source_once(mut st)
			st.failed = true
			return err
		}
		if !pulled.has_batch {
			st.eos = true
			close_pull_source_once(mut st)
			return PullBatch{
				has_batch: false
			}
		}
		mut work_slot := alloc_slot[columnar.Batch]() or {
			pulled.batch.destroy()
			close_pull_source_once(mut st)
			st.failed = true
			return err
		}
		unsafe {
			*work_slot = pulled.batch
		}
		if st.mode != .retained_batches {
			verify_batch_matches_schema(work_slot, &st.declared_schema) or {
				work_slot.destroy()
				free_slot(work_slot)
				close_pull_source_once(mut st)
				st.failed = true
				return err
			}
		}
		in_rows := u64(work_slot.row_count())
		in_bytes := work_slot.size_bytes()
		peak0 := if in_bytes > st.st.peak_memory_bytes { in_bytes } else { st.st.peak_memory_bytes }
		st.st = ExecStats{
			batches_in:        st.st.batches_in + 1
			batches_out:       st.st.batches_out
			rows_in:           st.st.rows_in + in_rows
			rows_out:          st.st.rows_out
			peak_memory_bytes: peak0
		}

		if st.needed_cols.len > 0 {
			proj := work_slot.project(st.needed_cols) or {
				work_slot.destroy()
				free_slot(work_slot)
				close_pull_source_once(mut st)
				st.failed = true
				return err
			}
			work_slot.destroy()
			unsafe {
				*work_slot = proj
			}
		}
		work_val := *work_slot
		free_slot(work_slot)

		mut stage_res := apply_pull_stages(mut st, work_val) or {
			close_pull_source_once(mut st)
			st.failed = true
			return err
		}
		if stage_res.limit_exhausted {
			st.eos = true
			close_pull_source_once(mut st)
		}
		if !stage_res.has_rows || stage_res.batch.row_count() == 0 {
			stage_res.batch.destroy()
			if st.eos {
				return PullBatch{
					has_batch: false
				}
			}
			continue
		}

		out_b := stage_res.batch
		out_bytes := out_b.size_bytes()
		peak1 := if out_bytes > st.st.peak_memory_bytes {
			out_bytes
		} else {
			st.st.peak_memory_bytes
		}
		if out_b.row_count() <= st.cfg.batch_size {
			st.st = ExecStats{
				batches_in:        st.st.batches_in
				batches_out:       st.st.batches_out + 1
				rows_in:           st.st.rows_in
				rows_out:          st.st.rows_out + u64(out_b.row_count())
				peak_memory_bytes: peak1
			}
			return PullBatch{
				batch:     out_b
				has_batch: true
			}
		}
		mut out_slot := alloc_slot[columnar.Batch]() or {
			mut ob := out_b
			ob.destroy()
			close_pull_source_once(mut st)
			st.failed = true
			return err
		}
		unsafe {
			*out_slot = out_b
		}
		head := out_slot.slice(0, st.cfg.batch_size) or {
			out_slot.destroy()
			free_slot(out_slot)
			close_pull_source_once(mut st)
			st.failed = true
			return err
		}
		tail := out_slot.slice(st.cfg.batch_size, out_slot.row_count() - st.cfg.batch_size) or {
			mut h := head
			h.destroy()
			out_slot.destroy()
			free_slot(out_slot)
			close_pull_source_once(mut st)
			st.failed = true
			return err
		}
		out_slot.destroy()
		free_slot(out_slot)
		st.pending = tail
		st.has_pending = true
		st.st = ExecStats{
			batches_in:        st.st.batches_in
			batches_out:       st.st.batches_out + 1
			rows_in:           st.st.rows_in
			rows_out:          st.st.rows_out + u64(head.row_count())
			peak_memory_bytes: peak1
		}
		return PullBatch{
			batch:     head
			has_batch: true
		}
	}
}

// output_schema returns an owned clone of c's output codec.schema.Schema.
pub fn (c &PullCursor) output_schema() !schema.Schema {
	if c.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pull cursor')
	}
	if c.state.closed {
		return errors.new_literal(err_closed, .closed, 'pull cursor is closed')
	}
	return clone_schema_exact(&c.state.out_schema)
}

// stats returns execution counters observed by c so far.
pub fn (c &PullCursor) stats() ExecStats {
	if c.state == unsafe { nil } {
		return ExecStats{}
	}
	return c.state.st
}

// is_closed reports whether c has been explicitly closed or is uninitialized.
pub fn (c &PullCursor) is_closed() bool {
	return c.state == unsafe { nil } || c.state.closed
}

// close releases buffered batches and invokes source close_fn at most once (idempotent).
pub fn (mut c PullCursor) close() {
	if c.state == unsafe { nil } {
		return
	}
	mut st := c.state
	if st.closed {
		return
	}
	destroy_pull_cursor_state(mut st)
}

// destroy releases all cursor state and backing heap slot idempotently under -gc none.
pub fn (mut c PullCursor) destroy() {
	if c.state == unsafe { nil } {
		return
	}
	mut st := c.state
	if !st.closed {
		destroy_pull_cursor_state(mut st)
	}
	free_slot(st)
	c.state = unsafe { nil }
}
