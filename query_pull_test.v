module query

import base.context as bctx
import base.errors
import codec.schema
import collections.hash
import flow
import query.columnar
import time

fn pull_make_schema() !schema.Schema {
	fields := [
		schema.FieldSpec{ id: 10, name: 'id', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 42, name: 'val', kind: .i64_t, requirement: .optional },
	]
	defer {
		unsafe { fields.free() }
	}
	return schema.new_schema('pull_tbl', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })
}

fn pull_make_batch(s &schema.Schema, start_id int, nrows int) !columnar.Batch {
	mut bb := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb = columnar.new_batch_builder(s, columnar.BatchConfig{
			max_rows:   if nrows > 0 { nrows } else { 1 }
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
	for r in 0 .. nrows {
		id := i64(start_id + r)
		bb.append_i64(0, id)!
		if (start_id + r) % 7 == 0 {
			bb.append_null(1)!
		} else {
			bb.append_i64(1, id * 2)!
		}
	}
	return bb.finish()
}

fn pull_plan_cfg() PlanConfig {
	return PlanConfig{
		max_nodes:      32
		max_expr_nodes: 64
		semantics:      PlanSemantics{
			nan_policy:      .ieee_754
			overflow_policy: .checked_error
		}
	}
}

fn pull_exec_cfg(bs int) ExecConfig {
	return ExecConfig{
		batch_size:          bs
		memory_budget_bytes: 1 << 20
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	}
}

struct GenPullSource {
mut:
	sch            schema.Schema
	total_batches  int
	rows_per_batch int
	pulled_batches int
	pulled_rows    int
	close_count    int
	fail_at_batch  int = -1
	bad_schema     bool
}

fn gen_pull_cb(mut ctx bctx.Context, user_data voidptr) !PullBatch {
	_ = ctx
	mut st := unsafe { &GenPullSource(user_data) }
	if st.fail_at_batch >= 0 && st.pulled_batches == st.fail_at_batch {
		return errors.new_literal(err_io_failed, .unavailable, 'injected pull source error')
	}
	if st.pulled_batches >= st.total_batches {
		return PullBatch{
			has_batch: false
		}
	}
	if st.bad_schema {
		bad_fields := [
			schema.FieldSpec{ id: 1, name: 'other', kind: .i64_t, requirement: .required },
		]
		defer {
			unsafe { bad_fields.free() }
		}
		mut bs := alloc_slot[schema.Schema]()!
		unsafe {
			*bs = schema.new_schema('wrong', schema.SchemaVersion{ major: 1 }, bad_fields,
				schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 }) or {
				free_slot(bs)
				return err
			}
		}
		defer {
			bs.destroy()
			free_slot(bs)
		}
		mut bb := alloc_slot[columnar.BatchBuilder]()!
		unsafe {
			*bb = columnar.new_batch_builder(bs, columnar.BatchConfig{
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
		b := bb.finish()!
		st.pulled_batches++
		st.pulled_rows += b.row_count()
		return PullBatch{
			batch:     b
			has_batch: true
		}
	}
	start := st.pulled_batches * st.rows_per_batch
	b := pull_make_batch(&st.sch, start, st.rows_per_batch)!
	st.pulled_batches++
	st.pulled_rows += b.row_count()
	return PullBatch{
		batch:     b
		has_batch: true
	}
}

fn gen_close_cb(user_data voidptr) {
	mut st := unsafe { &GenPullSource(user_data) }
	st.close_count++
}

fn gen_flow_cb(mut ctx bctx.Context, user_data voidptr) !(columnar.Batch, bool) {
	pb := gen_pull_cb(mut ctx, user_data)!
	return pb.batch, pb.has_batch
}

fn test_pull_cursor_1000_batches_limit_10_pulls_once() ! {
	mut s := pull_make_schema()!
	defer {
		s.destroy()
	}
	mut st := GenPullSource{
		sch:            clone_schema_exact(&s)!
		total_batches:  1000
		rows_per_batch: 256
	}
	defer {
		st.sch.destroy()
	}
	mut plan := scan_schema(&s, pull_plan_cfg())!
	defer {
		plan.destroy()
	}
	plan.limit(0, 10)!
	assert plan.is_streaming()

	src := new_source_ref(gen_pull_cb, gen_close_cb, voidptr(&st))!
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut cur := plan.open_pull(mut ctx, src, pull_exec_cfg(256))!
	defer {
		cur.destroy()
	}
	// Destroy Plan immediately to prove PullCursor is independent of Plan lifetime.
	plan.destroy()

	mut pb := cur.next(mut ctx)!
	assert pb.has_batch && pb.batch.row_count() == 10
	v0, ok0 := pb.batch.column[i64]('id')!.at(0)!
	v9, ok9 := pb.batch.column[i64]('id')!.at(9)!
	assert ok0 && v0 == 0 && ok9 && v9 == 9
	pb.batch.destroy()

	pb_eof := cur.next(mut ctx)!
	assert !pb_eof.has_batch
	assert st.pulled_batches == 1
	assert st.pulled_rows == 256
	assert st.close_count == 1
	assert cur.stats().batches_in == 1
	assert cur.stats().rows_out == 10

	// Idempotent close/destroy never calls close_fn a second time.
	cur.close()
	cur.close()
	if _ := cur.next(mut ctx) {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}
	cur.destroy()
	cur.destroy()
	assert st.close_count == 1
}

fn test_pull_cursor_limit_zero_does_zero_pulls_and_closes_once() ! {
	mut s := pull_make_schema()!
	defer {
		s.destroy()
	}
	mut st := GenPullSource{
		sch:            clone_schema_exact(&s)!
		total_batches:  50
		rows_per_batch: 64
	}
	defer {
		st.sch.destroy()
	}
	mut plan := scan_schema(&s, pull_plan_cfg())!
	defer {
		plan.destroy()
	}
	mut pred := gt('val', scalar_i64(10))!
	defer {
		pred.destroy()
	}
	plan.filter(&pred)!
	plan.limit(0, 0)!
	proj := ['id']
	defer {
		unsafe { (&array(&proj)).free() }
	}
	plan.project(proj)!

	src := new_source_ref(gen_pull_cb, gen_close_cb, voidptr(&st))!
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut cur := plan.open_pull(mut ctx, src, pull_exec_cfg(64))!
	defer {
		cur.destroy()
	}
	assert st.pulled_batches == 0
	assert st.close_count == 1
	pb := cur.next(mut ctx)!
	assert !pb.has_batch
	assert st.pulled_batches == 0
	assert st.close_count == 1
	cur.destroy()
	assert st.close_count == 1
}

fn test_pull_cursor_blocking_plans_rejected_with_72021_and_zero_pulls() ! {
	mut s := pull_make_schema()!
	defer {
		s.destroy()
	}
	mut b := pull_make_batch(&s, 0, 4)!
	defer {
		b.destroy()
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	ecfg := pull_exec_cfg(4)

	// 1) Sort
	mut st_sort := GenPullSource{ sch: clone_schema_exact(&s)!, total_batches: 5, rows_per_batch: 4 }
	defer { st_sort.sch.destroy() }
	mut p_sort := scan_schema(&s, pull_plan_cfg())!
	defer { p_sort.destroy() }
	skeys := [SortKey{ column: 'id', direction: .asc, nulls: .nulls_last }]
	defer { unsafe { skeys.free() } }
	p_sort.sort(skeys)!
	assert !p_sort.is_streaming()
	src_s := new_source_ref(gen_pull_cb, gen_close_cb, voidptr(&st_sort))!
	if mut c := p_sort.open_pull(mut ctx, src_s, ecfg) {
		c.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_blocking_plan
		errors.destroy_error(err)
	}
	assert st_sort.pulled_batches == 0
	assert st_sort.close_count == 0

	// 2) Aggregate
	mut p_agg := scan_schema(&s, pull_plan_cfg())!
	defer { p_agg.destroy() }
	aggs := [AggSpec{ kind: .count_all, output_name: 'cnt' }]
	defer { unsafe { aggs.free() } }
	p_agg.group_by([]string{}, aggs)!
	assert !p_agg.is_streaming()
	if mut c := p_agg.open_pull(mut ctx, src_s, ecfg) {
		c.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_blocking_plan
		errors.destroy_error(err)
	}
	assert st_sort.pulled_batches == 0

	// 3) Join
	mut p_left := scan_schema(&s, pull_plan_cfg())!
	defer { p_left.destroy() }
	mut p_right := scan_batch(&b, pull_plan_cfg())!
	defer { p_right.destroy() }
	jkeys := ['id']
	defer { unsafe { (&array(&jkeys)).free() } }
	p_left.join(&p_right, JoinConfig{
		kind:         .inner
		on_left:      jkeys
		on_right:     jkeys
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	})!
	assert !p_left.is_streaming()
	if mut c := p_left.open_pull(mut ctx, src_s, ecfg) {
		c.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_blocking_plan
		errors.destroy_error(err)
	}
	assert st_sort.pulled_batches == 0
}

fn test_pull_cursor_disambiguation_and_shared_single_use() ! {
	mut s := pull_make_schema()!
	defer {
		s.destroy()
	}
	mut b := pull_make_batch(&s, 0, 8)!
	defer {
		b.destroy()
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	ecfg := pull_exec_cfg(4)

	mut st := GenPullSource{ sch: clone_schema_exact(&s)!, total_batches: 2, rows_per_batch: 4 }
	defer { st.sch.destroy() }
	src := new_source_ref(gen_pull_cb, gen_close_cb, voidptr(&st))!

	// open_pull rejects bound scan_batch plan (conflicting double binding).
	mut p_batch := scan_batch(&b, pull_plan_cfg())!
	defer { p_batch.destroy() }
	if mut c := p_batch.open_pull(mut ctx, src, ecfg) {
		c.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	// execute and execute_pull reject unbound scan_schema plan.
	mut p_unbound := scan_schema(&s, pull_plan_cfg())!
	defer { p_unbound.destroy() }
	if mut c := p_unbound.execute(mut ctx, ecfg) {
		c.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	if mut c := p_unbound.execute_pull(mut ctx, ecfg) {
		c.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	// scan_source: open_pull rejects double binding; execute_pull and execute share single-use.
	mut st_flow := GenPullSource{ sch: clone_schema_exact(&s)!, total_batches: 3, rows_per_batch: 4 }
	defer { st_flow.sch.destroy() }
	fsrc := flow.new_source_ref[columnar.Batch](gen_flow_cb, voidptr(&st_flow))!
	mut p_src := scan_source(&s, fsrc, pull_plan_cfg())!
	defer { p_src.destroy() }
	if mut c := p_src.open_pull(mut ctx, src, ecfg) {
		c.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	mut cur1 := p_src.execute_pull(mut ctx, ecfg)!
	defer { cur1.destroy() }
	// Second execution via eager execute() must fail closed with err_closed.
	if mut cur2 := p_src.execute(mut ctx, ecfg) {
		cur2.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}
	// Second execute_pull also fails with err_closed.
	if mut cur3 := p_src.execute_pull(mut ctx, ecfg) {
		cur3.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}
}

fn test_pull_cursor_cancel_deadline_error_and_early_destroy_close_once() ! {
	mut s := pull_make_schema()!
	defer {
		s.destroy()
	}
	ecfg := pull_exec_cfg(4)

	// 1) Cancellation mid-stream closes source exactly once.
	mut st_can := GenPullSource{ sch: clone_schema_exact(&s)!, total_batches: 10, rows_per_batch: 4 }
	defer { st_can.sch.destroy() }
	mut p := scan_schema(&s, pull_plan_cfg())!
	defer { p.destroy() }
	mut bg := bctx.background()
	defer { bg.destroy() }
	mut cctx, mut cancel := bctx.with_cancel_bounded(mut bg, 4, 4)!
	defer {
		cancel.close()
		cctx.destroy()
	}
	src_can := new_source_ref(gen_pull_cb, gen_close_cb, voidptr(&st_can))!
	mut cur_can := p.open_pull(mut cctx, src_can, ecfg)!
	defer { cur_can.destroy() }
	mut pb1 := cur_can.next(mut cctx)!
	assert pb1.has_batch
	pb1.batch.destroy()
	cancel.cancel()
	if _ := cur_can.next(mut cctx) {
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}
	assert st_can.close_count == 1
	cur_can.destroy()
	assert st_can.close_count == 1

	// 2) Pull error closes source exactly once.
	mut st_err := GenPullSource{
		sch:            clone_schema_exact(&s)!
		total_batches:  10
		rows_per_batch: 4
		fail_at_batch:  1
	}
	defer { st_err.sch.destroy() }
	src_err := new_source_ref(gen_pull_cb, gen_close_cb, voidptr(&st_err))!
	mut cur_err := p.open_pull(mut bg, src_err, ecfg)!
	defer { cur_err.destroy() }
	mut pb_ok := cur_err.next(mut bg)!
	assert pb_ok.has_batch
	pb_ok.batch.destroy()
	if _ := cur_err.next(mut bg) {
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	assert st_err.close_count == 1
	cur_err.destroy()
	assert st_err.close_count == 1

	// 3) Schema mismatch closes source exactly once.
	mut st_bad := GenPullSource{
		sch:            clone_schema_exact(&s)!
		total_batches:  5
		rows_per_batch: 4
		bad_schema:     true
	}
	defer { st_bad.sch.destroy() }
	src_bad := new_source_ref(gen_pull_cb, gen_close_cb, voidptr(&st_bad))!
	mut cur_bad := p.open_pull(mut bg, src_bad, ecfg)!
	defer { cur_bad.destroy() }
	if _ := cur_bad.next(mut bg) {
		assert false
	} else {
		assert errors.code_of(err) == err_schema_mismatch
		errors.destroy_error(err)
	}
	assert st_bad.close_count == 1

	// 4) Expired deadline closes source once.
	mut dctx, mut dcancel := bctx.with_timeout_bounded(mut bg, 1 * time.millisecond, 4, 4)!
	defer {
		dcancel.close()
		dctx.destroy()
	}
	time.sleep(5 * time.millisecond)
	mut st_dl := GenPullSource{ sch: clone_schema_exact(&s)!, total_batches: 5, rows_per_batch: 4 }
	defer { st_dl.sch.destroy() }
	src_dl := new_source_ref(gen_pull_cb, gen_close_cb, voidptr(&st_dl))!
	mut cur_dl := p.open_pull(mut bg, src_dl, ecfg)!
	defer { cur_dl.destroy() }
	if _ := cur_dl.next(mut dctx) {
		assert false
	} else {
		assert errors.code_of(err) == err_deadline_exceeded
		errors.destroy_error(err)
	}
	assert st_dl.close_count == 1

	// 5) Early destroy before EOF closes source once.
	mut st_early := GenPullSource{ sch: clone_schema_exact(&s)!, total_batches: 50, rows_per_batch: 4 }
	defer { st_early.sch.destroy() }
	src_early := new_source_ref(gen_pull_cb, gen_close_cb, voidptr(&st_early))!
	mut cur_early := p.open_pull(mut bg, src_early, ecfg)!
	mut pb_e := cur_early.next(mut bg)!
	assert pb_e.has_batch
	pb_e.batch.destroy()
	cur_early.destroy()
	assert st_early.pulled_batches == 1
	assert st_early.close_count == 1
}

fn pull_assert_lazy_vs_eager_case(s &schema.Schema, pred &Expr, proj []string, ref_b &columnar.Batch, bs int, mut ctx bctx.Context) ! {
	mut st := GenPullSource{
		sch:            clone_schema_exact(s)!
		total_batches:  10
		rows_per_batch: 20
	}
	defer {
		st.sch.destroy()
	}
	mut p_lazy := scan_schema(s, pull_plan_cfg())!
	defer {
		p_lazy.destroy()
	}
	p_lazy.filter(pred)!
	p_lazy.project(proj)!
	p_lazy.limit(5, 37)!
	mut opt_lazy := optimize(&p_lazy, OptimizerConfig{
		mode:                .enabled
		predicate_pushdown:  true
		projection_pushdown: true
		filter_fusion:       true
		constant_folding:    true
	})!
	defer {
		opt_lazy.destroy()
	}

	src := new_source_ref(gen_pull_cb, gen_close_cb, voidptr(&st))!
	mut cur := opt_lazy.open_pull(mut ctx, src, pull_exec_cfg(bs))!
	defer {
		cur.destroy()
	}

	mut got_ids := []i64{cap: 64}
	mut got_vals := []i64{cap: 64}
	defer {
		unsafe {
			got_ids.free()
			got_vals.free()
		}
	}
	for {
		mut pb := cur.next(mut ctx)!
		if !pb.has_batch {
			break
		}
		assert pb.batch.row_count() > 0 && pb.batch.row_count() <= bs
		iv := pb.batch.column[i64]('id')!
		vv := pb.batch.column[i64]('val')!
		for r in 0 .. pb.batch.row_count() {
			id_v, id_ok := iv.at(r)!
			val_v, val_ok := vv.at(r)!
			assert id_ok && val_ok
			got_ids << id_v
			got_vals << val_v
		}
		pb.batch.destroy()
	}
	assert st.close_count == 1
	assert st.pulled_batches < 10
	assert got_ids.len == ref_b.row_count()
	ref_id := ref_b.column[i64]('id')!
	ref_val := ref_b.column[i64]('val')!
	for r in 0 .. ref_b.row_count() {
		ri, _ := ref_id.at(r)!
		rv, _ := ref_val.at(r)!
		assert got_ids[r] == ri && got_vals[r] == rv
	}
}

fn test_pull_cursor_differential_oracle_vs_eager() ! {
	mut s := pull_make_schema()!
	defer {
		s.destroy()
	}
	mut full := pull_make_batch(&s, 0, 200)!
	defer {
		full.destroy()
	}
	mut pred := gt('val', scalar_i64(40))!
	defer {
		pred.destroy()
	}
	proj := ['val', 'id']
	defer {
		unsafe { (&array(&proj)).free() }
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}

	// Eager reference oracle.
	mut p_eager := scan_batch(&full, pull_plan_cfg())!
	defer { p_eager.destroy() }
	p_eager.filter(&pred)!
	p_eager.project(proj)!
	p_eager.limit(5, 37)!
	mut ref_b := p_eager.collect(mut ctx, pull_exec_cfg(13))!
	defer { ref_b.destroy() }

	bss := [7, 16, 64]
	defer {
		unsafe { bss.free() }
	}
	for bs in bss {
		pull_assert_lazy_vs_eager_case(&s, &pred, proj, &ref_b, bs, mut ctx)!
	}
}

struct PullTsanWorkerArg {
	batch    columnar.Batch
	expected int
}

fn pull_tsan_worker(arg PullTsanWorkerArg) {
	mut b := arg.batch
	defer {
		b.destroy()
	}
	mut plan := scan_batch(&b, pull_plan_cfg()) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		plan.destroy()
	}
	mut pred := gt('val', scalar_i64(20)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		pred.destroy()
	}
	plan.filter(&pred) or {
		errors.destroy_error(err)
		assert false
		return
	}
	plan.limit(0, 10) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut cur := plan.execute_pull(mut ctx, pull_exec_cfg(4)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		cur.destroy()
	}
	mut got := 0
	for {
		mut pb := cur.next(mut ctx) or {
			errors.destroy_error(err)
			assert false
			return
		}
		if !pb.has_batch {
			break
		}
		got += pb.batch.row_count()
		pb.batch.destroy()
	}
	assert got == arg.expected
}

fn test_pull_cursor_concurrent_shared_batches_tsan() ! {
	mut s := alloc_slot[schema.Schema]()!
	unsafe {
		*s = pull_make_schema() or {
			free_slot(s)
			return err
		}
	}
	defer {
		s.destroy()
		free_slot(s)
	}
	mut shared := alloc_slot[columnar.Batch]()!
	unsafe {
		*shared = pull_make_batch(s, 0, 128) or {
			free_slot(shared)
			return err
		}
	}
	defer {
		shared.destroy()
		free_slot(shared)
	}
	mut threads := []thread{cap: 4}
	defer {
		unsafe { threads.free() }
	}
	for _ in 0 .. 4 {
		sl := shared.slice(0, shared.row_count())!
		threads << spawn pull_tsan_worker(PullTsanWorkerArg{
			batch:    sl
			expected: 10
		})
	}
	threads.wait()
}

struct MidCancelSrc {
mut:
	sch    schema.Schema
	cancel &bctx.Cancel = unsafe { nil }
	pulled int
	closed int
}

fn mid_cancel_pull_cb(mut ctx bctx.Context, user_data voidptr) !PullBatch {
	_ = ctx
	mut st := unsafe { &MidCancelSrc(user_data) }
	st.pulled++
	b := pull_make_batch(&st.sch, 0, 4)!
	// Cancel context during pull callback before returning a valid batch.
	if st.cancel != unsafe { nil } {
		st.cancel.cancel()
	}
	return PullBatch{
		batch:     b
		has_batch: true
	}
}

fn mid_cancel_close_cb(user_data voidptr) {
	mut st := unsafe { &MidCancelSrc(user_data) }
	st.closed++
}

fn test_pull_cursor_nested_limits_mid_cancel_and_schema_version() ! {
	mut s := pull_make_schema()!
	defer {
		s.destroy()
	}
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}

	// 1) Nested Limit(0, 5) -> Limit(5, 10): first batch satisfies inner limit and is
	// completely skipped by outer offset; source MUST NOT be pulled a second time (fail_at_batch=1).
	mut st_nest := GenPullSource{
		sch:            clone_schema_exact(&s)!
		total_batches:  5
		rows_per_batch: 10
		fail_at_batch:  1
	}
	defer {
		st_nest.sch.destroy()
	}
	mut p_nest := scan_schema(&s, pull_plan_cfg())!
	defer {
		p_nest.destroy()
	}
	p_nest.limit(0, 5)!
	p_nest.limit(5, 10)!
	src_nest := new_source_ref(gen_pull_cb, gen_close_cb, voidptr(&st_nest))!
	mut cur_nest := p_nest.open_pull(mut bg, src_nest, pull_exec_cfg(10))!
	defer {
		cur_nest.destroy()
	}
	pb_nest := cur_nest.next(mut bg)!
	assert !pb_nest.has_batch
	assert st_nest.pulled_batches == 1
	assert st_nest.close_count == 1

	// 2) Cancellation triggered during pull_fn callback discards batch and returns err_canceled.
	mut cctx, mut cfn := bctx.with_cancel_bounded(mut bg, 4, 4)!
	defer {
		cfn.close()
		cctx.destroy()
	}
	mut st_mid := MidCancelSrc{
		sch:    clone_schema_exact(&s)!
		cancel: &cfn
	}
	defer {
		st_mid.sch.destroy()
	}
	mut p_mid := scan_schema(&s, pull_plan_cfg())!
	defer {
		p_mid.destroy()
	}
	src_mid := new_source_ref(mid_cancel_pull_cb, mid_cancel_close_cb, voidptr(&st_mid))!
	mut cur_mid := p_mid.open_pull(mut cctx, src_mid, pull_exec_cfg(8))!
	defer {
		cur_mid.destroy()
	}
	if mut pb := cur_mid.next(mut cctx) {
		pb.batch.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}
	assert st_mid.pulled == 1
	assert st_mid.closed == 1

	// 3) Non-1.0.0 schema version (2.1.0) through Filter -> Project preserves exact schema fingerprint.
	v2_fields := [
		schema.FieldSpec{ id: 1, name: 'id', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 2, name: 'val', kind: .i64_t, requirement: .optional },
	]
	defer {
		unsafe { v2_fields.free() }
	}
	mut sv2 := schema.new_schema('v2_tbl', schema.SchemaVersion{ major: 2, minor: 1 },
		v2_fields, schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })!
	defer {
		sv2.destroy()
	}
	mut b_v2 := pull_make_batch(&sv2, 0, 8)!
	defer {
		b_v2.destroy()
	}
	mut pv2 := scan_batch(&b_v2, pull_plan_cfg())!
	defer {
		pv2.destroy()
	}
	mut pred_v2 := gt('id', scalar_i64(2))!
	defer {
		pred_v2.destroy()
	}
	pv2.filter(&pred_v2)!
	proj_v2 := ['val', 'id']
	defer {
		unsafe { (&array(&proj_v2)).free() }
	}
	pv2.project(proj_v2)!
	mut cur_v2 := pv2.execute_pull(mut bg, pull_exec_cfg(8))!
	defer {
		cur_v2.destroy()
	}
	mut declared_out := cur_v2.output_schema()!
	defer {
		declared_out.destroy()
	}
	mut pb_v2 := cur_v2.next(mut bg)!
	assert pb_v2.has_batch
	assert declared_out.fingerprint()! == pb_v2.batch.schema_fingerprint()!
	pb_v2.batch.destroy()
}
