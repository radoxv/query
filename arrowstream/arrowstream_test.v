module arrowstream

import base.context as bctx
import base.errors
import codec.schema
import collections.hash
import query
import query.columnar

fn as_make_custom_schema() !schema.Schema {
	fields := [
		schema.FieldSpec{ id: 10, name: 'id', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 42, name: 'temp', kind: .f64_t, requirement: .optional },
		schema.FieldSpec{ id: 99, name: 'tag', kind: .string_t, requirement: .optional },
	]
	defer {
		unsafe { fields.free() }
	}
	return schema.new_schema('stream_tbl', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })
}

fn as_make_batch(s &schema.Schema, start_id int, nrows int) !columnar.Batch {
	raw_bb := unsafe { C.query_arrow_stream_alloc_block(uint(sizeof(columnar.BatchBuilder))) }
	if raw_bb == unsafe { nil } {
		return error('alloc failed')
	}
	mut bb := unsafe { &columnar.BatchBuilder(raw_bb) }
	unsafe {
		*bb = columnar.new_batch_builder(s, columnar.BatchConfig{
			max_rows:         if nrows > 0 { nrows } else { 1 }
			max_string_bytes: 256
			nan_policy:       .allow_nan
		}) or {
			C.query_arrow_stream_free(raw_bb)
			return err
		}
	}
	defer {
		bb.destroy()
		unsafe { C.query_arrow_stream_free(raw_bb) }
	}
	for r in 0 .. nrows {
		id := i64(start_id + r)
		bb.append_i64(0, id)!
		if r % 3 == 0 {
			bb.append_null(1)!
		} else {
			bb.append_f64(1, f64(id) + 0.5)!
		}
		if r % 2 == 0 {
			bb.append_string(2, 'ok')!
		} else {
			bb.append_null(2)!
		}
	}
	return bb.finish()
}

fn as_import_cfg(pol columnar.ArrowImportPolicy, fid columnar.ArrowFieldIdPolicy) columnar.ArrowImportConfig {
	return columnar.ArrowImportConfig{
		policy:          pol
		nan_policy:      .allow_nan
		max_rows:        1024
		max_bytes:       1 << 20
		schema_limits:   schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }
		field_id_policy: fid
	}
}

struct MockStreamSrc {
mut:
	sch          schema.Schema
	total        int
	pulled       int
	closed       int
	fail_at      int = -1
	slice_offset int
}

fn mock_stream_pull(mut ctx bctx.Context, user_data voidptr) !query.PullBatch {
	_ = ctx
	mut st := unsafe { &MockStreamSrc(user_data) }
	if st.fail_at >= 0 && st.pulled == st.fail_at {
		return errors.new_literal(query.err_io_failed, .unavailable, 'mock stream boom')
	}
	if st.pulled >= st.total {
		return query.PullBatch{
			has_batch: false
		}
	}
	mut b := as_make_batch(&st.sch, st.pulled * 4, 4 + st.slice_offset)!
	if st.slice_offset > 0 {
		sl := b.slice(st.slice_offset, 4)!
		b.destroy()
		b = sl
	}
	st.pulled++
	return query.PullBatch{
		batch:     b
		has_batch: true
	}
}

fn mock_stream_close(user_data voidptr) {
	mut st := unsafe { &MockStreamSrc(user_data) }
	st.closed++
}

fn test_arrowstream_export_import_roundtrip_and_field_ids() ! {
	mut s := as_make_custom_schema()!
	defer {
		s.destroy()
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}

	pols := [columnar.ArrowImportPolicy.zero_copy_adopt, .copy]
	defer {
		unsafe { pols.free() }
	}
	for pol in pols {
		mut st := MockStreamSrc{
			sch:          clone_schema_local(&s)!
			total:        3
			slice_offset: 1
		}
		src := query.new_source_ref(mock_stream_pull, mock_stream_close, voidptr(&st))!
		mut exp := export_source(&s, src)!
		assert exp.is_valid() && !exp.is_released()

		mut rdr := import_arrow_stream_export(mut exp, as_import_cfg(pol, .preserve_required))!
		assert exp.is_released()
		assert rdr.is_valid() && !rdr.is_closed()

		mut rsch := rdr.schema()!
		assert rsch.field_at(0)!.id == 10 && rsch.field_at(0)!.name == 'id'
		assert rsch.field_at(1)!.id == 42 && rsch.field_at(1)!.name == 'temp'
		assert rsch.field_at(2)!.id == 99 && rsch.field_at(2)!.name == 'tag'
		rsch.destroy()

		mut total_rows := 0
		for {
			mut pb := rdr.next(mut ctx)!
			if !pb.has_batch {
				break
			}
			assert pb.batch.field_at(0)!.id == 10
			assert pb.batch.field_at(1)!.id == 42
			assert pb.batch.field_at(2)!.id == 99
			total_rows += pb.batch.row_count()
			pb.batch.destroy()
		}
		assert total_rows == 12
		assert st.pulled == 3
		assert st.closed == 1

		// Idempotent double destroy on both reader and export.
		rdr.close()
		rdr.destroy()
		rdr.destroy()
		exp.release()
		exp.destroy()
		assert st.closed == 1
		st.sch.destroy()
	}
}

fn test_arrowstream_independent_array_and_stream_lifetimes() ! {
	mut s := as_make_custom_schema()!
	defer {
		s.destroy()
	}
	mut b0 := as_make_batch(&s, 100, 4)!
	mut b1 := as_make_batch(&s, 200, 4)!
	b_ptrs := [&b0, &b1]
	defer {
		unsafe { b_ptrs.free() }
	}
	mut exp := export_batches(&s, b_ptrs)!
	// Destroy caller's original Batch handles immediately.
	b0.destroy()
	b1.destroy()

	mut rdr := import_arrow_stream_export(mut exp, as_import_cfg(.zero_copy_adopt, .preserve_required))!
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}

	// Pull first batch under .zero_copy_adopt, then DESTROY the stream/reader BEFORE reading batch!
	mut pb0 := rdr.next(mut ctx)!
	assert pb0.has_batch
	rdr.destroy()
	exp.destroy()

	// Yielded batch MUST remain 100% live and readable after stream teardown.
	assert pb0.batch.row_count() == 4
	v0, ok0 := pb0.batch.column[i64]('id')!.at(0)!
	v3, ok3 := pb0.batch.column[i64]('id')!.at(3)!
	assert ok0 && v0 == 100 && ok3 && v3 == 103
	t0, to0 := pb0.batch.string_column('tag')!.at(0)!
	assert to0 && t0.equals_str('ok')
	pb0.batch.destroy()
}

fn test_arrowstream_into_source_ref_lazy_limit_and_close_once() ! {
	mut s := as_make_custom_schema()!
	defer {
		s.destroy()
	}
	mut st := MockStreamSrc{
		sch:   clone_schema_local(&s)!
		total: 100
	}
	defer {
		st.sch.destroy()
	}
	src_in := query.new_source_ref(mock_stream_pull, mock_stream_close, voidptr(&st))!
	mut exp := export_source(&s, src_in)!
	defer {
		exp.destroy()
	}
	mut rdr := import_arrow_stream_export(mut exp, as_import_cfg(.zero_copy_adopt, .preserve_required))!
	defer {
		rdr.destroy()
	}
	stream_src := rdr.into_source_ref()!
	assert rdr.is_closed()

	mut plan := query.scan_schema(&s, query.PlanConfig{
		max_nodes:      16
		max_expr_nodes: 32
		semantics:      query.PlanSemantics{
			nan_policy:      .ieee_754
			overflow_policy: .checked_error
		}
	})!
	defer {
		plan.destroy()
	}
	plan.limit(0, 3)!
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut cur := plan.open_pull(mut ctx, stream_src, query.ExecConfig{
		batch_size:          4
		memory_budget_bytes: 1 << 20
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})!
	defer {
		cur.destroy()
	}
	mut pb := cur.next(mut ctx)!
	assert pb.has_batch && pb.batch.row_count() == 3
	pb.batch.destroy()
	pb_eof := cur.next(mut ctx)!
	assert !pb_eof.has_batch
	assert st.pulled == 1
	assert st.closed == 1
}

fn test_arrowstream_empty_errors_and_abi_fail_closed() ! {
	mut s := as_make_custom_schema()!
	defer {
		s.destroy()
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}

	// 1) Empty 0-batch stream yields valid schema and immediate EOF (release == NULL).
	empty := []&columnar.Batch{}
	mut exp_empty := export_batches(&s, empty)!
	mut rdr_empty := import_arrow_stream_export(mut exp_empty, as_import_cfg(.copy, .preserve_required))!
	defer {
		rdr_empty.destroy()
	}
	pb_empty := rdr_empty.next(mut ctx)!
	assert !pb_empty.has_batch

	// 2) Failing producer populates NUL-terminated get_last_error and returns non-zero errno.
	mut st_fail := MockStreamSrc{
		sch:     clone_schema_local(&s)!
		total:   5
		fail_at: 1
	}
	defer {
		st_fail.sch.destroy()
	}
	src_fail := query.new_source_ref(mock_stream_pull, mock_stream_close, voidptr(&st_fail))!
	mut exp_fail := export_source(&s, src_fail)!
	defer {
		exp_fail.destroy()
	}
	mut raw := exp_fail.raw_stream()!
	mut raw_arr := C.ArrowArray{}
	assert C.query_arrow_stream_call_get_next(raw, &raw_arr) == 0
	assert C.query_arrow_stream_array_is_released(&raw_arr) == 0
	mut ap := &raw_arr
	columnar.release_arrow_array(mut ap)

	rc_err := C.query_arrow_stream_call_get_next(raw, &raw_arr)
	assert rc_err != 0
	assert C.query_arrow_stream_array_is_released(&raw_arr) != 0
	c_err := C.query_arrow_stream_call_get_last_error(raw)
	assert c_err != unsafe { nil }
	assert C.query_arrow_stream_cstr_len(c_err) > 0
	// Retrying get_next after error MUST continue failing (never turn into clean EOF).
	rc_err2 := C.query_arrow_stream_call_get_next(raw, &raw_arr)
	assert rc_err2 != 0
	assert C.query_arrow_stream_call_get_last_error(raw) != unsafe { nil }
	exp_fail.release()
	assert st_fail.closed == 1

	// Reader captures producer get_last_error message in rdr.last_error().
	mut st_fail2 := MockStreamSrc{
		sch:     clone_schema_local(&s)!
		total:   5
		fail_at: 0
	}
	defer {
		st_fail2.sch.destroy()
	}
	src_fail2 := query.new_source_ref(mock_stream_pull, mock_stream_close, voidptr(&st_fail2))!
	mut exp_fail2 := export_source(&s, src_fail2)!
	mut rdr_fail2 := import_arrow_stream_export(mut exp_fail2, as_import_cfg(.copy, .preserve_required))!
	defer {
		rdr_fail2.destroy()
	}
	if mut pb := rdr_fail2.next(mut ctx) {
		pb.batch.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_stream_failed
		errors.destroy_error(err)
	}
	assert rdr_fail2.last_error() == 'mock stream boom'
	assert st_fail2.closed == 1

	// 3) Nil and released stream fail closed.
	mut nil_s := unsafe { &C.ArrowArrayStream(nil) }
	if mut r := import_arrow_stream(mut nil_s, as_import_cfg(.copy, .positional)) {
		r.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_stream_abi
		errors.destroy_error(err)
	}
	mut rel_s := C.ArrowArrayStream{}
	mut rel_ptr := &rel_s
	if mut r := import_arrow_stream(mut rel_ptr, as_import_cfg(.copy, .positional)) {
		r.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_stream_released
		errors.destroy_error(err)
	}
	// Zero-value reader fails closed.
	mut zero_r := ArrowStreamReader{}
	if _ := zero_r.next(mut ctx) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	zero_r.destroy()
}

struct StreamTsanArg {
	batch columnar.Batch
}

fn stream_tsan_worker(arg StreamTsanArg) {
	mut b := arg.batch
	defer {
		b.destroy()
	}
	mut sch := b.clone_schema() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		sch.destroy()
	}
	ptrs := [&b]
	defer {
		unsafe { ptrs.free() }
	}
	mut exp := export_batches(&sch, ptrs) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut rdr := import_arrow_stream_export(mut exp, as_import_cfg(.zero_copy_adopt, .preserve_required)) or {
		exp.destroy()
		errors.destroy_error(err)
		assert false
		return
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut pb := rdr.next(mut ctx) or {
		rdr.destroy()
		errors.destroy_error(err)
		assert false
		return
	}
	// Destroy stream BEFORE destroying adopted batch across threads.
	rdr.destroy()
	assert pb.has_batch && pb.batch.row_count() == 16
	col_id := pb.batch.column[i64]('id') or {
		pb.batch.destroy()
		errors.destroy_error(err)
		assert false
		return
	}
	v0, ok0 := col_id.at(0) or {
		pb.batch.destroy()
		errors.destroy_error(err)
		assert false
		return
	}
	assert ok0 && v0 == 0
	pb.batch.destroy()
}

fn test_arrowstream_concurrent_tsan() ! {
	raw_s := unsafe { C.query_arrow_stream_alloc_block(uint(sizeof(schema.Schema))) }
	if raw_s == unsafe { nil } {
		return error('alloc failed')
	}
	mut s := unsafe { &schema.Schema(raw_s) }
	unsafe {
		*s = as_make_custom_schema() or {
			C.query_arrow_stream_free(raw_s)
			return err
		}
	}
	defer {
		s.destroy()
		unsafe { C.query_arrow_stream_free(raw_s) }
	}
	raw_b := unsafe { C.query_arrow_stream_alloc_block(uint(sizeof(columnar.Batch))) }
	if raw_b == unsafe { nil } {
		return error('alloc failed')
	}
	mut shared := unsafe { &columnar.Batch(raw_b) }
	unsafe {
		*shared = as_make_batch(s, 0, 16) or {
			C.query_arrow_stream_free(raw_b)
			return err
		}
	}
	defer {
		shared.destroy()
		unsafe { C.query_arrow_stream_free(raw_b) }
	}
	mut threads := []thread{cap: 4}
	defer {
		unsafe { threads.free() }
	}
	for _ in 0 .. 4 {
		sl := shared.slice(0, shared.row_count())!
		threads << spawn stream_tsan_worker(StreamTsanArg{
			batch: sl
		})
	}
	threads.wait()
}

struct StickyStreamReleaseState {
mut:
	release_calls int
	next_calls    int
	arr_released  int
	sch           schema.Schema
	valid_batch   columnar.Batch
}

fn sticky_stream_get_schema(s &C.ArrowArrayStream, out &C.ArrowSchema) i32 {
	mut st := unsafe { &StickyStreamReleaseState(s.private_data) }
	mut mout := unsafe { out }
	columnar.export_arrow_schema_into(&st.sch, mut mout) or {
		errors.destroy_error(err)
		return i32(5)
	}
	return i32(0)
}

struct WrappedMalformedArr {
mut:
	st    &StickyStreamReleaseState = unsafe { nil }
	inner C.ArrowArray
}

fn sticky_stream_malformed_arr_release(a &C.ArrowArray) {
	if a != unsafe { nil } && a.private_data != unsafe { nil } {
		mut w := unsafe { &WrappedMalformedArr(a.private_data) }
		if w.st != unsafe { nil } {
			w.st.arr_released++
		}
		mut inner_ptr := &w.inner
		columnar.release_arrow_array(mut inner_ptr)
		unsafe { C.query_arrow_stream_free(voidptr(w)) }
		mut ma := unsafe { a }
		ma.private_data = unsafe { nil }
	}
	// Deliberately omits clearing a.release to test consumer double-release guard.
}

fn sticky_stream_get_next_malformed(s &C.ArrowArrayStream, out &C.ArrowArray) i32 {
	mut st := unsafe { &StickyStreamReleaseState(s.private_data) }
	st.next_calls++
	// Build a 100% valid ArrowArray matching schema, then mutate ONLY null_count = -2
	// so ONLY the parent null_count < -1 ABI check triggers err_arrow_abi.
	raw_w := unsafe { C.query_arrow_stream_alloc_block(uint(sizeof(WrappedMalformedArr))) }
	if raw_w == unsafe { nil } {
		return i32(12)
	}
	mut w := unsafe { &WrappedMalformedArr(raw_w) }
	w.st = st
	mut inner_ptr := &w.inner
	columnar.export_arrow_array_into(&st.valid_batch, mut inner_ptr) or {
		unsafe { C.query_arrow_stream_free(raw_w) }
		errors.destroy_error(err)
		return i32(5)
	}
	mut mout := unsafe { out }
	unsafe {
		*mout = w.inner
	}
	mout.null_count = -2
	mout.private_data = raw_w
	C.query_arrow_set_array_release(mout, sticky_stream_malformed_arr_release)
	return i32(0)
}

fn sticky_stream_get_last_error(s &C.ArrowArrayStream) &char {
	_ = s
	return unsafe { nil }
}

fn sticky_stream_release_no_clear(s &C.ArrowArrayStream) {
	if s != unsafe { nil } && s.private_data != unsafe { nil } {
		mut st := unsafe { &StickyStreamReleaseState(s.private_data) }
		st.release_calls++
	}
	// Deliberately omits s.release = NULL to test double-release prevention.
}

fn test_hardening_arrowstream_double_release_and_malformed_next() ! {
	mut s := as_make_custom_schema()!
	defer {
		s.destroy()
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}

	// 1) Self-move on ArrowArrayStream must not wipe release, and sticky foreign release must run once.
	mut st1 := StickyStreamReleaseState{
		sch: clone_schema_local(&s)!
	}
	defer {
		st1.sch.destroy()
	}
	mut raw1 := C.ArrowArrayStream{}
	C.query_arrow_stream_set_callbacks(&raw1, sticky_stream_get_schema, sticky_stream_get_next_malformed,
		sticky_stream_get_last_error, sticky_stream_release_no_clear, voidptr(&st1))
	C.query_arrow_stream_move(&raw1, &raw1)
	assert C.query_arrow_stream_is_released(&raw1) == 0

	mut raw1_ptr := &raw1
	mut exp1 := adopt_raw_arrow_stream(mut raw1_ptr)!
	assert C.query_arrow_stream_is_released(&raw1) != 0
	exp1.release()
	exp1.release()
	exp1.destroy()
	assert exp1.is_released()
	assert st1.release_calls == 1

	// 2) Foreign stream yielding otherwise-valid ArrowArray with ONLY null_count = -2 fails closed
	// with err_arrow_abi, releases malformed array & stream exactly once, and leaves reader sticky closed.
	mut st2 := StickyStreamReleaseState{
		sch:         clone_schema_local(&s)!
		valid_batch: as_make_batch(&s, 0, 2)!
	}
	defer {
		st2.valid_batch.destroy()
		st2.sch.destroy()
	}
	mut raw2 := C.ArrowArrayStream{}
	C.query_arrow_stream_set_callbacks(&raw2, sticky_stream_get_schema, sticky_stream_get_next_malformed,
		sticky_stream_get_last_error, sticky_stream_release_no_clear, voidptr(&st2))
	mut raw2_ptr := &raw2
	mut rdr := import_arrow_stream(mut raw2_ptr, as_import_cfg(.copy, .preserve_required))!
	defer {
		rdr.destroy()
	}
	if mut pb := rdr.next(mut ctx) {
		pb.batch.destroy()
		assert false
	} else {
		assert errors.code_of(err) == columnar.err_arrow_abi
		errors.destroy_error(err)
	}
	assert st2.next_calls == 1
	assert st2.arr_released == 1
	assert st2.release_calls == 1
	// Subsequent next() must fail with sticky err_closed without re-invoking get_next or release.
	if mut pb2 := rdr.next(mut ctx) {
		pb2.batch.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}
	rdr.close()
	rdr.destroy()
	assert st2.next_calls == 1
	assert st2.release_calls == 1
}
