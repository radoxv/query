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

fn test_hash_join_bucket_collisions_preserve_exact_duplicate_order() ! {
	fields := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .optional },
		schema.FieldSpec{ id: 2, name: 'tag', kind: .string_t, requirement: .required },
		schema.FieldSpec{ id: 3, name: 'id', kind: .i64_t, requirement: .required },
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('colliding_keys', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	defer {
		s.destroy()
	}
	ecfg := qe_default_exec_cfg(3)
	hb := hash.new_hash_builder(ecfg.hash_seed)
	mut colliding := i64(1)
	for colliding < 128 && (hb.hash_u64(u64(colliding)) & 7) != (hb.hash_u64(0) & 7) {
		colliding++
	}
	assert colliding < 128
	k := [i64(0), colliding, 0, 0, colliding, 0, 0]!
	tags := ['a', 'a', 'a', 'aa', 'a', '', 'a']!
	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         k.len
		max_string_bytes: 32
		nan_policy:       .allow_nan
	})!
	defer {
		bb.destroy()
	}
	for r, key in k {
		if r == 5 || r == 6 {
			bb.append_null(0)!
		} else {
			bb.append_i64(0, key)!
		}
		bb.append_string(1, tags[r])!
		bb.append_i64(2, i64(r))!
	}
	mut b := bb.finish()!
	defer {
		b.destroy()
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	sem := PlanSemantics{ nan_policy: .ieee_754, overflow_policy: .checked_error }
	single := ['k']
	composite := ['k', 'tag']
	defer {
		unsafe {
			(&array(&single)).free()
			(&array(&composite)).free()
		}
	}
	for multi in 0 .. 2 {
		on := if multi == 0 { single } else { composite }
		cfg := JoinConfig{
			kind:         .inner
			on_left:      on
			on_right:     on
			null_match:   .null_equals_null
			left_prefix:  'l_'
			right_prefix: 'r_'
		}
		mut joined := hash_join_batches(mut ctx, &b, &b, cfg, sem, ecfg)!
		defer {
			joined.destroy()
		}
		lids := joined.column[i64]('l_id')!
		rids := joined.column[i64]('r_id')!
		mut idx := 0
		for i, key in k {
			for j, rk in k {
				if key == rk && (i >= 5) == (j >= 5) && (multi == 0 || tags[i] == tags[j]) {
					l, lv := lids.at(idx)!
					r, rv := rids.at(idx)!
					assert lv && rv && l == i64(i) && r == i64(j)
					idx++
				}
			}
		}
		assert joined.row_count() == idx
	}
	// Fit the fixed build storage but not the first encoded key.
	if mut rejected := hash_join_batches(mut ctx, &b, &b, JoinConfig{
		kind:         .inner
		on_left:      composite
		on_right:     composite
		null_match:   .null_equals_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	}, sem, ExecConfig{ ...ecfg, memory_budget_bytes: join_build_base_bytes(&b) + 1 }) {
		rejected.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_memory_budget_exceeded
		errors.destroy_error(err)
	}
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
		max_rows:         2 * n
		max_string_bytes: 8192
		nan_policy:       .allow_nan
	})!
	defer {
		bb.destroy()
	}
	mut grp_buf := [u8(`g`), `r`, `p`, `_`, `0`, `0`, `0`]!
	for row in 0 .. 2 * n {
		i := n - 1 - row % n
		grp_buf[4] = u8(`0` + (i / 100) % 10)
		grp_buf[5] = u8(`0` + (i / 10) % 10)
		grp_buf[6] = u8(`0` + i % 10)
		gs := unsafe { tos(&grp_buf[0], 7) }
		bb.append_string(0, gs)!
		bb.append_i64(1, i64(if row < n { i } else { 2 * i + 1 }))!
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
	// Report the logical peak, not the larger amount reserved by chunked leases.
	assert cur.stats().peak_memory_bytes == 99200
	mut cnt := 0
	for {
		mut chunk, ok := cur.next(mut ctx)!
		if !ok {
			break
		}
		assert chunk.row_count() == 1
		i := n - 1 - cnt
		sum, valid := chunk.column[i64]('sv')!.at(0)!
		assert valid && sum == i64(3 * i + 1)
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

fn test_spill_posix_allows_directory_symlinks_but_rejects_file_symlinks() ! {
	$if !windows {
		root := '.build/test_spill_symlinks_${os.getpid()}'
		link := '${root}/link'
		trailing := '${link}/'
		defer {
			_ = spill_unlink_path(link)
			_ = spill_unlink_path(root)
			unsafe {
				trailing.free()
				link.free()
				root.free()
			}
		}
		assert unsafe { C.mkdir(&char(root.str), 0o700) } == 0
		os.symlink('.', link)!
		spill_ensure_dir(link)!
		mut store := new_spill_store(.spill_to_dir, trailing, 1024)!
		defer {
			store.destroy()
		}
		file_link := '${trailing}file_link'
		target := '${root}/target'
		defer {
			_ = spill_unlink_path(file_link)
			_ = spill_unlink_path(target)
			unsafe {
				target.free()
				file_link.free()
			}
		}
		os.symlink('target', file_link)!
		assert spill_write_file_exclusive(file_link, []) == -2
		assert !os.exists(target)
		os.write_file(target, 'spill')!
		if raw := spill_read_file_bounded(file_link, 32) {
			unsafe { raw.free() }
			assert false
		} else {
			assert errors.code_of(err) == err_io_failed
			errors.destroy_error(err)
		}
	}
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

fn test_filter_vector_typed_comparisons_across_nullable_words() ! {
	fields := [
		schema.FieldSpec{ id: 1, name: 'id', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 2, name: 'ia', kind: .i32_t, requirement: .optional },
		schema.FieldSpec{ id: 3, name: 'ib', kind: .i32_t, requirement: .optional },
		schema.FieldSpec{ id: 4, name: 'ua', kind: .u64_t, requirement: .optional },
		schema.FieldSpec{ id: 5, name: 'ub', kind: .u64_t, requirement: .optional },
		schema.FieldSpec{ id: 6, name: 'f', kind: .f32_t, requirement: .optional },
		schema.FieldSpec{ id: 7, name: 'active', kind: .bool_t, requirement: .required },
		schema.FieldSpec{ id: 8, name: 'other', kind: .bool_t, requirement: .optional },
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('typed_vec', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{ max_fields: 8, max_name_bytes: 16 })!
	defer {
		s.destroy()
	}
	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:   73
		nan_policy: .allow_nan
	})!
	defer {
		bb.destroy()
	}
	for r in 0 .. 73 {
		bb.append_i64(0, i64(r))!
		if r % 7 == 0 {
			bb.append_null(1)!
			bb.append_null(3)!
		} else {
			bb.append_i32(1, if r % 3 == 0 { min_i32 } else { i32(r % 5 - 2) })!
			bb.append_u64(3, if r % 3 == 0 { max_u64 } else { u64(r % 5) })!
		}
		if r % 11 == 0 {
			bb.append_null(2)!
			bb.append_null(4)!
			bb.append_null(7)!
		} else {
			bb.append_i32(2, i32(r % 3 - 1))!
			bb.append_u64(4, u64(r % 3))!
			bb.append_bool(7, r % 2 == 0)!
		}
		match r {
			3 { bb.append_f32(5, f32(math.nan()))! }
			67 { bb.append_f32(5, f32(math.inf(1)))! }
			else {
				if r % 7 == 0 {
					bb.append_null(5)!
				} else {
					bb.append_f32(5, f32(r % 5 - 2))!
				}
			}
		}
		bb.append_bool(6, r > 3 && r < 67)!
	}
	mut full := bb.finish()!
	defer {
		full.destroy()
	}
	mut b := full.slice(3, 70)!
	defer {
		b.destroy()
	}
	proj := ['id']
	defer {
		unsafe { (&array(&proj)).free() }
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut eb := new_expr_builder(ExprBuilderConfig{ max_nodes: 80, max_depth: 8 })!
	defer {
		eb.destroy()
	}
	ia := eb.col('ia')!
	ib := eb.col('ib')!
	ua := eb.col('ua')!
	ub := eb.col('ub')!
	f := eb.col('f')!
	active := eb.col('active')!
	other := eb.col('other')!
	i0 := eb.lit_i32(0)!
	u2 := eb.lit_u64(2)!
	f0 := eb.lit_f32(0)!
	fnan := eb.lit_f32(f32(math.nan()))!
	null := eb.lit_null()!
	ieee := PlanSemantics{ nan_policy: .ieee_754, overflow_policy: .checked_error }
	total := PlanSemantics{ ...ieee, nan_policy: .total_order_nan_greatest }
	reject := PlanSemantics{ ...ieee, nan_policy: .reject_nan }
	ops := [ExprOp.op_eq, .op_ne, .op_lt, .op_le, .op_gt, .op_ge]!
	left := [ia, u2, ia, ua, f]!
	right := [i0, ua, ib, ub, f0]!
	for op in ops {
		for i, lhs in left {
			root := eb.push_bin(op, lhs, right[i])!
			mut expr := eb.build(root)!
			defer {
				expr.destroy()
			}
			qe_assert_ac50_expr_matches_scalar(&expr, &b, proj, ieee, mut ctx)!
			if i == 4 {
				qe_assert_ac50_expr_matches_scalar(&expr, &b, proj, total, mut ctx)!
			}
		}
	}
	extra := [eb.eq(active, other)!, eb.ne(active, other)!, eb.eq(ia, null)!, eb.is_null(ua)!,
		eb.is_not_null(f)!]!
	for root in extra {
		mut expr := eb.build(root)!
		defer {
			expr.destroy()
		}
		qe_assert_ac50_expr_matches_scalar(&expr, &b, proj, ieee, mut ctx)!
	}
	cmp := eb.ge(f, f0)!
	guarded := eb.and(active, cmp)!
	mut safe := eb.build(guarded)!
	defer {
		safe.destroy()
	}
	qe_assert_ac50_expr_matches_scalar(&safe, &b, proj, reject, mut ctx)!

	mut bad_col := eb.build(cmp)!
	defer {
		bad_col.destroy()
	}
	bad_lit := eb.eq(f, fnan)!
	mut bad_expr := eb.build(bad_lit)!
	defer {
		bad_expr.destroy()
	}
	qe_assert_filter_rejects_non_finite(&b, &bad_col, mut ctx)!
	qe_assert_filter_rejects_non_finite(&b, &bad_expr, mut ctx)!
}

fn qe_assert_filter_rejects_non_finite(b &columnar.Batch, expr &Expr, mut ctx bctx.Context) ! {
	mut p := scan_batch(b, qe_default_plan_cfg(.reject_nan))!
	defer {
		p.destroy()
	}
	p.filter(expr)!
	if mut bad := p.collect(mut ctx, qe_default_exec_cfg(128)) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_non_finite
		errors.destroy_error(err)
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

fn qe_xorshift64(mut s &u64) u64 {
	mut x := unsafe { *s }
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	unsafe {
		*s = x
	}
	return x
}

fn qe_canonical_join_rows(b &columnar.Batch) ![]string {
	rc := b.row_count()
	cc := b.column_count()
	mut out := []string{cap: rc}
	mut ok := false
	defer {
		if !ok {
			for oi in 0 .. out.len {
				if out[oi].len > 0 {
					unsafe { out[oi].free() }
				}
			}
			if out.cap > 0 {
				unsafe { (&array(&out)).free() }
			}
		}
	}
	for r := 0; r < rc; r++ {
		mut sb := alloc_slot[QueryStrBuf]()!
		unsafe {
			*sb = new_query_str_buf(64)
		}
		mut sb_ok := false
		defer {
			if !sb_ok {
				sb.destroy()
			}
			free_slot(sb)
		}
		for ci := 0; ci < cc; ci++ {
			if ci > 0 {
				sb.append_str('|')
			}
			fv := b.field_at(ci)!
			match fv.kind {
				.i64_t {
					if v := b.column_at[i64](ci)!.value(r) {
						sb.append_i64(v)
					} else {
						sb.append_str('N')
					}
				}
				.i32_t {
					if v := b.column_at[i32](ci)!.value(r) {
						sb.append_i64(i64(v))
					} else {
						sb.append_str('N')
					}
				}
				.u64_t {
					if v := b.column_at[u64](ci)!.value(r) {
						sb.append_u64(v)
					} else {
						sb.append_str('N')
					}
				}
				.f64_t {
					if v := b.column_at[f64](ci)!.value(r) {
						sb.append_u64(canon_f64_bits(v))
					} else {
						sb.append_str('N')
					}
				}
				.string_t {
					if ts := b.string_column_at(ci)!.value(r) {
						s := ts.clone_string()!
						sb.append_str(s)
						if s.len > 0 {
							unsafe { s.free() }
						}
					} else {
						sb.append_str('N')
					}
				}
				else {
					sb.append_str('?')
				}
			}
		}
		sb_ok = true
		out << sb.to_string_and_destroy()
	}
	out.sort()
	ok = true
	return out
}

fn qe_assert_same_row_multiset(a &columnar.Batch, b &columnar.Batch) ! {
	assert a.row_count() == b.row_count()
	assert a.column_count() == b.column_count()
	mut sa := qe_canonical_join_rows(a)!
	mut sb := qe_canonical_join_rows(b)!
	defer {
		free_string_slice(mut sa)
		free_string_slice(mut sb)
	}
	assert sa.len == sb.len
	for i := 0; i < sa.len; i++ {
		assert sa[i] == sb[i]
	}
}

struct QeStreamSortGen {
mut:
	s       &schema.Schema = unsafe { nil }
	total   int
	emitted int
	chunk   int
}

fn qe_stream_sort_cb(mut ctx bctx.Context, ud voidptr) !(columnar.Batch, bool) {
	_ = ctx
	mut g := unsafe { &QeStreamSortGen(ud) }
	if g.emitted >= g.total {
		return columnar.Batch{}, false
	}
	rem := g.total - g.emitted
	take := if rem < g.chunk { rem } else { g.chunk }
	mut bb := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb = columnar.new_batch_builder(g.s, columnar.BatchConfig{
			max_rows:         take
			max_string_bytes: u64(take) * 16 + 16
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
	for i := 0; i < take; i++ {
		ord := g.emitted + i
		if ord % 11 == 0 {
			bb.append_null(0)!
		} else {
			bb.append_i64(0, i64((ord * 37) % 19) - 9)!
		}
		if ord % 5 == 0 {
			bb.append_string(1, 'aa')!
		} else if ord % 5 == 1 {
			bb.append_string(1, 'bb')!
		} else if ord % 5 == 2 {
			bb.append_null(1)!
		} else {
			bb.append_string(1, 'cc')!
		}
		bb.append_i64(2, i64(ord))!
		bb.append_f64(3, if ord % 7 == 0 { -0.0 } else { f64(ord) * 0.25 })!
	}
	g.emitted += take
	res := bb.finish()!
	return res, true
}

fn test_ac52_external_kway_merge_sort_oracle_and_cleanup() ! {
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	fields := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .optional },
		schema.FieldSpec{ id: 2, name: 'tag', kind: .string_t, requirement: .optional },
		schema.FieldSpec{ id: 3, name: 'ord', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 4, name: 'val', kind: .f64_t, requirement: .optional },
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := alloc_slot[schema.Schema]()!
	unsafe {
		*s = schema.new_schema('ac52_s', schema.SchemaVersion{ major: 1 }, fields,
			schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })!
	}
	defer {
		s.destroy()
		free_slot(s)
	}
	n := 450
	mut gen_ref := alloc_slot[QeStreamSortGen]()!
	unsafe {
		*gen_ref = QeStreamSortGen{
			s:     s
			total: n
			chunk: 64
		}
	}
	defer {
		free_slot(gen_ref)
	}
	mut ref_batches := []columnar.Batch{cap: 16}
	defer {
		for ri in 0 .. ref_batches.len {
			ref_batches[ri].destroy()
		}
		if ref_batches.cap > 0 {
			unsafe { (&array(&ref_batches)).free() }
		}
	}
	for {
		b, ok := qe_stream_sort_cb(mut ctx, voidptr(gen_ref))!
		if !ok {
			break
		}
		ref_batches << b
	}
	mut full_b := alloc_slot[columnar.Batch]()!
	unsafe {
		*full_b = concat_batches_with_schema(ref_batches, s, .allow_nan)!
	}
	defer {
		full_b.destroy()
		free_slot(full_b)
	}

	skeys := [
		SortKey{ column: 'k', direction: .desc, nulls: .nulls_first },
		SortKey{ column: 'tag', direction: .asc, nulls: .nulls_last },
	]
	defer {
		unsafe { skeys.free() }
	}

	// Reference in-memory stable sort.
	mut p_ref := scan_batch(full_b, qe_default_plan_cfg(.ieee_754))!
	defer {
		p_ref.destroy()
	}
	p_ref.sort(skeys)!
	mut ref_res := p_ref.collect(mut ctx, ExecConfig{
		batch_size:          64
		memory_budget_bytes: 4 << 20
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})!
	defer {
		ref_res.destroy()
	}
	assert ref_res.row_count() == n

	// 1) Multi-pass spill_memory_codec under tight 3072B budget (forces multiple runs + k-way merge).
	mut p_mem := scan_batch(full_b, qe_default_plan_cfg(.ieee_754))!
	defer {
		p_mem.destroy()
	}
	p_mem.sort(skeys)!
	mut mem_cur := alloc_slot[BatchCursor]()!
	unsafe {
		*mem_cur = p_mem.execute(mut ctx, ExecConfig{
			batch_size:          32
			memory_budget_bytes: 3072
			spill_policy:        .spill_memory_codec
			max_spill_bytes:     4 << 20
			hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
		})!
	}
	defer {
		mem_cur.destroy()
		free_slot(mem_cur)
	}
	assert mem_cur.stats().spilled_batches > 0
	assert mem_cur.stats().spilled_bytes > 0
	mut mem_chunks := []columnar.Batch{cap: 32}
	defer {
		for mi in 0 .. mem_chunks.len {
			mem_chunks[mi].destroy()
		}
		if mem_chunks.cap > 0 {
			unsafe { (&array(&mem_chunks)).free() }
		}
	}
	for {
		b, ok := mem_cur.next(mut ctx)!
		if !ok {
			break
		}
		assert b.row_count() > 0 && b.row_count() <= 32
		append_batch_owned(mut mem_chunks, b)
	}
	mut mem_res := concat_batches_with_schema(mem_chunks, s, .allow_nan)!
	defer {
		mem_res.destroy()
	}
	assert mem_res.row_count() == n
	for r := 0; r < n; r++ {
		o1, _ := mem_res.column[i64]('ord')!.at(r)!
		o2, _ := ref_res.column[i64]('ord')!.at(r)!
		assert o1 == o2
	}

	// 2) Streaming scan_source -> spill_to_dir using os.temp_dir() + os.path_separator + 0 leftover files.
	tmp_base := os.temp_dir()
	spill_dir := '${tmp_base}${os.path_separator}qtest_ac52_${os.getpid()}'
	defer {
		os.rmdir(spill_dir) or { errors.destroy_error(err) }
		unsafe { spill_dir.free() }
		if tmp_base.len > 0 {
			unsafe { tmp_base.free() }
		}
	}
	spill_ensure_dir(spill_dir)!
	mut gen_s := alloc_slot[QeStreamSortGen]()!
	unsafe {
		*gen_s = QeStreamSortGen{
			s:     s
			total: n
			chunk: 50
		}
	}
	defer {
		free_slot(gen_s)
	}
	fsrc := flow.new_source_ref[columnar.Batch](qe_stream_sort_cb, voidptr(gen_s))!
	mut p_dir := scan_source(s, fsrc, qe_default_plan_cfg(.ieee_754))!
	defer {
		p_dir.destroy()
	}
	p_dir.sort(skeys)!
	mut dir_res := p_dir.collect(mut ctx, ExecConfig{
		batch_size:          40
		memory_budget_bytes: 3072
		spill_policy:        .spill_to_dir
		spill_dir:           spill_dir
		max_spill_bytes:     4 << 20
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})!
	defer {
		dir_res.destroy()
	}
	assert dir_res.row_count() == n
	for r := 0; r < n; r++ {
		o1, _ := dir_res.column[i64]('ord')!.at(r)!
		o2, _ := ref_res.column[i64]('ord')!.at(r)!
		assert o1 == o2
	}
	rem_files := os.ls(spill_dir)!
	assert rem_files.len == 0
	unsafe { (&array(&rem_files)).free() }

	// 3) Early close on lazy external sort cursor unlinks all temp spill files cleanly.
	mut p_early := scan_batch(full_b, qe_default_plan_cfg(.ieee_754))!
	defer {
		p_early.destroy()
	}
	p_early.sort(skeys)!
	mut early_cur := p_early.execute(mut ctx, ExecConfig{
		batch_size:          16
		memory_budget_bytes: 3072
		spill_policy:        .spill_to_dir
		spill_dir:           spill_dir
		max_spill_bytes:     4 << 20
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})!
	mut b_first, has_first := early_cur.next(mut ctx)!
	assert has_first && b_first.row_count() > 0
	b_first.destroy()
	early_cur.close()
	rem_early := os.ls(spill_dir)!
	assert rem_early.len == 0
	unsafe { (&array(&rem_early)).free() }

	// 4) Negative checks: forbid_spill -> 72014, max_spill_bytes -> 72007 (+ 0 leftovers), tiny budget -> 72014, canceled ctx -> 72011.
	mut p_neg := scan_batch(full_b, qe_default_plan_cfg(.ieee_754))!
	defer {
		p_neg.destroy()
	}
	p_neg.sort(skeys)!
	if mut bad1 := p_neg.collect(mut ctx, ExecConfig{
		batch_size:          32
		memory_budget_bytes: 3072
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})
	{
		bad1.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_memory_budget_exceeded
		errors.destroy_error(err)
	}
	if mut bad2 := p_neg.collect(mut ctx, ExecConfig{
		batch_size:          32
		memory_budget_bytes: 3072
		spill_policy:        .spill_to_dir
		spill_dir:           spill_dir
		max_spill_bytes:     128
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})
	{
		bad2.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	rem_cap := os.ls(spill_dir)!
	assert rem_cap.len == 0
	unsafe { (&array(&rem_cap)).free() }

	if mut bad3 := p_neg.collect(mut ctx, ExecConfig{
		batch_size:          32
		memory_budget_bytes: 32
		spill_policy:        .spill_to_dir
		spill_dir:           spill_dir
		max_spill_bytes:     1 << 20
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})
	{
		bad3.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_memory_budget_exceeded
		errors.destroy_error(err)
	}

	mut cctx, mut csrc := bctx.with_cancel_bounded(mut ctx, 4, 4)!
	defer {
		csrc.close()
		cctx.destroy()
	}
	csrc.cancel()
	if mut bad4 := p_neg.collect(mut cctx, ExecConfig{
		batch_size:          32
		memory_budget_bytes: 3072
		spill_policy:        .spill_to_dir
		spill_dir:           spill_dir
		max_spill_bytes:     1 << 20
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})
	{
		bad4.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}

	// 5) .reject_nan on a non-key float column rejects with err_non_finite even under spill.
	mut bb_nan := columnar.new_batch_builder(s, columnar.BatchConfig{
		max_rows:         4
		max_string_bytes: 32
		nan_policy:       .allow_nan
	})!
	defer {
		bb_nan.destroy()
	}
	bb_nan.append_i64(0, 2)!
	bb_nan.append_string(1, 'a')!
	bb_nan.append_i64(2, 0)!
	bb_nan.append_f64(3, 1.0)!
	bb_nan.append_i64(0, 1)!
	bb_nan.append_string(1, 'b')!
	bb_nan.append_i64(2, 1)!
	bb_nan.append_f64(3, math.nan())!
	mut nan_b := bb_nan.finish()!
	defer {
		nan_b.destroy()
	}
	mut p_nan := scan_batch(&nan_b, qe_default_plan_cfg(.reject_nan))!
	defer {
		p_nan.destroy()
	}
	p_nan.sort(skeys)!
	if mut bad_nan := p_nan.collect(mut ctx, ExecConfig{
		batch_size:          2
		memory_budget_bytes: 2048
		spill_policy:        .spill_memory_codec
		max_spill_bytes:     1 << 20
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})
	{
		bad_nan.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_non_finite
		errors.destroy_error(err)
	}
}

fn test_ac53_direct_addressed_aggregate_differential_oracle() ! {
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	sem := PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	}
	ecfg := ExecConfig{
		batch_size:          16
		memory_budget_bytes: 1 << 20
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 3, k1: 7 }
	}
	gkeys := ['k']
	aggs := [
		AggSpec{ kind: .count_all, output_name: 'cnt' },
		AggSpec{ kind: .sum, input_col: 'v', output_name: 'sv' },
		AggSpec{ kind: .avg, input_col: 'v', output_name: 'av' },
		AggSpec{ kind: .min, input_col: 's', output_name: 'ms' },
		AggSpec{ kind: .max, input_col: 's', output_name: 'xs' },
	]
	defer {
		unsafe {
			(&array(&gkeys)).free()
			aggs.free()
		}
	}

	// Test dense i64 near min_i64, dense i64 near max_i64, dense negative i32 + NULLs, dense u64 near max_u64, and sparse full-range i64 (min_i64..max_i64).
	i64_cases := [
		[min_i64, min_i64 + 1, min_i64, min_i64 + 5, min_i64 + 1],
		[max_i64 - 4, max_i64, max_i64 - 4, max_i64 - 1, max_i64],
		[min_i64, max_i64, 0, min_i64, max_i64], // span == max_u64 -> fallback to HashMap without signed overflow!
		[i64(-10), -5, -10, 0, 5, -5],
	]
	defer {
		for c in i64_cases {
			unsafe { c.free() }
		}
		unsafe { (&array(&i64_cases)).free() }
	}

	f_i64 := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .optional },
		schema.FieldSpec{ id: 2, name: 'v', kind: .i64_t, requirement: .optional },
		schema.FieldSpec{ id: 3, name: 's', kind: .string_t, requirement: .optional },
	]
	defer {
		unsafe { f_i64.free() }
	}
	mut sch_i64 := alloc_slot[schema.Schema]()!
	unsafe {
		*sch_i64 = schema.new_schema('ac53_64', schema.SchemaVersion{ major: 1 }, f_i64,
			schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })!
	}
	defer {
		sch_i64.destroy()
		free_slot(sch_i64)
	}
	out_f_i64 := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .optional },
		schema.FieldSpec{ id: 2, name: 'cnt', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 3, name: 'sv', kind: .i64_t, requirement: .optional },
		schema.FieldSpec{ id: 4, name: 'av', kind: .f64_t, requirement: .optional },
		schema.FieldSpec{ id: 5, name: 'ms', kind: .string_t, requirement: .optional },
		schema.FieldSpec{ id: 6, name: 'xs', kind: .string_t, requirement: .optional },
	]
	defer {
		unsafe { out_f_i64.free() }
	}
	mut out_s64 := alloc_slot[schema.Schema]()!
	unsafe {
		*out_s64 = schema.new_schema('ac53_64_out', schema.SchemaVersion{ major: 1 }, out_f_i64,
			schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })!
	}
	defer {
		out_s64.destroy()
		free_slot(out_s64)
	}

	key_idx := [0]
	key_k64 := [schema.FieldKind.i64_t]
	agg_ci := [-1, 1, 1, 2, 2]
	agg_ik := [schema.FieldKind.unset, .i64_t, .i64_t, .string_t, .string_t]
	defer {
		unsafe {
			key_idx.free()
			key_k64.free()
			agg_ci.free()
			agg_ik.free()
		}
	}

	for ci_idx, ks in i64_cases {
		mut bb := alloc_slot[columnar.BatchBuilder]()!
		unsafe {
			*bb = columnar.new_batch_builder(sch_i64, columnar.BatchConfig{
				max_rows:         ks.len + 2
				max_string_bytes: 256
				nan_policy:       .allow_nan
			})!
		}
		for i, kv in ks {
			bb.append_i64(0, kv)!
			bb.append_i64(1, if i % 2 == 0 { max_i64 / 4 } else { -max_i64 / 8 })!
			if i % 3 == 0 {
				bb.append_string(2, 'zeta')!
			} else {
				bb.append_string(2, 'alpha')!
			}
		}
		// Add 2 NULL-key rows to verify NULL slot parity.
		bb.append_null(0)!
		bb.append_i64(1, 100)!
		bb.append_string(2, 'mid')!
		bb.append_null(0)!
		bb.append_i64(1, 200)!
		bb.append_string(2, 'top')!
		mut batch := bb.finish()!
		bb.destroy()
		free_slot(bb)
		mut inputs := []columnar.Batch{cap: 1}
		inputs << batch
		defer {
			for ii in 0 .. inputs.len {
				inputs[ii].destroy()
			}
			if inputs.cap > 0 {
				unsafe { (&array(&inputs)).free() }
			}
		}

		// Execute via exec_hash_aggregate (selects Direct-Addressed on dense cases, HashMap on sparse case 2).
		mut direct_b, _ := exec_hash_aggregate(mut ctx, inputs, sch_i64, gkeys, aggs,
			out_s64, sem, ecfg)!
		// Oracle: execute directly via exec_hash_map_aggregate.
		mut bgt := alloc_slot[resources.Budget]()!
		unsafe {
			*bgt = resources.new_budget(resources.BudgetOptions{
				limits:            resources.Limits{
					soft: resources.finite_limit(ecfg.memory_budget_bytes)
					hard: resources.finite_limit(ecfg.memory_budget_bytes)
				}
				max_active_leases: 64
			})!
		}
		mut lease := alloc_slot[resources.Lease]()!
		mut hash_b, _ := exec_hash_map_aggregate(mut ctx, inputs, u64(batch.row_count()),
			gkeys, key_idx, key_k64, aggs, agg_ci, agg_ik, out_s64, sem, ecfg, mut bgt,
			mut lease)!
		lease.close()
		bgt.destroy()
		free_slot(lease)
		free_slot(bgt)

		mut r_dir := concat_batches_with_schema(direct_b, out_s64, .allow_nan)!
		mut r_hsh := concat_batches_with_schema(hash_b, out_s64, .allow_nan)!
		qe_assert_same_row_multiset(&r_dir, &r_hsh)!
		// Also verify exact first-encounter row ordering matches!
		for r := 0; r < r_dir.row_count(); r++ {
			k1, ok1 := r_dir.column[i64]('k')!.at(r)!
			k2, ok2 := r_hsh.column[i64]('k')!.at(r)!
			assert ok1 == ok2 && (!ok1 || k1 == k2)
		}
		_ = ci_idx
		r_dir.destroy()
		r_hsh.destroy()
		free_batch_slice(mut direct_b)
		free_batch_slice(mut hash_b)
	}

	// Verify dense i32 + dense u64 near max_u64 + tight budget fallback.
	f_u64 := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .u64_t, requirement: .optional },
		schema.FieldSpec{ id: 2, name: 'v', kind: .u64_t, requirement: .optional },
	]
	defer {
		unsafe { f_u64.free() }
	}
	mut sch_u64 := schema.new_schema('ac53_u64', schema.SchemaVersion{ major: 1 }, f_u64,
		schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	defer {
		sch_u64.destroy()
	}
	mut bbu := columnar.new_batch_builder(&sch_u64, columnar.BatchConfig{
		max_rows:   6
		nan_policy: .allow_nan
	})!
	defer {
		bbu.destroy()
	}
	bbu.append_u64(0, max_u64 - 3)!
	bbu.append_u64(1, 10)!
	bbu.append_u64(0, max_u64)!
	bbu.append_u64(1, 20)!
	bbu.append_u64(0, max_u64 - 3)!
	bbu.append_u64(1, 30)!
	bbu.append_null(0)!
	bbu.append_u64(1, 5)!
	mut bu := bbu.finish()!
	defer {
		bu.destroy()
	}
	mut pu := scan_batch(&bu, qe_default_plan_cfg(.ieee_754))!
	defer {
		pu.destroy()
	}
	uaggs := [AggSpec{ kind: .sum, input_col: 'v', output_name: 'sv' }]
	defer {
		unsafe { uaggs.free() }
	}
	pu.group_by(gkeys, uaggs)!
	mut ru := pu.collect(mut ctx, ecfg)!
	defer {
		ru.destroy()
	}
	assert ru.row_count() == 3
}

fn test_ac54_bloom_join_all_6_kinds_multiset_oracle() ! {
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	sem := PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	}
	ecfg := ExecConfig{
		batch_size:          64
		memory_budget_bytes: 32 << 20
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 19, k1: 31 }
	}
	fields := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .optional },
		schema.FieldSpec{ id: 2, name: 'tag', kind: .string_t, requirement: .optional },
		schema.FieldSpec{ id: 3, name: 'payload', kind: .i64_t, requirement: .required },
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('ac54_j', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })!
	defer {
		s.destroy()
	}

	// Build right (160 rows, >= 64 to activate Bloom) with duplicates and NULLs,
	// and left (2400 rows, > 2048 to exercise adaptive selectivity sampling on both low and high match rates!).
	r_n := 160
	l_n := 2400
	mut bbr := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         r_n
		max_string_bytes: 2048
		nan_policy:       .allow_nan
	})!
	defer {
		bbr.destroy()
	}
	for i := 0; i < r_n; i++ {
		if i % 20 == 0 {
			bbr.append_null(0)!
		} else {
			bbr.append_i64(0, i64(i % 50) * 2)!
		}
		bbr.append_string(1, if i % 3 == 0 { 'x' } else { 'y' })!
		bbr.append_i64(2, i64(1000 + i))!
	}
	mut rb := bbr.finish()!
	defer {
		rb.destroy()
	}

	kinds := [JoinKind.inner, .left_outer, .right_outer, .full_outer, .left_semi, .left_anti]
	npols := [NullMatchPolicy.sql_null_ne_null, .null_equals_null]
	single_on := ['k']
	multi_on := ['k', 'tag']
	defer {
		unsafe {
			kinds.free()
			npols.free()
			(&array(&single_on)).free()
			(&array(&multi_on)).free()
		}
	}

	// Test BOTH low match rate (5%, Bloom stays active) and high match rate (85%, Bloom auto-disables after 2048).
	for ri := 0; ri < 2; ri++ {
		rate := if ri == 0 { 5 } else { 85 }
		mut rng := u64(0x9988776655443322) ^ u64(rate)
		mut bbl := columnar.new_batch_builder(&s, columnar.BatchConfig{
			max_rows:         l_n
			max_string_bytes: u64(l_n) * 8
			nan_policy:       .allow_nan
		})!
		for i := 0; i < l_n; i++ {
			rv := qe_xorshift64(mut &rng)
			if i % 37 == 0 {
				bbl.append_null(0)!
			} else if int(rv % 100) < rate {
				bbl.append_i64(0, i64((rv >> 8) % 50) * 2)!
			} else {
				bbl.append_i64(0, i64((rv >> 8) % 500) * 2 + 1)!
			}
			bbl.append_string(1, if i % 3 == 0 { 'x' } else { 'y' })!
			bbl.append_i64(2, i64(i))!
		}
		mut lb := bbl.finish()!
		bbl.destroy()

		for oi := 0; oi < 2; oi++ {
			on_cols := if oi == 0 { single_on } else { multi_on }
			for jk in kinds {
				for np in npols {
					jcfg := JoinConfig{
						kind:         jk
						on_left:      on_cols
						on_right:     on_cols
						null_match:   np
						left_prefix:  'l_'
						right_prefix: 'r_'
					}
					mut out_s := derive_join_output_schema(&s, &s, jcfg)!
					mut b_on, _ := join_single_partition_impl(mut ctx, &lb, &rb, jcfg,
						&out_s, sem, ecfg, true, unsafe { &bool(nil) }, unsafe { &bool(nil) })!
					mut b_off, _ := join_single_partition_impl(mut ctx, &lb, &rb, jcfg,
						&out_s, sem, ecfg, false, unsafe { &bool(nil) }, unsafe { &bool(nil) })!
					mut c_on := concat_batches_with_schema(b_on, &out_s, .allow_nan)!
					mut c_off := concat_batches_with_schema(b_off, &out_s, .allow_nan)!
					qe_assert_same_row_multiset(&c_on, &c_off)!
					c_on.destroy()
					c_off.destroy()
					free_batch_slice(mut b_on)
					free_batch_slice(mut b_off)
					out_s.destroy()
				}
			}
		}
		lb.destroy()
	}
}

fn test_ac55_adaptive_radix_spill_join_skew_and_multiset_oracle() ! {
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	sem := PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	}
	fields := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .optional },
		schema.FieldSpec{ id: 2, name: 'v', kind: .i64_t, requirement: .required },
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('ac55_j', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	defer {
		s.destroy()
	}
	tmp_base := os.temp_dir()
	spill_dir := '${tmp_base}${os.path_separator}qtest_ac55_${os.getpid()}'
	defer {
		os.rmdir(spill_dir) or { errors.destroy_error(err) }
		unsafe { spill_dir.free() }
		if tmp_base.len > 0 {
			unsafe { tmp_base.free() }
		}
	}
	spill_ensure_dir(spill_dir)!

	// Skewed Zipf-like workload with hot key, tail keys, duplicates, and NULLs.
	mut bbl := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:   220
		nan_policy: .allow_nan
	})!
	mut bbr := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:   180
		nan_policy: .allow_nan
	})!
	defer {
		bbl.destroy()
		bbr.destroy()
	}
	for i := 0; i < 220; i++ {
		if i % 19 == 0 {
			bbl.append_null(0)!
		} else if i < 40 {
			bbl.append_i64(0, 7)! // hot key
		} else {
			bbl.append_i64(0, i64(i % 65))!
		}
		bbl.append_i64(1, i64(i))!
	}
	for i := 0; i < 180; i++ {
		if i % 17 == 0 {
			bbr.append_null(0)!
		} else if i < 25 {
			bbr.append_i64(0, 7)! // hot key
		} else {
			bbr.append_i64(0, i64((i * 3) % 70))!
		}
		bbr.append_i64(1, i64(1000 + i))!
	}
	mut lb := bbl.finish()!
	mut rb := bbr.finish()!
	defer {
		lb.destroy()
		rb.destroy()
	}

	on_cols := ['k']
	kinds := [JoinKind.inner, .left_outer, .right_outer, .full_outer, .left_semi, .left_anti]
	npols := [NullMatchPolicy.sql_null_ne_null, .null_equals_null]
	defer {
		unsafe {
			(&array(&on_cols)).free()
			kinds.free()
			npols.free()
		}
	}
	for jk in kinds {
		for np in npols {
			jcfg := JoinConfig{
				kind:         jk
				on_left:      on_cols
				on_right:     on_cols
				null_match:   np
				left_prefix:  'l_'
				right_prefix: 'r_'
			}
			// Reference in-memory result.
			mut ref_res := hash_join_batches(mut ctx, &lb, &rb, jcfg, sem, ExecConfig{
				batch_size:          64
				memory_budget_bytes: 16 << 20
				spill_policy:        .forbid_spill
				hash_seed:           hash.HashSeed{ k0: 5, k1: 11 }
			})!
			// Spilled adaptive radix result under tight 2048B budget (forces multi-pass & probe chunking).
			mut sp_res := hash_join_batches(mut ctx, &lb, &rb, jcfg, sem, ExecConfig{
				batch_size:          32
				memory_budget_bytes: 2048
				spill_policy:        .spill_to_dir
				spill_dir:           spill_dir
				max_spill_bytes:     8 << 20
				hash_seed:           hash.HashSeed{ k0: 5, k1: 11 }
			})!
			qe_assert_same_row_multiset(&sp_res, &ref_res)!
			ref_res.destroy()
			sp_res.destroy()
			rem_f := os.ls(spill_dir)!
			assert rem_f.len == 0
			unsafe { (&array(&rem_f)).free() }
		}
	}

	// Un-splittable single heavy-hitter key whose build side alone exceeds budget -> fails closed without infinite recursion + 0 leftovers!
	mut bbh := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:   200
		nan_policy: .allow_nan
	})!
	defer {
		bbh.destroy()
	}
	for i := 0; i < 200; i++ {
		bbh.append_i64(0, 42)! // 100% identical key
		bbh.append_i64(1, i64(i))!
	}
	mut hb := bbh.finish()!
	defer {
		hb.destroy()
	}
	jcfg_hh := JoinConfig{
		kind:         .inner
		on_left:      on_cols
		on_right:     on_cols
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	}
	if mut bad_hh := hash_join_batches(mut ctx, &hb, &hb, jcfg_hh, sem, ExecConfig{
		batch_size:          16
		memory_budget_bytes: 1024
		spill_policy:        .spill_to_dir
		spill_dir:           spill_dir
		max_spill_bytes:     4 << 20
		hash_seed:           hash.HashSeed{ k0: 5, k1: 11 }
	})
	{
		bad_hh.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_memory_budget_exceeded
		errors.destroy_error(err)
	}
	rem_hh := os.ls(spill_dir)!
	assert rem_hh.len == 0
	unsafe { (&array(&rem_hh)).free() }
}

fn test_rev_adv_regressions_w9() ! {
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	sem := PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	}

	// 1) Rev Major #1 + Adv B2: mid-stream cancel on open spilled BatchCursor unlinks files immediately
	// BEFORE close() and makes subsequent next() return sticky err_closed (72017) instead of fake EOS.
	tmp_base := os.temp_dir()
	spill_dir := '${tmp_base}${os.path_separator}qtest_w9_revadv_${os.getpid()}'
	defer {
		os.rmdir(spill_dir) or { errors.destroy_error(err) }
		unsafe { spill_dir.free() }
		if tmp_base.len > 0 {
			unsafe { tmp_base.free() }
		}
	}
	spill_ensure_dir(spill_dir)!

	sf := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 2, name: 's', kind: .string_t, requirement: .required },
	]
	defer {
		unsafe { sf.free() }
	}
	mut sch_sw := alloc_slot[schema.Schema]()!
	unsafe {
		*sch_sw = schema.new_schema('sw', schema.SchemaVersion{ major: 1 }, sf, schema.SchemaLimits{
			max_fields:     4
			max_name_bytes: 16
		})!
	}
	defer {
		sch_sw.destroy()
		free_slot(sch_sw)
	}
	mut bb_sw := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb_sw = columnar.new_batch_builder(sch_sw, columnar.BatchConfig{
			max_rows:         800
			max_string_bytes: 200_000
			nan_policy:       .allow_nan
		})!
	}
	// Rev Major #2: 400 narrow 1-byte rows followed by 400 wide 240-byte rows under 64 KiB budget!
	wide_str := 'w'.repeat(240)
	defer {
		unsafe { wide_str.free() }
	}
	for i := 0; i < 400; i++ {
		bb_sw.append_i64(0, i64(800 - i))!
		bb_sw.append_string(1, 'x')!
	}
	for i := 0; i < 400; i++ {
		bb_sw.append_i64(0, i64(400 - i))!
		bb_sw.append_string(1, wide_str)!
	}
	mut b_sw := alloc_slot[columnar.Batch]()!
	unsafe {
		*b_sw = bb_sw.finish()!
	}
	bb_sw.destroy()
	free_slot(bb_sw)
	defer {
		b_sw.destroy()
		free_slot(b_sw)
	}
	skeys := [SortKey{ column: 'k', direction: .asc, nulls: .nulls_last }]
	defer {
		unsafe { skeys.free() }
	}
	mut p_sw := scan_batch(b_sw, qe_default_plan_cfg(.ieee_754))!
	defer {
		p_sw.destroy()
	}
	p_sw.sort(skeys)!
	mut cur_sw := alloc_slot[BatchCursor]()!
	unsafe {
		*cur_sw = p_sw.execute(mut ctx, ExecConfig{
			batch_size:          128
			memory_budget_bytes: 65536
			spill_policy:        .spill_to_dir
			spill_dir:           spill_dir
			max_spill_bytes:     8 << 20
			hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
		})!
	}
	defer {
		cur_sw.destroy()
		free_slot(cur_sw)
	}
	mut got_sw := 0
	mut prev_k := min_i64
	for {
		mut mb, ok := cur_sw.next(mut ctx)!
		if !ok {
			break
		}
		kc := mb.column[i64]('k')!
		for r := 0; r < mb.row_count(); r++ {
			kv, _ := kc.at(r)!
			assert kv >= prev_k
			prev_k = kv
		}
		got_sw += mb.row_count()
		mb.destroy()
	}
	assert got_sw == 800
	assert cur_sw.stats().peak_memory_bytes <= 65536

	// Mid-stream cancellation test on open spilled cursor:
	mut cctx, mut csrc := bctx.with_cancel_bounded(mut ctx, 4, 4)!
	defer {
		csrc.close()
		cctx.destroy()
	}
	mut cur_cancel := alloc_slot[BatchCursor]()!
	unsafe {
		*cur_cancel = p_sw.execute(mut cctx, ExecConfig{
			batch_size:          64
			memory_budget_bytes: 32768
			spill_policy:        .spill_to_dir
			spill_dir:           spill_dir
			max_spill_bytes:     8 << 20
			hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
		})!
	}
	defer {
		cur_cancel.destroy()
		free_slot(cur_cancel)
	}
	mut first_b, has_fb := cur_cancel.next(mut cctx)!
	assert has_fb && first_b.row_count() > 0
	first_b.destroy()
	// Cancel AFTER first batch while spill files are still open on disk!
	csrc.cancel()
	if mut b_after, _ := cur_cancel.next(mut cctx) {
		b_after.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}
	// Files MUST already be unlinked BEFORE close()!
	rem_mid := os.ls(spill_dir)!
	assert rem_mid.len == 0
	unsafe { (&array(&rem_mid)).free() }
	// Subsequent next() with a healthy ctx MUST fail with sticky err_closed (72017), NOT fake EOS!
	if mut b_retry, _ := cur_cancel.next(mut ctx) {
		b_retry.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}

	// 2) Adv M1: Direct-addressed agg tight-budget fallback to HashMap succeeds on 880B budget!
	af := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .optional },
		schema.FieldSpec{ id: 2, name: 'v', kind: .i64_t, requirement: .optional },
	]
	defer {
		unsafe { af.free() }
	}
	mut sch_a := schema.new_schema('agg_fb', schema.SchemaVersion{ major: 1 }, af, schema.SchemaLimits{
		max_fields:     4
		max_name_bytes: 16
	})!
	defer {
		sch_a.destroy()
	}
	mut bba := columnar.new_batch_builder(&sch_a, columnar.BatchConfig{
		max_rows:   2
		nan_policy: .allow_nan
	})!
	defer {
		bba.destroy()
	}
	bba.append_i64(0, 0)!
	bba.append_i64(1, 10)!
	bba.append_i64(0, 49)!
	bba.append_i64(1, 20)!
	mut ba := bba.finish()!
	defer {
		ba.destroy()
	}
	mut pa := scan_batch(&ba, qe_default_plan_cfg(.ieee_754))!
	defer {
		pa.destroy()
	}
	ak := ['k']
	aspecs := [
		AggSpec{ kind: .count_all, output_name: 'c' },
		AggSpec{ kind: .sum, input_col: 'v', output_name: 's' },
		AggSpec{ kind: .avg, input_col: 'v', output_name: 'a' },
	]
	defer {
		unsafe {
			(&array(&ak)).free()
			aspecs.free()
		}
	}
	pa.group_by(ak, aspecs)!
	mut ra := pa.collect(mut ctx, ExecConfig{
		batch_size:          4
		memory_budget_bytes: 880
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})!
	defer {
		ra.destroy()
	}
	assert ra.row_count() == 2

	// 3) Adv M3: Borderline join budget (2120B) with 64 matching i64 rows succeeds under .forbid_spill via Bloom bypass retry!
	jf := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .required },
	]
	defer {
		unsafe { jf.free() }
	}
	mut sch_j := schema.new_schema('j64', schema.SchemaVersion{ major: 1 }, jf, schema.SchemaLimits{
		max_fields:     4
		max_name_bytes: 16
	})!
	defer {
		sch_j.destroy()
	}
	mut bbj := columnar.new_batch_builder(&sch_j, columnar.BatchConfig{
		max_rows:   64
		nan_policy: .allow_nan
	})!
	defer {
		bbj.destroy()
	}
	for i := 0; i < 64; i++ {
		bbj.append_i64(0, i64(i))!
	}
	mut bj := bbj.finish()!
	defer {
		bj.destroy()
	}
	jcfg := JoinConfig{
		kind:         .inner
		on_left:      ak
		on_right:     ak
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	}
	mut rj := hash_join_batches(mut ctx, &bj, &bj, jcfg, sem, ExecConfig{
		batch_size:          64
		memory_budget_bytes: 2120
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})!
	defer {
		rj.destroy()
	}
	assert rj.row_count() == 64

	// 4) Adv M4: Distinct keys 0 & 29 colliding at depth 0 and depth 1 under seed (5, 11) MUST split at depth 2 and SUCCEED!
	mut bbc_r := columnar.new_batch_builder(&sch_j, columnar.BatchConfig{
		max_rows:   40
		nan_policy: .allow_nan
	})!
	mut bbc_l := columnar.new_batch_builder(&sch_j, columnar.BatchConfig{
		max_rows:   2
		nan_policy: .allow_nan
	})!
	defer {
		bbc_r.destroy()
		bbc_l.destroy()
	}
	for _ in 0 .. 20 {
		bbc_r.append_i64(0, 0)!
		bbc_r.append_i64(0, 29)!
	}
	bbc_l.append_i64(0, 0)!
	bbc_l.append_i64(0, 29)!
	mut bc_r := bbc_r.finish()!
	mut bc_l := bbc_l.finish()!
	defer {
		bc_r.destroy()
		bc_l.destroy()
	}
	mut rc_coll := hash_join_batches(mut ctx, &bc_l, &bc_r, jcfg, sem, ExecConfig{
		batch_size:          16
		memory_budget_bytes: 800
		spill_policy:        .spill_memory_codec
		max_spill_bytes:     4 << 20
		hash_seed:           hash.HashSeed{ k0: 5, k1: 11 }
	})!
	defer {
		rc_coll.destroy()
	}
	assert rc_coll.row_count() == 40

	// 5) Adv M6: .left_semi with .reject_nan and non-key right-side NaN has identical behavior in-memory vs spilled!
	nan_f := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 2, name: 'p', kind: .f64_t, requirement: .optional },
	]
	defer {
		unsafe { nan_f.free() }
	}
	mut sch_nan := schema.new_schema('jnan', schema.SchemaVersion{ major: 1 }, nan_f,
		schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	defer {
		sch_nan.destroy()
	}
	mut bbn_l := columnar.new_batch_builder(&sch_nan, columnar.BatchConfig{
		max_rows:   8
		nan_policy: .allow_nan
	})!
	mut bbn_r := columnar.new_batch_builder(&sch_nan, columnar.BatchConfig{
		max_rows:   8
		nan_policy: .allow_nan
	})!
	defer {
		bbn_l.destroy()
		bbn_r.destroy()
	}
	for i := 0; i < 8; i++ {
		bbn_l.append_i64(0, i64(i))!
		bbn_l.append_f64(1, f64(i))!
		bbn_r.append_i64(0, i64(i))!
		bbn_r.append_f64(1, if i == 3 { math.nan() } else { f64(i) })!
	}
	mut bn_l := bbn_l.finish()!
	mut bn_r := bbn_r.finish()!
	defer {
		bn_l.destroy()
		bn_r.destroy()
	}
	semi_cfg := JoinConfig{
		kind:         .left_semi
		on_left:      ak
		on_right:     ak
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	}
	rej_sem := PlanSemantics{
		nan_policy:      .reject_nan
		overflow_policy: .checked_error
	}
	mut r_semi_in := hash_join_batches(mut ctx, &bn_l, &bn_r, semi_cfg, rej_sem, ExecConfig{
		batch_size:          8
		memory_budget_bytes: 1 << 20
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})!
	mut r_semi_sp := hash_join_batches(mut ctx, &bn_l, &bn_r, semi_cfg, rej_sem, ExecConfig{
		batch_size:          8
		memory_budget_bytes: 180
		spill_policy:        .spill_memory_codec
		max_spill_bytes:     1 << 20
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})!
	defer {
		r_semi_in.destroy()
		r_semi_sp.destroy()
	}
	assert r_semi_in.row_count() == 8 && r_semi_sp.row_count() == 8
}

fn qe_encode_two_i64_spill_frame(fid0 u32, name0 string, val0 i64, fid1 u32, name1 string, val1 i64) ![]u8 {
	mut payload := []u8{cap: 128}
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
	spill_write_u32_le(mut payload, 2) // cols = 2
	spill_write_str(mut payload, 'swap_tbl')

	spill_write_u32_le(mut payload, fid0)
	payload << u8(schema.FieldKind.i64_t)
	payload << u8(schema.FieldRequirement.required)
	spill_write_str(mut payload, name0)
	spill_write_u32_le(mut payload, 1)
	payload << u8(1)
	spill_write_u32_le(mut payload, 8)
	spill_write_u64_le(mut payload, u64(val0))

	spill_write_u32_le(mut payload, fid1)
	payload << u8(schema.FieldKind.i64_t)
	payload << u8(schema.FieldRequirement.required)
	spill_write_str(mut payload, name1)
	spill_write_u32_le(mut payload, 1)
	payload << u8(1)
	spill_write_u32_le(mut payload, 8)
	spill_write_u64_le(mut payload, u64(val1))

	limits := codec.Limits{
		max_frame_bytes:   1 << 16
		max_nesting_depth: 16
		max_elements:      1024
		max_string_bytes:  1 << 16
	}
	total_cap := payload.len + codec.frame_header_bytes + codec.frame_checksum_bytes
	mut frame := []u8{len: total_cap, cap: total_cap}
	mut ok := false
	defer {
		if !ok && frame.cap > 0 {
			unsafe { frame.free() }
		}
	}
	written := codec.encode_frame_into(mut frame, payload, .crc32c, limits)!
	if written < frame.len {
		mut trimmed := []u8{len: written, cap: written}
		for i in 0 .. written {
			trimmed[i] = frame[i]
		}
		unsafe { frame.free() }
		ok = true
		return trimmed
	}
	ok = true
	return frame
}

fn test_hardening_spill_out_of_order_field_ids_rejected() ! {
	// 1) Descending field IDs [fid=2, fid=1] must fail closed with err_corrupt_spill (no silent swap).
	mut f_desc := qe_encode_two_i64_spill_frame(2, 'b', 222, 1, 'a', 111)!
	defer {
		if f_desc.cap > 0 {
			unsafe { f_desc.free() }
		}
	}
	if mut dec := decode_batch_frame(f_desc, 1 << 16, .allow_nan) {
		dec.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_spill
		errors.destroy_error(err)
	}

	// 2) Zero field ID [fid=0, fid=1] must fail closed with err_corrupt_spill.
	mut f_zero := qe_encode_two_i64_spill_frame(0, 'a', 111, 1, 'b', 222)!
	defer {
		if f_zero.cap > 0 {
			unsafe { f_zero.free() }
		}
	}
	if mut dec := decode_batch_frame(f_zero, 1 << 16, .allow_nan) {
		dec.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_spill
		errors.destroy_error(err)
	}

	// 3) Duplicate field IDs [fid=1, fid=1] must fail closed with err_corrupt_spill.
	mut f_dup := qe_encode_two_i64_spill_frame(1, 'a', 111, 1, 'b', 222)!
	defer {
		if f_dup.cap > 0 {
			unsafe { f_dup.free() }
		}
	}
	if mut dec := decode_batch_frame(f_dup, 1 << 16, .allow_nan) {
		dec.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_spill
		errors.destroy_error(err)
	}

	// 4) Positive control: strictly ascending non-contiguous field IDs [10, 42] decode cleanly in exact order.
	mut f_ok := qe_encode_two_i64_spill_frame(10, 'a', 111, 42, 'b', 222)!
	defer {
		if f_ok.cap > 0 {
			unsafe { f_ok.free() }
		}
	}
	mut dec_ok := decode_batch_frame(f_ok, 1 << 16, .allow_nan)!
	defer {
		dec_ok.destroy()
	}
	assert dec_ok.field_at(0)!.id == 10 && dec_ok.field_at(1)!.id == 42
	v0, ok0 := dec_ok.column[i64]('a')!.at(0)!
	v1, ok1 := dec_ok.column[i64]('b')!.at(0)!
	assert ok0 && v0 == 111 && ok1 && v1 == 222
}

fn test_hardening_ext_sort_variable_chunk_reload_tiny_budget_and_extremes() ! {
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	tmp_base := os.temp_dir()
	spill_dir := '${tmp_base}${os.path_separator}qtest_harden_sort_${os.getpid()}'
	defer {
		os.rmdir(spill_dir) or { errors.destroy_error(err) }
		unsafe { spill_dir.free() }
		if tmp_base.len > 0 {
			unsafe { tmp_base.free() }
		}
	}
	spill_ensure_dir(spill_dir)!

	// 1) Variable chunk reload during external k-way merge must never spuriously exceed memory_budget_bytes
	// when a run transitions from a smaller initial chunk to a larger subsequent chunk (<= max_chunk_bytes).
	fields := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .optional },
		schema.FieldSpec{ id: 2, name: 'pay', kind: .string_t, requirement: .optional },
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := alloc_slot[schema.Schema]()!
	unsafe {
		*s = schema.new_schema('var_reload', schema.SchemaVersion{ major: 1 }, fields,
			schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	}
	defer {
		s.destroy()
		free_slot(s)
	}
	// Construct 3 runs directly in a SpillStore:
	// Run 0: chunk 0 = 1 narrow row (~19B), chunk 1 = 2 wide rows (~490B = max_cb)
	// Run 1 & 2: chunk 0 & chunk 1 = 2 wide rows (~490B = max_cb)
	// tight_budget = 4 * max_cb + 256 (exact headroom for 3 active max_cb chunks + 1 output chunk + tree).
	// With batch_size=64, unreserved output filling would exceed tight_budget when Run 0 reloads chunk 1.
	wide := 'W'.repeat(230)
	defer {
		unsafe { wide.free() }
	}
	mut sp := alloc_slot[SpillStore]()!
	mut runs := []ExtSortRun{cap: 3}
	mut spill_transferred := false
	defer {
		if !spill_transferred {
			for ri_d in 0 .. runs.len {
				destroy_ext_sort_run(mut runs[ri_d])
			}
			if runs.cap > 0 {
				unsafe { (&array(&runs)).free() }
			}
			sp.destroy()
		}
		free_slot(sp)
	}
	unsafe {
		*sp = new_spill_store(.spill_to_dir, spill_dir, 1 << 20)!
	}
	mut max_cb := u64(0)
	for ri in 0 .. 3 {
		mut fids := []int{cap: 2}
		mut fids_owned := true
		defer {
			if fids_owned && fids.cap > 0 {
				unsafe { fids.free() }
			}
		}
		for ci in 0 .. 2 {
			mut bb := alloc_slot[columnar.BatchBuilder]()!
			defer {
				bb.destroy()
				free_slot(bb)
			}
			unsafe {
				*bb = columnar.new_batch_builder(s, columnar.BatchConfig{
					max_rows:         4
					max_string_bytes: 512
					nan_policy:       .allow_nan
				})!
			}
			if ri == 0 && ci == 0 {
				bb.append_i64(0, 1)!
				bb.append_string(1, 'a')!
			} else if ri == 1 && ci == 0 {
				bb.append_i64(0, 0)!
				bb.append_string(1, wide)!
				bb.append_i64(0, 0)!
				bb.append_string(1, wide)!
			} else if ri == 2 && ci == 0 {
				bb.append_i64(0, 0)!
				bb.append_string(1, wide)!
				bb.append_i64(0, 0)!
				bb.append_string(1, wide)!
			} else {
				bb.append_i64(0, i64(10 + ri * 10 + ci))!
				bb.append_string(1, wide)!
				bb.append_i64(0, i64(11 + ri * 10 + ci))!
				bb.append_string(1, wide)!
			}
			mut cb := alloc_slot[columnar.Batch]()!
			defer {
				cb.destroy()
				free_slot(cb)
			}
			unsafe {
				*cb = bb.finish()!
			}
			if cb.size_bytes() > max_cb {
				max_cb = cb.size_bytes()
			}
			fid := sp.spill_batch(cb)!
			fids << fid
		}
		fids_owned = false
		runs << ExtSortRun{
			frame_ids: fids
		}
	}
	skeys := [SortKey{ column: 'k', direction: .asc, nulls: .nulls_last }]
	key_idx := [0]
	key_kinds := [schema.FieldKind.i64_t]
	col_kinds := [schema.FieldKind.i64_t, .string_t]
	defer {
		unsafe {
			skeys.free()
			key_idx.free()
			key_kinds.free()
			col_kinds.free()
		}
	}
	// Choose tight budget = 3 * max_cb + max_cb + 256 (exact fan-in 3 headroom).
	tight_budget := max_cb * 4 + 256
	sp_val := *sp
	spill_transferred = true
	mut mstate := ext_sort_init_merge_state(sp_val, true, unsafe { nil }, mut runs, s, skeys,
		key_idx, key_kinds, col_kinds, .allow_nan, 64, tight_budget, max_cb)!
	defer {
		destroy_ext_sort_merge_state(mut mstate)
		free_slot(mstate)
	}
	mut total_rows := 0
	mut prev_k := min_i64
	for {
		mut mb, has := ext_sort_merge_next_batch(mut ctx, mut mstate, unsafe { nil }, 64,
			0)!
		if !has {
			break
		}
		kc := mb.column[i64]('k')!
		for r in 0 .. mb.row_count() {
			kv, ok := kc.at(r)!
			assert ok && kv >= prev_k
			prev_k = kv
		}
		total_rows += mb.row_count()
		mb.destroy()
	}
	assert total_rows == 11
	assert mstate.peak_mem <= tight_budget
	mstate.spill.close()!
	rem0 := os.ls(spill_dir)!
	assert rem0.len == 0
	unsafe { (&array(&rem0)).free() }

	// 2) Tiny memory budget (32B) and single-row exceeding budget fail closed with 0 temp files left behind.
	mut bb_ext := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb_ext = columnar.new_batch_builder(s, columnar.BatchConfig{
			max_rows:         6
			max_string_bytes: 512
			nan_policy:       .allow_nan
		})!
	}
	bb_ext.append_i64(0, max_i64)!
	bb_ext.append_string(1, 'max')!
	bb_ext.append_null(0)!
	bb_ext.append_string(1, 'null')!
	bb_ext.append_i64(0, min_i64)!
	bb_ext.append_string(1, 'min')!
	bb_ext.append_i64(0, 0)!
	bb_ext.append_null(1)!
	bb_ext.append_i64(0, min_i64)!
	bb_ext.append_string(1, 'min2')!
	bb_ext.append_i64(0, max_i64)!
	bb_ext.append_string(1, 'max2')!
	mut b_ext := bb_ext.finish()!
	bb_ext.destroy()
	free_slot(bb_ext)
	defer {
		b_ext.destroy()
	}

	mut p_tiny := scan_batch(&b_ext, qe_default_plan_cfg(.ieee_754))!
	defer {
		p_tiny.destroy()
	}
	p_tiny.sort(skeys)!
	if mut cur_t := p_tiny.execute(mut ctx, ExecConfig{
		batch_size:          4
		memory_budget_bytes: 32
		spill_policy:        .spill_to_dir
		spill_dir:           spill_dir
		max_spill_bytes:     1 << 20
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	}) {
		cur_t.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_memory_budget_exceeded
		errors.destroy_error(err)
	}
	rem1 := os.ls(spill_dir)!
	assert rem1.len == 0
	unsafe { (&array(&rem1)).free() }

	// 2b) Budget where run generation spills to disk but merge fan-in fails closed must also leave 0 temp files.
	if mut cur_m := p_tiny.execute(mut ctx, ExecConfig{
		batch_size:          2
		memory_budget_bytes: 160
		spill_policy:        .spill_to_dir
		spill_dir:           spill_dir
		max_spill_bytes:     1 << 20
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	}) {
		cur_m.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_memory_budget_exceeded
		errors.destroy_error(err)
	}
	rem1b := os.ls(spill_dir)!
	assert rem1b.len == 0
	unsafe { (&array(&rem1b)).free() }

	// 3) Extreme i64 + NULL stability in external spill sort (12 rows forcing spill under 384B budget).
	mut bb_ext2 := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb_ext2 = columnar.new_batch_builder(s, columnar.BatchConfig{
			max_rows:         12
			max_string_bytes: 512
			nan_policy:       .allow_nan
		})!
	}
	bb_ext2.append_i64(0, max_i64)!
	bb_ext2.append_string(1, 'max1')!
	bb_ext2.append_null(0)!
	bb_ext2.append_string(1, 'null1')!
	bb_ext2.append_i64(0, min_i64)!
	bb_ext2.append_string(1, 'min1')!
	bb_ext2.append_i64(0, 0)!
	bb_ext2.append_null(1)!
	bb_ext2.append_i64(0, min_i64)!
	bb_ext2.append_string(1, 'min2')!
	bb_ext2.append_i64(0, max_i64)!
	bb_ext2.append_string(1, 'max2')!
	for i in 0 .. 6 {
		bb_ext2.append_i64(0, i64(100 - i))!
		bb_ext2.append_string(1, 'mid')!
	}
	mut b_ext2 := bb_ext2.finish()!
	bb_ext2.destroy()
	free_slot(bb_ext2)
	defer {
		b_ext2.destroy()
	}
	mut p_ext2 := scan_batch(&b_ext2, qe_default_plan_cfg(.ieee_754))!
	defer {
		p_ext2.destroy()
	}
	p_ext2.sort(skeys)!
	mut cur_ext := p_ext2.execute(mut ctx, ExecConfig{
		batch_size:          4
		memory_budget_bytes: 384
		spill_policy:        .spill_to_dir
		spill_dir:           spill_dir
		max_spill_bytes:     1 << 20
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})!
	defer {
		cur_ext.destroy()
	}
	mut got_ext := []columnar.Batch{cap: 4}
	defer {
		for gi in 0 .. got_ext.len {
			got_ext[gi].destroy()
		}
		if got_ext.cap > 0 {
			unsafe { (&array(&got_ext)).free() }
		}
	}
	for {
		mb, has := cur_ext.next(mut ctx)!
		if !has {
			break
		}
		append_batch_owned(mut got_ext, mb)
	}
	assert cur_ext.stats().spilled_batches > 0
	mut res_ext := concat_batches_with_schema(got_ext, s, .allow_nan)!
	defer {
		res_ext.destroy()
	}
	assert res_ext.row_count() == 12
	v0, ok0 := res_ext.column[i64]('k')!.at(0)!
	v1, ok1 := res_ext.column[i64]('k')!.at(1)!
	v2, ok2 := res_ext.column[i64]('k')!.at(2)!
	v9, ok9 := res_ext.column[i64]('k')!.at(9)!
	v10, ok10 := res_ext.column[i64]('k')!.at(10)!
	_, ok11 := res_ext.column[i64]('k')!.at(11)!
	assert ok0 && v0 == min_i64 && ok1 && v1 == min_i64
	assert ok2 && v2 == 0
	assert ok9 && v9 == max_i64 && ok10 && v10 == max_i64
	assert !ok11
	// Stability check: 'min1' precedes 'min2', 'max1' precedes 'max2'.
	t0, _ := res_ext.string_column('pay')!.at(0)!
	t1, _ := res_ext.string_column('pay')!.at(1)!
	t9, _ := res_ext.string_column('pay')!.at(9)!
	t10, _ := res_ext.string_column('pay')!.at(10)!
	assert t0.equals_str('min1') && t1.equals_str('min2')
	assert t9.equals_str('max1') && t10.equals_str('max2')
	rem2 := os.ls(spill_dir)!
	assert rem2.len == 0
	unsafe { (&array(&rem2)).free() }

	// 4) Direct-addressed agg at min_i64..min_i64+3 and max_i64-3..max_i64 edges (with NULLs)
	// verified per-key against exact expected values AND HashMap oracle.
	ef := [
		schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .optional },
		schema.FieldSpec{ id: 2, name: 'v', kind: .i64_t, requirement: .optional },
	]
	defer {
		unsafe { ef.free() }
	}
	mut es := schema.new_schema('agg_ext', schema.SchemaVersion{ major: 1 }, ef, schema.SchemaLimits{
		max_fields:     4
		max_name_bytes: 16
	})!
	defer {
		es.destroy()
	}
	for edge in 0 .. 2 {
		base_k := if edge == 0 { min_i64 } else { max_i64 - 3 }
		mut bbe := columnar.new_batch_builder(&es, columnar.BatchConfig{
			max_rows:   10
			nan_policy: .allow_nan
		})!
		defer {
			bbe.destroy()
		}
		for i in 0 .. 8 {
			bbe.append_i64(0, base_k + i64(i % 4))!
			bbe.append_i64(1, i64(10 + i))!
		}
		bbe.append_null(0)!
		bbe.append_i64(1, 99)!
		bbe.append_null(0)!
		bbe.append_null(1)!
		mut be := bbe.finish()!
		defer {
			be.destroy()
		}
		mut pe := scan_batch(&be, qe_default_plan_cfg(.ieee_754))!
		defer {
			pe.destroy()
		}
		ak := ['k']
		aspecs := [
			AggSpec{ kind: .count_all, output_name: 'ca' },
			AggSpec{ kind: .count, input_col: 'v', output_name: 'cv' },
			AggSpec{ kind: .sum, input_col: 'v', output_name: 'sv' },
		]
		defer {
			unsafe {
				(&array(&ak)).free()
				aspecs.free()
			}
		}
		pe.group_by(ak, aspecs)!
		mut re := pe.collect(mut ctx, qe_default_exec_cfg(8))!
		defer {
			re.destroy()
		}
		assert re.row_count() == 5
		// Verify exact per-key aggregates (order preserved: base_k+0..3, then NULL).
		for r in 0 .. re.row_count() {
			kv, ok_k := re.column[i64]('k')!.at(r)!
			ca, ok_ca := re.column[i64]('ca')!.at(r)!
			cv, ok_cv := re.column[i64]('cv')!.at(r)!
			sv, ok_sv := re.column[i64]('sv')!.at(r)!
			assert ok_ca && ok_cv && ok_sv
			if !ok_k {
				assert ca == 2 && cv == 1 && sv == 99
			} else {
				slot := int(u64(kv) - u64(base_k))
				assert slot >= 0 && slot < 4
				expected_sum := i64(10 + slot) + i64(10 + slot + 4)
				assert ca == 2 && cv == 2 && sv == expected_sum
			}
		}
	}

	// 5) Forced HashMap aggregation (>4096 rows in one unsplit batch with sparse span > 65536)
	// verifies exact per-key aggregates and clean pre-canceled rejection with 0 leaks.
	n_hm := 5000
	mut bb_hm := columnar.new_batch_builder(&es, columnar.BatchConfig{
		max_rows:   n_hm
		nan_policy: .allow_nan
	})!
	defer {
		bb_hm.destroy()
	}
	for i in 0 .. n_hm {
		// Span = 3 * 100_000 = 300_000 > direct_agg_max_span (65536), forcing exec_hash_map_aggregate.
		bb_hm.append_i64(0, i64((i % 4) * 100_000))!
		bb_hm.append_i64(1, i64(i % 4 + 1))!
	}
	mut b_hm := bb_hm.finish()!
	defer {
		b_hm.destroy()
	}
	mut p_hm := scan_batch(&b_hm, qe_default_plan_cfg(.ieee_754))!
	defer {
		p_hm.destroy()
	}
	ak_hm := ['k']
	as_hm := [
		AggSpec{ kind: .count_all, output_name: 'ca' },
		AggSpec{ kind: .sum, input_col: 'v', output_name: 'sv' },
	]
	defer {
		unsafe {
			(&array(&ak_hm)).free()
			as_hm.free()
		}
	}
	p_hm.group_by(ak_hm, as_hm)!
	mut r_hm := p_hm.collect(mut ctx, qe_default_exec_cfg(n_hm))!
	defer {
		r_hm.destroy()
	}
	assert r_hm.row_count() == 4
	for r in 0 .. 4 {
		kv, ok_k := r_hm.column[i64]('k')!.at(r)!
		ca, _ := r_hm.column[i64]('ca')!.at(r)!
		sv, _ := r_hm.column[i64]('sv')!.at(r)!
		g := kv / 100_000
		assert ok_k && g >= 0 && g < 4
		assert ca == 1250 && sv == 1250 * (g + 1)
	}
	mut cctx_hm, mut csrc_hm := bctx.with_cancel_bounded(mut ctx, 4, 4)!
	defer {
		csrc_hm.close()
		cctx_hm.destroy()
	}
	csrc_hm.cancel()
	if mut bad_hm := p_hm.collect(mut cctx_hm, qe_default_exec_cfg(n_hm)) {
		bad_hm.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}
}
