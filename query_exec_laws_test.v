module query

import base.context as bctx
import base.errors
import codec.schema
import collections.hash
import flow
import math
import os
import query.columnar

struct LawRng {
mut:
	state u64
}

fn (mut r LawRng) next_u64() u64 {
	r.state = r.state * 6364136223846793005 + 1442695040888963407
	return r.state
}

fn (mut r LawRng) next_range(lo i64, hi i64) i64 {
	span := u64(hi - lo + 1)
	return lo + i64(r.next_u64() % span)
}

struct LawKvRow {
	k_null bool
	k      i64
	v      i64
}

fn law_make_kv_batch(rows []LawKvRow) !columnar.Batch {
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
			requirement: .required
		},
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := alloc_slot[schema.Schema]()!
	unsafe {
		*s = schema.new_schema('law_kv', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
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
	max_r := if rows.len > 0 { rows.len } else { 1 }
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
	for r in rows {
		if r.k_null {
			bb.append_null(0)!
		} else {
			bb.append_i64(0, r.k)!
		}
		bb.append_i64(1, r.v)!
	}
	return bb.finish()
}

fn law_exec_cfg(batch_size int) ExecConfig {
	return ExecConfig{
		batch_size:          batch_size
		memory_budget_bytes: 1 << 20
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{
			k0: 0xdeadbeef12345678
			k1: 0x87654321cafebabe
		}
	}
}

fn law_plan_cfg() PlanConfig {
	return PlanConfig{
		max_nodes:      32
		max_expr_nodes: 64
		semantics:      PlanSemantics{
			nan_policy:      .ieee_754
			overflow_policy: .checked_error
		}
	}
}

fn test_law_bounded_cursor_concatenation_equivalence() ! {
	mut rng := LawRng{
		state: 0x1122334455667788
	}
	mut rows := []LawKvRow{cap: 23}
	defer {
		unsafe { rows.free() }
	}
	for i in 0 .. 23 {
		rows << LawKvRow{
			k_null: i % 5 == 0
			k:      rng.next_range(-5, 5)
			v:      rng.next_range(1, 100)
		}
	}
	mut b := law_make_kv_batch(rows)!
	defer {
		b.destroy()
	}
	mut p := scan_batch(&b, law_plan_cfg())!
	defer {
		p.destroy()
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut full := p.collect(mut ctx, law_exec_cfg(64))!
	defer {
		full.destroy()
	}
	sizes := [1, 2, 3, 7, 64]
	defer {
		unsafe { sizes.free() }
	}
	for bs in sizes {
		mut cur := p.execute(mut ctx, law_exec_cfg(bs))!
		mut seen := 0
		for {
			mut cb, ok := cur.next(mut ctx)!
			if !ok {
				break
			}
			assert cb.row_count() > 0 && cb.row_count() <= bs
			for r in 0 .. cb.row_count() {
				ck, cok := cb.column[i64]('k')!.at(r)!
				fk, fok := full.column[i64]('k')!.at(seen)!
				cv, _ := cb.column[i64]('v')!.at(r)!
				fv, _ := full.column[i64]('v')!.at(seen)!
				assert cok == fok && (!cok || ck == fk) && cv == fv
				seen++
			}
			cb.destroy()
		}
		cur.destroy()
		assert seen == full.row_count()
	}
}

fn test_law_agg_state_monoid_associativity_commutativity_identity() ! {
	mut rng := LawRng{
		state: 0x9988776655443322
	}
	mut vals := []f64{cap: 30}
	defer {
		unsafe { vals.free() }
	}
	for _ in 0 .. 30 {
		vals << f64(rng.next_range(-500, 500)) * 0.25
	}
	kinds := [AggKind.count_all, .count, .sum, .min, .max, .avg, .variance_pop, .variance_sample]
	defer {
		unsafe { kinds.free() }
	}
	for k in kinds {
		mut a := new_agg_state(k, .f64_t, .ieee_754, .checked_error)!
		mut b := new_agg_state(k, .f64_t, .ieee_754, .checked_error)!
		mut c := new_agg_state(k, .f64_t, .ieee_754, .checked_error)!
		mut empty := new_agg_state(k, .f64_t, .ieee_754, .checked_error)!
		for i in 0 .. 10 {
			a.update_f64(vals[i])!
			b.update_f64(vals[10 + i])!
			c.update_f64(vals[20 + i])!
		}
		// Identity
		mut a_id := a.merge(&empty)!
		mut s_a := a.finalize()!
		mut s_aid := a_id.finalize()!
		if k in [.count_all, .count] {
			assert s_a.as_i64()! == s_aid.as_i64()!
		} else {
			assert math.abs(s_a.as_f64()! - s_aid.as_f64()!) <= 1e-12
		}
		s_a.destroy()
		s_aid.destroy()
		a_id.destroy()

		// Associativity: (a + b) + c == a + (b + c)
		mut ab := a.merge(&b)!
		mut ab_c := ab.merge(&c)!
		mut bc := b.merge(&c)!
		mut a_bc := a.merge(&bc)!
		mut s_lhs := ab_c.finalize()!
		mut s_rhs := a_bc.finalize()!
		if k in [.count_all, .count] {
			assert s_lhs.as_i64()! == s_rhs.as_i64()!
		} else {
			assert math.abs(s_lhs.as_f64()! - s_rhs.as_f64()!) <= 1e-12
		}
		s_lhs.destroy()
		s_rhs.destroy()
		ab.destroy()
		ab_c.destroy()
		bc.destroy()
		a_bc.destroy()

		// Commutativity: a + b == b + a
		mut ab2 := a.merge(&b)!
		mut ba2 := b.merge(&a)!
		mut s_ab := ab2.finalize()!
		mut s_ba := ba2.finalize()!
		if k in [.count_all, .count] {
			assert s_ab.as_i64()! == s_ba.as_i64()!
		} else {
			assert math.abs(s_ab.as_f64()! - s_ba.as_f64()!) <= 1e-12
		}
		s_ab.destroy()
		s_ba.destroy()
		ab2.destroy()
		ba2.destroy()

		a.destroy()
		b.destroy()
		c.destroy()
		empty.destroy()
	}
}

fn oracle_join_multiset_count(left []LawKvRow, right []LawKvRow, kind JoinKind, nm NullMatchPolicy) int {
	mut total := 0
	mut r_matched := []bool{len: right.len, init: false}
	defer {
		unsafe { r_matched.free() }
	}
	for lr in left {
		mut m := 0
		for ri in 0 .. right.len {
			rr := right[ri]
			eq := if lr.k_null || rr.k_null {
				nm == .null_equals_null && lr.k_null && rr.k_null
			} else {
				lr.k == rr.k
			}
			if eq {
				m++
				r_matched[ri] = true
			}
		}
		match kind {
			.inner { total += m }
			.left_outer, .full_outer { total += if m > 0 { m } else { 1 } }
			.right_outer { total += m }
			.left_semi {
				if m > 0 {
					total++
				}
			}
			.left_anti {
				if m == 0 {
					total++
				}
			}
			.unset {}
		}
	}
	if kind in [.right_outer, .full_outer] {
		for rm in r_matched {
			if !rm {
				total++
			}
		}
	}
	return total
}

fn test_law_hash_join_differential_oracle_all_6_kinds() ! {
	mut rng := LawRng{
		state: 0xcafebabe11223344
	}
	mut left := []LawKvRow{cap: 16}
	mut right := []LawKvRow{cap: 14}
	defer {
		unsafe {
			left.free()
			right.free()
		}
	}
	for i in 0 .. 16 {
		left << LawKvRow{
			k_null: i % 4 == 0
			k:      rng.next_range(1, 5)
			v:      i64(i * 10)
		}
	}
	for i in 0 .. 14 {
		right << LawKvRow{
			k_null: i % 5 == 0
			k:      rng.next_range(1, 5)
			v:      i64(i * 100)
		}
	}
	mut lb := law_make_kv_batch(left)!
	defer {
		lb.destroy()
	}
	mut rb := law_make_kv_batch(right)!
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
	ecfg := law_exec_cfg(4)
	kinds := [JoinKind.inner, .left_outer, .right_outer, .full_outer, .left_semi, .left_anti]
	nms := [NullMatchPolicy.sql_null_ne_null, .null_equals_null]
	k_cols := ['k']
	defer {
		unsafe {
			kinds.free()
			nms.free()
			(&array(&k_cols)).free()
		}
	}
	for nm in nms {
		for jk in kinds {
			mut jb := hash_join_batches(mut ctx, &lb, &rb, JoinConfig{
				kind:         jk
				on_left:      k_cols
				on_right:     k_cols
				null_match:   nm
				left_prefix:  'l_'
				right_prefix: 'r_'
			}, sem, ecfg)!
			expected_cnt := oracle_join_multiset_count(left, right, jk, nm)
			assert jb.row_count() == expected_cnt
			jb.destroy()
		}
	}
}

fn test_law_optimizer_end_to_end_equivalence() ! {
	mut rng := LawRng{
		state: 0xabcdef0123456789
	}
	mut rows := []LawKvRow{cap: 20}
	defer {
		unsafe { rows.free() }
	}
	for i in 0 .. 20 {
		rows << LawKvRow{
			k_null: i % 6 == 0
			k:      rng.next_range(-3, 5)
			v:      rng.next_range(1, 50)
		}
	}
	mut b := law_make_kv_batch(rows)!
	defer {
		b.destroy()
	}
	mut pred := gt('k', scalar_i64(0))!
	defer {
		pred.destroy()
	}
	mut p := scan_batch(&b, law_plan_cfg())!
	defer {
		p.destroy()
	}
	p.filter(&pred)!
	skeys := [SortKey{
		column:    'v'
		direction: .asc
		nulls:     .nulls_last
	}]
	pcols := ['v', 'k']
	defer {
		unsafe {
			skeys.free()
			(&array(&pcols)).free()
		}
	}
	p.sort(skeys)!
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

	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut r1 := p.collect(mut ctx, law_exec_cfg(3))!
	defer {
		r1.destroy()
	}
	mut r2 := opt.collect(mut ctx, law_exec_cfg(3))!
	defer {
		r2.destroy()
	}
	assert r1.row_count() == r2.row_count()
	for i in 0 .. r1.row_count() {
		v1, _ := r1.column[i64]('v')!.at(i)!
		v2, _ := r2.column[i64]('v')!.at(i)!
		k1, _ := r1.column[i64]('k')!.at(i)!
		k2, _ := r2.column[i64]('k')!.at(i)!
		assert v1 == v2 && k1 == k2
	}
}

fn test_law_spill_equivalence_and_flow_conservation() ! {
	spill_dir := '.build/test_spill_law_${os.getpid()}'
	spill_ensure_dir(spill_dir)!
	defer {
		os.rmdir(spill_dir) or { errors.destroy_error(err) }
		unsafe { spill_dir.free() }
	}
	mut rows := []LawKvRow{cap: 32}
	defer {
		unsafe { rows.free() }
	}
	for i in 0 .. 32 {
		rows << LawKvRow{
			k_null: false
			k:      i64(i % 16)
			v:      i64(i)
		}
	}
	mut b := law_make_kv_batch(rows)!
	defer {
		b.destroy()
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	sem := PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	}
	k_cols := ['k']
	defer {
		unsafe { (&array(&k_cols)).free() }
	}
	jcfg := JoinConfig{
		kind:         .inner
		on_left:      k_cols
		on_right:     k_cols
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	}
	mut in_mem := hash_join_batches(mut ctx, &b, &b, jcfg, sem, law_exec_cfg(4))!
	defer {
		in_mem.destroy()
	}
	mut sp_mem := hash_join_batches(mut ctx, &b, &b, jcfg, sem, ExecConfig{
		batch_size:          4
		memory_budget_bytes: 900
		spill_policy:        .spill_memory_codec
		max_spill_bytes:     1 << 20
		hash_seed:           hash.HashSeed{
			k0: 1
			k1: 2
		}
	})!
	defer {
		sp_mem.destroy()
	}
	mut sp_dir := hash_join_batches(mut ctx, &b, &b, jcfg, sem, ExecConfig{
		batch_size:          4
		memory_budget_bytes: 900
		spill_policy:        .spill_to_dir
		spill_dir:           spill_dir
		max_spill_bytes:     1 << 20
		hash_seed:           hash.HashSeed{
			k0: 1
			k1: 2
		}
	})!
	defer {
		sp_dir.destroy()
	}
	assert in_mem.row_count() == sp_mem.row_count()
	assert in_mem.row_count() == sp_dir.row_count()

	// Flow channel conservation
	mut p := scan_batch(&b, law_plan_cfg())!
	defer {
		p.destroy()
	}
	mut ch := flow.new_channel[columnar.Batch](flow.ChannelConfig{
		capacity:     16
		backpressure: .fail_fast
	})!
	defer {
		_ = drain_and_destroy_channel(mut ch)
	}
	st := execute_to_channel(mut ctx, &p, law_exec_cfg(3), mut ch, .close_on_finish)!
	mut recv_rows := u64(0)
	for {
		mut rb, ok := ch.recv(mut ctx) or {
			errors.destroy_error(err)
			break
		}
		if !ok {
			break
		}
		recv_rows += u64(rb.row_count())
		rb.destroy()
	}
	assert recv_rows == st.rows_out && recv_rows == 32
}

fn law_make_abc_batch() !columnar.Batch {
	specs := [
		schema.FieldSpec{ id: 1, name: 'a', kind: .i64_t, requirement: .optional },
		schema.FieldSpec{ id: 2, name: 'b', kind: .string_t, requirement: .optional },
		schema.FieldSpec{ id: 3, name: 'c', kind: .i64_t, requirement: .optional },
	]
	defer {
		unsafe { specs.free() }
	}
	mut s := alloc_slot[schema.Schema]()!
	unsafe {
		*s = schema.new_schema('abc', schema.SchemaVersion{ major: 1 }, specs, schema.SchemaLimits{
			max_fields:     8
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
			max_rows:         6
			max_string_bytes: 128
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
	bvals := ['x', 'y', 'x', 'z', 'y', 'x']
	defer {
		unsafe { (&array(&bvals)).free() }
	}
	for i in 0 .. 6 {
		bb.append_i64(0, i64(i))!
		if i == 3 {
			bb.append_null(1)!
		} else {
			bb.append_string(1, bvals[i])!
		}
		bb.append_i64(2, i64((i + 1) * 10))!
	}
	return bb.finish()
}

fn test_law_projection_pushdown_fusion_folding_equivalence() ! {
	mut b := law_make_abc_batch()!
	defer {
		b.destroy()
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	ecfg := law_exec_cfg(2)
	ocfg := OptimizerConfig{
		mode:                .enabled
		predicate_pushdown:  true
		projection_pushdown: true
		filter_fusion:       true
		constant_folding:    true
	}

	// 1) Filter(a > 1) -> GroupBy([b], COUNT(*))
	mut p1 := scan_batch(&b, law_plan_cfg())!
	defer {
		p1.destroy()
	}
	mut pred_a := gt('a', scalar_i64(1))!
	defer {
		pred_a.destroy()
	}
	p1.filter(&pred_a)!
	gb1 := ['b']
	agg_cnt := [AggSpec{ kind: .count_all, output_name: 'cnt' }]
	defer {
		unsafe {
			(&array(&gb1)).free()
			agg_cnt.free()
		}
	}
	p1.group_by(gb1, agg_cnt)!
	mut opt1 := optimize(&p1, ocfg)!
	defer {
		opt1.destroy()
	}
	mut r1_unopt := p1.collect(mut ctx, ecfg)!
	defer {
		r1_unopt.destroy()
	}
	mut r1_opt := opt1.collect(mut ctx, ecfg)!
	defer {
		r1_opt.destroy()
	}
	assert r1_unopt.row_count() == r1_opt.row_count() && r1_opt.row_count() == 3

	// 2) Filter(a > 1) -> GroupBy([b], SUM(c))
	mut p2 := scan_batch(&b, law_plan_cfg())!
	defer {
		p2.destroy()
	}
	p2.filter(&pred_a)!
	agg_sum := [AggSpec{ kind: .sum, input_col: 'c', output_name: 'sc' }]
	defer {
		unsafe { agg_sum.free() }
	}
	p2.group_by(gb1, agg_sum)!
	mut opt2 := optimize(&p2, ocfg)!
	defer {
		opt2.destroy()
	}
	mut r2_unopt := p2.collect(mut ctx, ecfg)!
	defer {
		r2_unopt.destroy()
	}
	mut r2_opt := opt2.collect(mut ctx, ecfg)!
	defer {
		r2_opt.destroy()
	}
	assert r2_unopt.row_count() == r2_opt.row_count()
	mut sum_u := i64(0)
	mut sum_o := i64(0)
	cu := r2_unopt.column[i64]('sc')!
	co := r2_opt.column[i64]('sc')!
	for i in 0 .. r2_unopt.row_count() {
		vu, _ := cu.at(i)!
		vo, _ := co.at(i)!
		sum_u += vu
		sum_o += vo
	}
	assert sum_u == sum_o && sum_o == 180

	// 3) Sort(c) -> Project([b])
	mut p3 := scan_batch(&b, law_plan_cfg())!
	defer {
		p3.destroy()
	}
	skeys := [SortKey{ column: 'c', direction: .desc, nulls: .nulls_last }]
	defer {
		unsafe { skeys.free() }
	}
	p3.sort(skeys)!
	p3.project(gb1)!
	mut opt3 := optimize(&p3, ocfg)!
	defer {
		opt3.destroy()
	}
	mut r3_unopt := p3.collect(mut ctx, ecfg)!
	defer {
		r3_unopt.destroy()
	}
	mut r3_opt := opt3.collect(mut ctx, ecfg)!
	defer {
		r3_opt.destroy()
	}
	assert r3_unopt.row_count() == r3_opt.row_count() && r3_opt.row_count() == 6
	s3u, _ := r3_unopt.string_column('b')!.at(0)!
	s3o, _ := r3_opt.string_column('b')!.at(0)!
	s3u_str := s3u.clone_string()!
	s3o_str := s3o.clone_string()!
	assert s3u_str == s3o_str && s3o_str == 'x'
	unsafe {
		s3u_str.free()
		s3o_str.free()
	}

	// 4) Join -> Project([l_b, r_b])
	mut p4 := scan_batch(&b, law_plan_cfg())!
	defer {
		p4.destroy()
	}
	mut p4_r := scan_batch(&b, law_plan_cfg())!
	defer {
		p4_r.destroy()
	}
	jk := ['a']
	jp := ['l_b', 'r_b']
	defer {
		unsafe {
			(&array(&jk)).free()
			(&array(&jp)).free()
		}
	}
	p4.join(&p4_r, JoinConfig{
		kind:         .inner
		on_left:      jk
		on_right:     jk
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	})!
	p4.project(jp)!
	mut opt4 := optimize(&p4, ocfg)!
	defer {
		opt4.destroy()
	}
	mut r4_unopt := p4.collect(mut ctx, ecfg)!
	defer {
		r4_unopt.destroy()
	}
	mut r4_opt := opt4.collect(mut ctx, ecfg)!
	defer {
		r4_opt.destroy()
	}
	assert r4_unopt.row_count() == r4_opt.row_count() && r4_opt.row_count() == 6
	assert r4_opt.column_count() == 2

	// 5) Filter fusion with IS NOT NULL: filter(a > 1) -> filter(b IS NOT NULL)
	mut p5 := scan_batch(&b, law_plan_cfg())!
	defer {
		p5.destroy()
	}
	mut pred_nn := is_not_null('b')!
	defer {
		pred_nn.destroy()
	}
	p5.filter(&pred_a)!
	p5.filter(&pred_nn)!
	mut opt5 := optimize(&p5, ocfg)!
	defer {
		opt5.destroy()
	}
	mut r5_unopt := p5.collect(mut ctx, ecfg)!
	defer {
		r5_unopt.destroy()
	}
	mut r5_opt := opt5.collect(mut ctx, ecfg)!
	defer {
		r5_opt.destroy()
	}
	assert r5_unopt.row_count() == r5_opt.row_count() && r5_opt.row_count() == 3

	// 6) Constant folding preserves typed NULLs: CAST(NULL AS i64) and NULL + 1
	mut eb := new_expr_builder(ExprBuilderConfig{ max_nodes: 16, max_depth: 8 })!
	defer {
		eb.destroy()
	}
	n_id := eb.lit_null()!
	cast_null := eb.cast(n_id, .i64_t)!
	one_id := eb.lit_i64(1)!
	null_plus_1 := eb.add(cast_null, one_id)!
	mut e_cast := eb.build(cast_null)!
	defer {
		e_cast.destroy()
	}
	mut e_add := eb.build(null_plus_1)!
	defer {
		e_add.destroy()
	}
	mut p6 := scan_batch(&b, law_plan_cfg())!
	defer {
		p6.destroy()
	}
	pnames := ['x', 'y']
	pexprs := [&e_cast, &e_add]
	defer {
		unsafe {
			(&array(&pnames)).free()
			pexprs.free()
		}
	}
	p6.project_exprs(pnames, pexprs)!
	mut opt6 := optimize(&p6, ocfg)!
	defer {
		opt6.destroy()
	}
	mut r6_unopt := p6.collect(mut ctx, ecfg)!
	defer {
		r6_unopt.destroy()
	}
	mut r6_opt := opt6.collect(mut ctx, ecfg)!
	defer {
		r6_opt.destroy()
	}
	assert r6_unopt.row_count() == r6_opt.row_count() && r6_opt.row_count() == 6
	_, ok_x := r6_opt.column[i64]('x')!.at(0)!
	_, ok_y := r6_opt.column[i64]('y')!.at(0)!
	assert !ok_x && !ok_y
}
