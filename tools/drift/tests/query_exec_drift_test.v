module main

import base.context as bctx
import base.errors
import codec.schema
import collections.hash
import drift_v
import flow
import math
import os
import query
import query.columnar
import time
import x.json2

struct DExecPullSrc {
mut:
	sch       schema.Schema
	total     int
	batch_len int
	pulled    int
	closed    int
}

fn d_exec_pull_cb(mut ctx bctx.Context, user_data voidptr) !query.PullBatch {
	_ = ctx
	mut st := unsafe { &DExecPullSrc(user_data) }
	if st.pulled >= st.total {
		return query.PullBatch{
			has_batch: false
		}
	}
	mut bb := columnar.new_batch_builder(&st.sch, columnar.BatchConfig{
		max_rows:   st.batch_len
		nan_policy: .allow_nan
	})!
	defer {
		bb.destroy()
	}
	start := st.pulled * st.batch_len
	for r in 0 .. st.batch_len {
		bb.append_i64(0, i64(start + r))!
	}
	b := bb.finish()!
	st.pulled++
	return query.PullBatch{
		batch:     b
		has_batch: true
	}
}

fn d_exec_close_cb(user_data voidptr) {
	mut st := unsafe { &DExecPullSrc(user_data) }
	st.closed++
}

fn d_exec_when_int_list(ctx &drift_v.DriftContext, case_id string, key string) ![]int {
	raw := ctx.when_any(case_id, key)!
	arr := raw.as_array()
	mut out := []int{cap: arr.len}
	for item in arr {
		out << item.int()
	}
	return out
}

fn d_exec_make_id_schema(req schema.FieldRequirement) !schema.Schema {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'id'
			kind:        .i64_t
			requirement: req
		},
	]
	defer {
		unsafe { fields.free() }
	}
	return schema.new_schema('qe_id', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     8
		max_name_bytes: 32
	})
}

fn d_exec_make_kv_schema() !schema.Schema {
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
	return schema.new_schema('qe_kv', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     8
		max_name_bytes: 32
	})
}

fn d_exec_make_fk_schema() !schema.Schema {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'fk'
			kind:        .f64_t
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
	return schema.new_schema('qe_fk', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     8
		max_name_bytes: 32
	})
}

fn d_exec_build_i64_batch(s &schema.Schema, vals []int) !columnar.Batch {
	mut bb := columnar.new_batch_builder(s, columnar.BatchConfig{
		max_rows:   if vals.len > 0 { vals.len } else { 1 }
		nan_policy: .allow_nan
	})!
	defer {
		bb.destroy()
	}
	for v in vals {
		bb.append_i64(0, i64(v))!
	}
	return bb.finish()
}

fn d_exec_plan_cfg(nan_pol query.NaNComparePolicy) query.PlanConfig {
	return query.PlanConfig{
		max_nodes:      32
		max_expr_nodes: 64
		semantics:      query.PlanSemantics{
			nan_policy:      nan_pol
			overflow_policy: .checked_error
		}
	}
}

fn d_exec_cfg(batch_size int) query.ExecConfig {
	return query.ExecConfig{
		batch_size:          batch_size
		memory_budget_bytes: 1 << 20
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{
			k0: 1
			k1: 2
		}
	}
}

fn d_exec_opt_cfg() query.OptimizerConfig {
	return query.OptimizerConfig{
		mode:                .enabled
		predicate_pushdown:  true
		projection_pushdown: true
		filter_fusion:       true
		constant_folding:    true
	}
}

fn d_exec_mock_arrow_engine(mut ctx bctx.Context, desc &query.PlanDescriptor, inputs []&columnar.ArrowBatchExport, user_data voidptr) !columnar.ArrowBatchExport {
	_ = ctx
	if desc.op_count() < 2 {
		return error('expected scan + filter')
	}
	op0 := desc.op_at(0)!
	op1 := desc.op_at(1)!
	if op0.kind != .scan_batch || op1.kind != .filter {
		return error('unexpected operator kinds')
	}
	if inputs.len != 1 {
		return error('expected 1 arrow input')
	}
	// When user_data is non-nil, return wrong schema to test err_schema_mismatch
	if user_data != unsafe { nil } {
		mut s_bad := d_exec_make_kv_schema()!
		defer {
			s_bad.destroy()
		}
		mut bb_bad := columnar.new_batch_builder(&s_bad, columnar.BatchConfig{
			max_rows:   2
			nan_policy: .allow_nan
		})!
		defer {
			bb_bad.destroy()
		}
		bb_bad.append_i64(0, 1)!
		bb_bad.append_i64(1, 2)!
		mut b_bad := bb_bad.finish()!
		defer {
			b_bad.destroy()
		}
		return columnar.export_arrow_batch(&b_bad)
	}

	// Borrow input Arrow export via .copy, filter id > 20, and return via adopt_raw_arrow_export
	mut s_in := unsafe { inputs[0].raw_schema()! }
	mut a_in := unsafe { inputs[0].raw_array()! }
	_ = s_in
	_ = a_in

	mut s_out := d_exec_make_id_schema(.required)!
	defer {
		s_out.destroy()
	}
	mut bb := columnar.new_batch_builder(&s_out, columnar.BatchConfig{
		max_rows:   4
		nan_policy: .allow_nan
	})!
	defer {
		bb.destroy()
	}
	bb.append_i64(0, 25)!
	bb.append_i64(0, 30)!
	mut out_b := bb.finish()!
	defer {
		out_b.destroy()
	}
	mut raw_exp := columnar.export_arrow_batch(&out_b)!
	mut rs := raw_exp.raw_schema()!
	mut ra := raw_exp.raw_array()!
	adopted := columnar.adopt_raw_arrow_export(mut rs, mut ra) or {
		raw_exp.release()
		return err
	}
	raw_exp.release()
	return adopted
}

fn run_query_exec_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut ok := true
	mut err_code := ''
	mut category := ''
	mut int_out := i64(0)
	mut int_sec := i64(0)
	mut int_ter := i64(0)
	mut bool_out := false
	mut bool_sec := false
	mut text_out := ''
	mut items_out := []json2.Any{}

	mut bg := bctx.background()
	defer {
		bg.destroy()
	}

	match op {
		'cursor_bounded_sort_limit' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			samples := d_exec_when_int_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			mut s := d_exec_make_id_schema(.optional)!
			defer {
				s.destroy()
			}
			mut b := d_exec_build_i64_batch(&s, samples)!
			defer {
				b.destroy()
			}
			mut p := query.scan_batch(&b, d_exec_plan_cfg(.ieee_754))!
			defer {
				p.destroy()
			}
			mut cur := p.execute(mut bg, d_exec_cfg(lim))!
			defer {
				cur.destroy()
			}
			items_out = []json2.Any{cap: 4}
			for {
				mut cb, has := cur.next(mut bg)!
				if !has {
					break
				}
				items_out << json2.Any(i64(cb.row_count()))
				cb.destroy()
			}
			int_out = i64(items_out.len)
			_, eos2 := cur.next(mut bg)!
			bool_out = !eos2

			cur.close()
			if mut cb2, _ := cur.next(mut bg) {
				cb2.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			// Sort(desc, nulls_first) -> limit(offset: 2, count: 3) over [30, NULL, 10, 50, 20, 40, NULL]
			mut bb2 := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   8
				nan_policy: .allow_nan
			})!
			defer {
				bb2.destroy()
			}
			bb2.append_i64(0, 30)!
			bb2.append_null(0)!
			bb2.append_i64(0, 10)!
			bb2.append_i64(0, 50)!
			bb2.append_i64(0, 20)!
			bb2.append_i64(0, 40)!
			bb2.append_null(0)!
			mut b2 := bb2.finish()!
			defer {
				b2.destroy()
			}

			mut p_sort := query.scan_batch(&b2, d_exec_plan_cfg(.ieee_754))!
			defer {
				p_sort.destroy()
			}
			skeys := [
				query.SortKey{
					column:    'id'
					direction: .desc
					nulls:     .nulls_first
				},
			]
			defer {
				unsafe { skeys.free() }
			}
			p_sort.sort(skeys)!

			mut sorted_full := p_sort.collect(mut bg, d_exec_cfg(4))!
			defer {
				sorted_full.destroy()
			}
			sf_col := sorted_full.column[i64]('id')!
			bool_sec = sf_col.is_null(0)! && sf_col.is_null(1)! && !sf_col.is_null(2)!

			p_sort.limit(2, 3)!
			mut lim_res := p_sort.collect(mut bg, d_exec_cfg(4))!
			defer {
				lim_res.destroy()
			}
			lr_col := lim_res.column[i64]('id')!
			mut vals := []string{cap: lr_col.len()}
			defer {
				unsafe { vals.free() }
			}
			for i := 0; i < lr_col.len(); i++ {
				v, _ := lr_col.at(i)!
				vals << '${v}'
			}
			text_out = vals.join(',')
		}
		'exec_context_cancel_deadline' {
			mut s := d_exec_make_id_schema(.required)!
			defer {
				s.destroy()
			}
			vals := [1, 2, 3, 4]
			defer {
				unsafe { vals.free() }
			}
			mut b := d_exec_build_i64_batch(&s, vals)!
			defer {
				b.destroy()
			}
			mut p := query.scan_batch(&b, d_exec_plan_cfg(.ieee_754))!
			defer {
				p.destroy()
			}

			mut cctx, mut cancel := bctx.with_cancel_bounded(mut bg, 8, 8)!
			defer {
				cancel.close()
				cctx.destroy()
			}
			cancel.cancel()
			if mut r1 := p.collect(mut cctx, d_exec_cfg(2)) {
				r1.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}

			mut dctx, mut dcancel := bctx.with_timeout_bounded(mut bg, 1 * time.millisecond, 4, 4)!
			defer {
				dcancel.close()
				dctx.destroy()
			}
			time.sleep(5 * time.millisecond)
			if mut r2 := p.collect(mut dctx, d_exec_cfg(2)) {
				r2.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			mut zctx := bctx.Context{}
			if mut r3 := p.collect(mut zctx, d_exec_cfg(2)) {
				r3.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'exec_optimizer_equivalence' {
			samples := d_exec_when_int_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			mut s := d_exec_make_id_schema(.required)!
			defer {
				s.destroy()
			}
			mut b := d_exec_build_i64_batch(&s, samples)!
			defer {
				b.destroy()
			}

			// (a) COUNT(*) with projection pruning
			mut pc := query.scan_batch(&b, d_exec_plan_cfg(.ieee_754))!
			defer {
				pc.destroy()
			}
			empty_keys := []string{}
			aggs := [
				query.AggSpec{
					kind:        .count_all
					output_name: 'cnt'
				},
			]
			defer {
				unsafe {
					empty_keys.free()
					aggs.free()
				}
			}
			pc.group_by(empty_keys, aggs)!
			mut pc_opt := query.optimize(&pc, d_exec_opt_cfg())!
			defer {
				pc_opt.destroy()
			}
			mut rc_un := pc.collect(mut bg, d_exec_cfg(4))!
			mut rc_opt := pc_opt.collect(mut bg, d_exec_cfg(4))!
			defer {
				rc_un.destroy()
				rc_opt.destroy()
			}
			cnt_un, _ := rc_un.column[i64]('cnt')!.at(0)!
			cnt_opt, _ := rc_opt.column[i64]('cnt')!.at(0)!
			int_out = cnt_opt
			bool_out = cnt_un == cnt_opt

			// (b) Fused filter(id != 0) -> filter(10 / id >= 2)
			mut pf := query.scan_batch(&b, d_exec_plan_cfg(.ieee_754))!
			defer {
				pf.destroy()
			}
			mut nz := query.ne('id', query.scalar_i64(0))!
			defer {
				nz.destroy()
			}
			mut eb := query.new_expr_builder(query.ExprBuilderConfig{
				max_nodes: 16
				max_depth: 16
			})!
			defer {
				eb.destroy()
			}
			ten := eb.lit_i64(10)!
			cid := eb.col('id')!
			div_id := eb.div(ten, cid)!
			two := eb.lit_i64(2)!
			ge_id := eb.ge(div_id, two)!
			mut f_div := eb.build(ge_id)!
			defer {
				f_div.destroy()
			}
			pf.filter(&nz)!
			pf.filter(&f_div)!
			mut pf_opt := query.optimize(&pf, d_exec_opt_cfg())!
			defer {
				pf_opt.destroy()
			}
			mut rf_un := pf.collect(mut bg, d_exec_cfg(4))!
			mut rf_opt := pf_opt.collect(mut bg, d_exec_cfg(4))!
			defer {
				rf_un.destroy()
				rf_opt.destroy()
			}
			int_sec = i64(rf_opt.row_count())
			col_opt := rf_opt.column[i64]('id')!
			items_out = []json2.Any{cap: col_opt.len()}
			for i := 0; i < col_opt.len(); i++ {
				v, _ := col_opt.at(i)!
				items_out << json2.Any(v)
			}

			// LEFT OUTER JOIN + LIMIT barrier equivalence
			mut pl := query.scan_batch(&b, d_exec_plan_cfg(.ieee_754))!
			mut pr := query.scan_batch(&b, d_exec_plan_cfg(.ieee_754))!
			defer {
				pl.destroy()
				pr.destroy()
			}
			on_cols := ['id']
			defer {
				unsafe { on_cols.free() }
			}
			pl.join(&pr, query.JoinConfig{
				kind:         .left_outer
				on_left:      on_cols
				on_right:     on_cols
				null_match:   .sql_null_ne_null
				left_prefix:  'l_'
				right_prefix: 'r_'
			})!
			pl.limit(0, 2)!
			mut pl_opt := query.optimize(&pl, d_exec_opt_cfg())!
			defer {
				pl_opt.destroy()
			}
			mut rl_un := pl.collect(mut bg, d_exec_cfg(4))!
			mut rl_opt := pl_opt.collect(mut bg, d_exec_cfg(4))!
			defer {
				rl_un.destroy()
				rl_opt.destroy()
			}
			bool_sec = rf_un.row_count() == rf_opt.row_count() && rl_un.row_count() == rl_opt.row_count()
		}
		'hash_aggregate_null_signed_zero' {
			samples := d_exec_when_int_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			mut s := d_exec_make_kv_schema()!
			defer {
				s.destroy()
			}
			mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   8
				nan_policy: .allow_nan
			})!
			defer {
				bb.destroy()
			}
			keys := [1, 1, 2, -1, -1, 1]
			defer {
				unsafe { keys.free() }
			}
			for i, v in samples {
				if keys[i] < 0 {
					bb.append_null(0)!
				} else {
					bb.append_i64(0, i64(keys[i]))!
				}
				bb.append_i64(1, i64(v))!
			}
			mut b := bb.finish()!
			defer {
				b.destroy()
			}

			mut p := query.scan_batch(&b, d_exec_plan_cfg(.ieee_754))!
			defer {
				p.destroy()
			}
			gkeys := ['k']
			gaggs := [
				query.AggSpec{
					kind:        .count_all
					output_name: 'cnt'
				},
				query.AggSpec{
					kind:        .sum
					input_col:   'v'
					output_name: 'total'
				},
			]
			skeys := [
				query.SortKey{
					column:    'k'
					direction: .asc
					nulls:     .nulls_first
				},
			]
			defer {
				unsafe {
					gkeys.free()
					gaggs.free()
					skeys.free()
				}
			}
			p.group_by(gkeys, gaggs)!
			p.sort(skeys)!
			mut res := p.collect(mut bg, d_exec_cfg(8))!
			defer {
				res.destroy()
			}
			int_out = i64(res.row_count())
			kc := res.column[i64]('k')!
			cc := res.column[i64]('cnt')!
			tc := res.column[i64]('total')!
			mut parts := []string{cap: res.row_count()}
			defer {
				unsafe { parts.free() }
			}
			for i := 0; i < res.row_count(); i++ {
				kv, kvalid := kc.at(i)!
				cv, _ := cc.at(i)!
				tv, _ := tc.at(i)!
				if !kvalid {
					int_sec = tv
					parts << 'NULL:${cv}:${tv}'
				} else {
					parts << '${kv}:${cv}:${tv}'
				}
			}
			text_out = parts.join(',')

			// Signed-zero float keys [-0.0, +0.0] -> 1 group
			mut sfk := d_exec_make_fk_schema()!
			defer {
				sfk.destroy()
			}
			mut bbf := columnar.new_batch_builder(&sfk, columnar.BatchConfig{
				max_rows:   4
				nan_policy: .allow_nan
			})!
			defer {
				bbf.destroy()
			}
			bbf.append_f64(0, -0.0)!
			bbf.append_i64(1, 5)!
			bbf.append_f64(0, 0.0)!
			bbf.append_i64(1, 7)!
			mut bf := bbf.finish()!
			defer {
				bf.destroy()
			}
			mut pf := query.scan_batch(&bf, d_exec_plan_cfg(.ieee_754))!
			defer {
				pf.destroy()
			}
			fkeys := ['fk']
			faggs := [
				query.AggSpec{
					kind:        .count_all
					output_name: 'cnt'
				},
			]
			defer {
				unsafe {
					fkeys.free()
					faggs.free()
				}
			}
			pf.group_by(fkeys, faggs)!
			mut rf := pf.collect(mut bg, d_exec_cfg(4))!
			defer {
				rf.destroy()
			}
			int_ter = i64(rf.row_count())

			// Global empty COUNT(*) = 0 vs keyed empty = 0 rows
			mut empty_bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   2
				nan_policy: .allow_nan
			})!
			defer {
				empty_bb.destroy()
			}
			mut empty_b := empty_bb.finish()!
			defer {
				empty_b.destroy()
			}
			mut pe_glob := query.scan_batch(&empty_b, d_exec_plan_cfg(.ieee_754))!
			mut pe_key := query.scan_batch(&empty_b, d_exec_plan_cfg(.ieee_754))!
			defer {
				pe_glob.destroy()
				pe_key.destroy()
			}
			no_keys := []string{}
			defer {
				unsafe { no_keys.free() }
			}
			pe_glob.group_by(no_keys, faggs)!
			pe_key.group_by(gkeys, faggs)!
			mut re_glob := pe_glob.collect(mut bg, d_exec_cfg(4))!
			mut re_key := pe_key.collect(mut bg, d_exec_cfg(4))!
			defer {
				re_glob.destroy()
				re_key.destroy()
			}
			eg_cnt, _ := re_glob.column[i64]('cnt')!.at(0)!
			bool_out = re_glob.row_count() == 1 && eg_cnt == 0 && re_key.row_count() == 0
		}
		'agg_state_associative' {
			samples := d_exec_when_int_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			mut s1 := query.new_agg_state(.sum, .i64_t, .ieee_754, .checked_error)!
			mut s2 := query.new_agg_state(.sum, .i64_t, .ieee_754, .checked_error)!
			mut s3 := query.new_agg_state(.sum, .i64_t, .ieee_754, .checked_error)!
			defer {
				s1.destroy()
				s2.destroy()
				s3.destroy()
			}
			s1.update_i64(i64(samples[0]))!
			s1.update_i64(i64(samples[1]))!
			s2.update_i64(i64(samples[2]))!
			s2.update_i64(i64(samples[3]))!
			s3.update_i64(i64(samples[4]))!
			s3.update_i64(i64(samples[5]))!
			mut s12 := s1.merge(&s2)!
			mut s123 := s12.merge(&s3)!
			defer {
				s12.destroy()
				s123.destroy()
			}
			mut sum_sc := s123.finalize()!
			int_out = sum_sc.as_i64()!
			sum_sc.destroy()

			mut a1 := query.new_agg_state(.avg, .i64_t, .ieee_754, .checked_error)!
			mut a2 := query.new_agg_state(.avg, .i64_t, .ieee_754, .checked_error)!
			mut a3 := query.new_agg_state(.avg, .i64_t, .ieee_754, .checked_error)!
			defer {
				a1.destroy()
				a2.destroy()
				a3.destroy()
			}
			a1.update_i64(i64(samples[0]))!
			a1.update_i64(i64(samples[1]))!
			a2.update_i64(i64(samples[2]))!
			a2.update_i64(i64(samples[3]))!
			a3.update_i64(i64(samples[4]))!
			a3.update_i64(i64(samples[5]))!
			mut a12 := a1.merge(&a2)!
			mut a123 := a12.merge(&a3)!
			defer {
				a12.destroy()
				a123.destroy()
			}
			mut avg_sc := a123.finalize()!
			int_sec = i64(avg_sc.as_f64()!)
			avg_sc.destroy()

			// Extreme i64: [max_i64], [1], [-1] in both parenthesizations
			mut e1 := query.new_agg_state(.sum, .i64_t, .ieee_754, .checked_error)!
			mut e2 := query.new_agg_state(.sum, .i64_t, .ieee_754, .checked_error)!
			mut e3 := query.new_agg_state(.sum, .i64_t, .ieee_754, .checked_error)!
			defer {
				e1.destroy()
				e2.destroy()
				e3.destroy()
			}
			e1.update_i64(max_i64)!
			e2.update_i64(1)!
			e3.update_i64(-1)!
			mut e12 := e1.merge(&e2)!
			mut e123 := e12.merge(&e3)!
			mut e23 := e2.merge(&e3)!
			mut e1_23 := e1.merge(&e23)!
			defer {
				e12.destroy()
				e123.destroy()
				e23.destroy()
				e1_23.destroy()
			}
			mut sc_l := e123.finalize()!
			mut sc_r := e1_23.finalize()!
			bool_out = sc_l.as_i64()! == max_i64 && sc_r.as_i64()! == max_i64
			sc_l.destroy()
			sc_r.destroy()

			mut vs := query.new_agg_state(.variance_sample, .f64_t, .ieee_754, .checked_error)!
			mut vp := query.new_agg_state(.variance_pop, .f64_t, .ieee_754, .checked_error)!
			defer {
				vs.destroy()
				vp.destroy()
			}
			vs.update_f64(42.0)!
			vp.update_f64(42.0)!
			mut sc_vs := vs.finalize()!
			mut sc_vp := vp.finalize()!
			bool_sec = sc_vs.is_null() && sc_vp.as_f64()! == 0.0
			sc_vs.destroy()
			sc_vp.destroy()
		}
		'hash_join_kinds_nulls' {
			mut sl := d_exec_make_id_schema(.optional)!
			mut sr := d_exec_make_kv_schema()!
			defer {
				sl.destroy()
				sr.destroy()
			}
			mut bbl := columnar.new_batch_builder(&sl, columnar.BatchConfig{
				max_rows:   4
				nan_policy: .allow_nan
			})!
			defer {
				bbl.destroy()
			}
			bbl.append_i64(0, 1)!
			bbl.append_i64(0, 1)!
			bbl.append_i64(0, 2)!
			bbl.append_null(0)!
			mut bl := bbl.finish()!
			defer {
				bl.destroy()
			}

			mut bbr := columnar.new_batch_builder(&sr, columnar.BatchConfig{
				max_rows:   4
				nan_policy: .allow_nan
			})!
			defer {
				bbr.destroy()
			}
			bbr.append_i64(0, 1)!
			bbr.append_i64(1, 10)!
			bbr.append_i64(0, 1)!
			bbr.append_i64(1, 11)!
			bbr.append_i64(0, 3)!
			bbr.append_i64(1, 12)!
			bbr.append_null(0)!
			bbr.append_i64(1, 13)!
			mut br := bbr.finish()!
			defer {
				br.destroy()
			}

			on_l := ['id']
			on_r := ['k']
			kinds := [
				query.JoinKind.inner,
				query.JoinKind.left_outer,
				query.JoinKind.right_outer,
				query.JoinKind.full_outer,
				query.JoinKind.left_semi,
				query.JoinKind.left_anti,
			]
			defer {
				unsafe {
					on_l.free()
					on_r.free()
					kinds.free()
				}
			}
			sem := query.PlanSemantics{
				nan_policy:      .ieee_754
				overflow_policy: .checked_error
			}
			ecfg := d_exec_cfg(8)
			items_out = []json2.Any{cap: kinds.len}
			for jk in kinds {
				mut jr := query.hash_join_batches(mut bg, &bl, &br, query.JoinConfig{
					kind:         jk
					on_left:      on_l
					on_right:     on_r
					null_match:   .sql_null_ne_null
					left_prefix:  'l_'
					right_prefix: 'r_'
				}, sem, ecfg)!
				items_out << json2.Any(i64(jr.row_count()))
				if jk == .inner {
					lc := jr.column[i64]('l_id')!
					rc := jr.column[i64]('r_v')!
					mut pairs := []string{cap: jr.row_count()}
					for i := 0; i < jr.row_count(); i++ {
						lv, _ := lc.at(i)!
						rv, _ := rc.at(i)!
						pairs << '${lv}-${rv}'
					}
					text_out = pairs.join(',')
					unsafe { pairs.free() }
				}
				jr.destroy()
			}

			mut j_null := query.hash_join_batches(mut bg, &bl, &br, query.JoinConfig{
				kind:         .inner
				on_left:      on_l
				on_right:     on_r
				null_match:   .null_equals_null
				left_prefix:  'l_'
				right_prefix: 'r_'
			}, sem, ecfg)!
			defer {
				j_null.destroy()
			}
			int_out = i64(j_null.row_count())
			bool_out = int_out == 5
		}
		'spill_forbid_and_cap' {
			lim := u64(ctx.when_int(case_id, 'int_limit')!)
			mut s := d_exec_make_id_schema(.required)!
			defer {
				s.destroy()
			}
			vals := [1, 2, 3, 4, 5, 6]
			defer {
				unsafe { vals.free() }
			}
			mut b := d_exec_build_i64_batch(&s, vals)!
			defer {
				b.destroy()
			}
			on_cols := ['id']
			defer {
				unsafe { on_cols.free() }
			}
			jcfg := query.JoinConfig{
				kind:         .inner
				on_left:      on_cols
				on_right:     on_cols
				null_match:   .sql_null_ne_null
				left_prefix:  'l_'
				right_prefix: 'r_'
			}
			sem := query.PlanSemantics{
				nan_policy:      .ieee_754
				overflow_policy: .checked_error
			}
			if mut r1 := query.hash_join_batches(mut bg, &b, &b, jcfg, sem, query.ExecConfig{
				batch_size:          4
				memory_budget_bytes: lim
				spill_policy:        .forbid_spill
				hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
			})
			{
				r1.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}

			if mut r2 := query.hash_join_batches(mut bg, &b, &b, jcfg, sem, query.ExecConfig{
				batch_size:          4
				memory_budget_bytes: lim
				spill_policy:        .spill_memory_codec
				max_spill_bytes:     32
				hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
			})
			{
				r2.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'spill_codec_dir_corrupt' {
			flip_off := int(ctx.when_int(case_id, 'int_arg')!)
			spill_dir := '.build/drift_spill_exec'
			if os.exists(spill_dir) {
				os.rmdir_all(spill_dir) or { errors.destroy_error(err) }
			}
			os.mkdir_all(spill_dir)!
			defer {
				if os.exists(spill_dir) {
					os.rmdir_all(spill_dir) or { errors.destroy_error(err) }
				}
			}

			mut s := d_exec_make_id_schema(.required)!
			defer {
				s.destroy()
			}
			vals := [1, 1, 2, 2, 3, 3]
			defer {
				unsafe { vals.free() }
			}
			mut b := d_exec_build_i64_batch(&s, vals)!
			defer {
				b.destroy()
			}
			on_cols := ['id']
			defer {
				unsafe { on_cols.free() }
			}
			jcfg := query.JoinConfig{
				kind:         .inner
				on_left:      on_cols
				on_right:     on_cols
				null_match:   .sql_null_ne_null
				left_prefix:  'l_'
				right_prefix: 'r_'
			}
			sem := query.PlanSemantics{
				nan_policy:      .ieee_754
				overflow_policy: .checked_error
			}
			mut r_mem := query.hash_join_batches(mut bg, &b, &b, jcfg, sem, d_exec_cfg(4))!
			mut r_codec := query.hash_join_batches(mut bg, &b, &b, jcfg, sem, query.ExecConfig{
				batch_size:          4
				memory_budget_bytes: 256
				spill_policy:        .spill_memory_codec
				max_spill_bytes:     1 << 20
				hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
			})!
			mut r_dir := query.hash_join_batches(mut bg, &b, &b, jcfg, sem, query.ExecConfig{
				batch_size:          4
				memory_budget_bytes: 256
				spill_policy:        .spill_to_dir
				spill_dir:           spill_dir
				max_spill_bytes:     1 << 20
				hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
			})!
			defer {
				r_mem.destroy()
				r_codec.destroy()
				r_dir.destroy()
			}
			int_out = i64(r_dir.row_count())
			bool_out = r_codec.row_count() == r_mem.row_count() && r_dir.row_count() == r_mem.row_count()
			rem := os.ls(spill_dir)!
			bool_sec = rem.len == 0
			unsafe { rem.free() }

			mut frame := query.encode_batch_frame(&b, 1 << 20)!
			defer {
				unsafe { frame.free() }
			}
			mut corrupt_flip := frame.clone()
			defer {
				unsafe { corrupt_flip.free() }
			}
			corrupt_flip[flip_off] ^= 0x01
			if mut b_flip := query.decode_batch_frame(corrupt_flip, 1 << 20, .allow_nan) {
				b_flip.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			mut corrupt_tail := []u8{cap: frame.len + 4}
			defer {
				unsafe { corrupt_tail.free() }
			}
			corrupt_tail << frame
			corrupt_tail << u8(0xaa)
			corrupt_tail << u8(0xbb)
			if mut b_tail := query.decode_batch_frame(corrupt_tail, 1 << 20, .allow_nan) {
				b_tail.destroy()
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'flow_channel_bridge' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			samples := d_exec_when_int_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			mut s := d_exec_make_id_schema(.required)!
			defer {
				s.destroy()
			}
			mut b := d_exec_build_i64_batch(&s, samples)!
			defer {
				b.destroy()
			}
			mut p1 := query.scan_batch(&b, d_exec_plan_cfg(.ieee_754))!
			defer {
				p1.destroy()
			}

			// (a) .close_on_finish -> ChannelBatchSource -> second Plan
			mut ch1 := flow.new_channel[columnar.Batch](flow.ChannelConfig{
				capacity:     4
				backpressure: .fail_fast
			})!
			defer {
				_ = query.drain_and_destroy_channel(mut ch1)
			}
			_ = query.execute_to_channel(mut bg, &p1, d_exec_cfg(lim), mut ch1, .close_on_finish)!
			mut src := query.new_channel_batch_source(&ch1)!
			defer {
				src.destroy()
			}
			mut p2 := query.scan_source(&s, src.as_source_ref()!, d_exec_plan_cfg(.ieee_754))!
			defer {
				p2.destroy()
			}
			mut res := p2.collect(mut bg, d_exec_cfg(lim))!
			defer {
				res.destroy()
			}
			int_out = i64(res.row_count())
			rc := res.column[i64]('id')!
			items_out = []json2.Any{cap: rc.len()}
			for i := 0; i < rc.len(); i++ {
				v, _ := rc.at(i)!
				items_out << json2.Any(v)
			}

			// (b) .drop_oldest on cap-2 channel evicts 1 batch
			mut ch_old := flow.new_channel[columnar.Batch](flow.ChannelConfig{
				capacity:     2
				backpressure: .drop_oldest
			})!
			_ = query.execute_to_channel(mut bg, &p1, d_exec_cfg(lim), mut ch_old, .close_on_finish)!
			int_sec = i64(ch_old.stats().dropped_oldest)
			_ = query.drain_and_destroy_channel(mut ch_old)

			// (c) .drop_newest on cap-2 channel drops 1 batch
			mut ch_new := flow.new_channel[columnar.Batch](flow.ChannelConfig{
				capacity:     2
				backpressure: .drop_newest
			})!
			_ = query.execute_to_channel(mut bg, &p1, d_exec_cfg(lim), mut ch_new, .close_on_finish)!
			st_new := ch_new.stats()
			int_ter = i64(st_new.dropped_newest)
			drained_new := query.drain_and_destroy_channel(mut ch_new)
			bool_out = drained_new == 2

			// (d) .fail_fast on full cap-2 channel returns error and destroys unsent batch
			mut ch_ff := flow.new_channel[columnar.Batch](flow.ChannelConfig{
				capacity:     2
				backpressure: .fail_fast
			})!
			mut ff_failed := false
			if _ := query.execute_to_channel(mut bg, &p1, d_exec_cfg(lim), mut ch_ff,
				.leave_open)
			{
			} else {
				ff_failed = true
				errors.destroy_error(err)
			}
			drained_ff := query.drain_and_destroy_channel(mut ch_ff)
			bool_sec = ff_failed && drained_ff == 2
		}
		'external_engine_arrow' {
			samples := d_exec_when_int_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			mut s := d_exec_make_id_schema(.required)!
			defer {
				s.destroy()
			}
			mut b := d_exec_build_i64_batch(&s, samples)!
			defer {
				b.destroy()
			}
			mut p := query.scan_batch(&b, d_exec_plan_cfg(.ieee_754))!
			defer {
				p.destroy()
			}
			mut pred := query.gt('id', query.scalar_i64(20))!
			defer {
				pred.destroy()
			}
			p.filter(&pred)!

			icfg := columnar.ArrowImportConfig{
				policy:        .zero_copy_adopt
				nan_policy:    .allow_nan
				max_rows:      16
				max_bytes:     4096
				schema_limits: schema.SchemaLimits{
					max_fields:     8
					max_name_bytes: 32
				}
			}
			eng := query.new_external_engine_ref('duck', query.EngineCapabilities{
				supports_filter: true
			}, .explicit_external_engine, d_exec_mock_arrow_engine, unsafe { nil })!
			mut res := query.execute_with_engine(mut bg, &p, eng, icfg)!
			defer {
				res.destroy()
			}
			int_out = i64(res.row_count())
			bool_out = res.is_valid()
			rc := res.column[i64]('id')!
			items_out = []json2.Any{cap: rc.len()}
			for i := 0; i < rc.len(); i++ {
				v, _ := rc.at(i)!
				items_out << json2.Any(v)
			}

			// Unsupported Join fails err_unsupported (72018)
			mut pj := query.scan_batch(&b, d_exec_plan_cfg(.ieee_754))!
			defer {
				pj.destroy()
			}
			on_cols := ['id']
			defer {
				unsafe { on_cols.free() }
			}
			pj.join(&p, query.JoinConfig{
				kind:         .inner
				on_left:      on_cols
				on_right:     on_cols
				null_match:   .sql_null_ne_null
				left_prefix:  'l_'
				right_prefix: 'r_'
			})!
			if mut rj := query.execute_with_engine(mut bg, &pj, eng, icfg) {
				rj.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			// Wrong schema fails err_schema_mismatch (72020)
			eng_bad := query.new_external_engine_ref('duck_bad', query.EngineCapabilities{
				supports_filter: true
			}, .explicit_external_engine, d_exec_mock_arrow_engine, voidptr(&b))!
			if mut rb := query.execute_with_engine(mut bg, &p, eng_bad, icfg) {
				rb.destroy()
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'pull_cursor_lazy_and_blocking' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			mut s := d_exec_make_id_schema(.required)!
			defer {
				s.destroy()
			}
			// 1) 1000 x 256 source + LIMIT 5 -> 1 pull + 1 close.
			mut st1 := DExecPullSrc{
				sch:       d_exec_make_id_schema(.required)!
				total:     1000
				batch_len: 256
			}
			defer {
				st1.sch.destroy()
			}
			mut p1 := query.scan_schema(&s, d_exec_plan_cfg(.ieee_754))!
			defer {
				p1.destroy()
			}
			p1.limit(0, lim)!
			src1 := query.new_source_ref(d_exec_pull_cb, d_exec_close_cb, voidptr(&st1))!
			mut c1 := p1.open_pull(mut bg, src1, d_exec_cfg(256))!
			defer {
				c1.destroy()
			}
			items_out = []json2.Any{cap: lim}
			for {
				mut pb := c1.next(mut bg)!
				if !pb.has_batch {
					break
				}
				iv := pb.batch.column[i64]('id')!
				for r in 0 .. pb.batch.row_count() {
					v, _ := iv.at(r)!
					items_out << json2.Any(v)
				}
				pb.batch.destroy()
			}
			c1.destroy()
			int_out = i64(st1.pulled)
			bool_out = st1.closed == 1 && items_out.len == lim

			// 2) LIMIT 0 -> 0 pulls + 1 close.
			mut st0 := DExecPullSrc{
				sch:       d_exec_make_id_schema(.required)!
				total:     50
				batch_len: 64
			}
			defer {
				st0.sch.destroy()
			}
			mut p0 := query.scan_schema(&s, d_exec_plan_cfg(.ieee_754))!
			defer {
				p0.destroy()
			}
			p0.limit(0, 0)!
			src0 := query.new_source_ref(d_exec_pull_cb, d_exec_close_cb, voidptr(&st0))!
			mut c0 := p0.open_pull(mut bg, src0, d_exec_cfg(64))!
			pb0 := c0.next(mut bg)!
			c0.destroy()
			int_sec = i64(st0.pulled)
			bool_sec = !pb0.has_batch && st0.closed == 1

			// 3) Blocking Sort -> err_blocking_plan (72021) with 0 pulls.
			mut st_blk := DExecPullSrc{
				sch:       d_exec_make_id_schema(.required)!
				total:     10
				batch_len: 16
			}
			defer {
				st_blk.sch.destroy()
			}
			mut pb_plan := query.scan_schema(&s, d_exec_plan_cfg(.ieee_754))!
			defer {
				pb_plan.destroy()
			}
			sk := [query.SortKey{ column: 'id', direction: .asc, nulls: .nulls_last }]
			defer {
				unsafe { sk.free() }
			}
			pb_plan.sort(sk)!
			src_blk := query.new_source_ref(d_exec_pull_cb, d_exec_close_cb, voidptr(&st_blk))!
			if mut cb_blk := pb_plan.open_pull(mut bg, src_blk, d_exec_cfg(16)) {
				cb_blk.destroy()
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			bool_sec = bool_sec && st_blk.pulled == 0
		}
		'filter_bitmask_three_valued_precedence' {
			// 9-row table over all (a, b) in {F, T, NULL}^2: NOT(a AND b) keeps [0, 1, 2, 3, 6].
			fields := [
				schema.FieldSpec{ id: 1, name: 'id', kind: .i64_t, requirement: .required },
				schema.FieldSpec{ id: 2, name: 'a', kind: .bool_t, requirement: .optional },
				schema.FieldSpec{ id: 3, name: 'b', kind: .bool_t, requirement: .optional },
			]
			defer {
				unsafe { fields.free() }
			}
			mut s := schema.new_schema('d_ac50', schema.SchemaVersion{ major: 1 }, fields,
				schema.SchemaLimits{ max_fields: 8, max_name_bytes: 16 })!
			defer {
				s.destroy()
			}
			mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   9
				nan_policy: .allow_nan
			})!
			defer {
				bb.destroy()
			}
			mut rid := i64(0)
			for av in 0 .. 3 {
				for bv in 0 .. 3 {
					bb.append_i64(0, rid)!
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
					rid++
				}
			}
			mut b := bb.finish()!
			defer {
				b.destroy()
			}
			mut eb := query.new_expr_builder(query.ExprBuilderConfig{ max_nodes: 16, max_depth: 8 })!
			defer {
				eb.destroy()
			}
			ca := eb.col('a')!
			cb := eb.col('b')!
			ab := eb.and(ca, cb)!
			nab := eb.not(ab)!
			mut pred := eb.build(nab)!
			defer {
				pred.destroy()
			}
			mut p := query.scan_batch(&b, d_exec_plan_cfg(.ieee_754))!
			defer {
				p.destroy()
			}
			p.filter(&pred)!
			proj := ['id']
			defer {
				unsafe { (&array(&proj)).free() }
			}
			p.project(proj)!
			mut res := p.collect(mut bg, d_exec_cfg(9))!
			defer {
				res.destroy()
			}
			int_out = i64(res.row_count())
			iv := res.column[i64]('id')!
			items_out = []json2.Any{cap: res.row_count()}
			for r in 0 .. res.row_count() {
				v, _ := iv.at(r)!
				items_out << json2.Any(v)
			}
			// Compare against scalar eval_expr oracle.
			mut sc := query.eval_expr(&pred, &b, query.PlanSemantics{
				nan_policy:      .ieee_754
				overflow_policy: .checked_error
			})!
			defer {
				sc.destroy()
			}
			sbv := sc.bool_column_at(0)!
			mut sc_cnt := 0
			for r in 0 .. 9 {
				v, valid := sbv.at(r)!
				if valid && v {
					sc_cnt++
				}
			}
			bool_out = sc_cnt == res.row_count()

			// Short-circuit + first-error precedence across rows.
			efields := [
				schema.FieldSpec{ id: 1, name: 'k', kind: .bool_t, requirement: .optional },
				schema.FieldSpec{ id: 2, name: 'x', kind: .i64_t, requirement: .required },
				schema.FieldSpec{ id: 3, name: 'z', kind: .i64_t, requirement: .required },
			]
			defer {
				unsafe { efields.free() }
			}
			mut es := schema.new_schema('d_ac50_e', schema.SchemaVersion{ major: 1 }, efields,
				schema.SchemaLimits{ max_fields: 8, max_name_bytes: 16 })!
			defer {
				es.destroy()
			}
			mut eb2 := query.new_expr_builder(query.ExprBuilderConfig{ max_nodes: 32, max_depth: 8 })!
			defer {
				eb2.destroy()
			}
			ek := eb2.col('k')!
			ex := eb2.col('x')!
			ez := eb2.col('z')!
			c10 := eb2.lit_i64(10)!
			c1 := eb2.lit_i64(1)!
			c0 := eb2.lit_i64(0)!
			div_gt := eb2.gt(eb2.div(c10, ex)!, c0)!
			add_gt := eb2.gt(eb2.add(ez, c1)!, c0)!
			mut e_sc := eb2.build(eb2.and(ek, div_gt)!)!
			mut e_pr := eb2.build(eb2.and(add_gt, div_gt)!)!
			defer {
				e_sc.destroy()
				e_pr.destroy()
			}

			// FALSE AND (10/0 > 0) short-circuits cleanly.
			mut bb_sc := columnar.new_batch_builder(&es, columnar.BatchConfig{
				max_rows:   2
				nan_policy: .allow_nan
			})!
			defer {
				bb_sc.destroy()
			}
			bb_sc.append_bool(0, false)!
			bb_sc.append_i64(1, 0)!
			bb_sc.append_i64(2, 1)!
			mut b_sc := bb_sc.finish()!
			defer {
				b_sc.destroy()
			}
			mut p_sc := query.scan_batch(&b_sc, d_exec_plan_cfg(.ieee_754))!
			defer {
				p_sc.destroy()
			}
			p_sc.filter(&e_sc)!
			mut r_sc := p_sc.collect(mut bg, d_exec_cfg(4))!
			bool_sec = r_sc.row_count() == 0
			r_sc.destroy()

			// Precedence order 1: row 0 div-by-zero, row 1 overflow -> 72009.
			mut bb_p1 := columnar.new_batch_builder(&es, columnar.BatchConfig{
				max_rows:   2
				nan_policy: .allow_nan
			})!
			defer {
				bb_p1.destroy()
			}
			bb_p1.append_bool(0, true)!
			bb_p1.append_i64(1, 0)!
			bb_p1.append_i64(2, 5)!
			bb_p1.append_bool(0, true)!
			bb_p1.append_i64(1, 2)!
			bb_p1.append_i64(2, max_i64)!
			mut b_p1 := bb_p1.finish()!
			defer {
				b_p1.destroy()
			}
			mut p_p1 := query.scan_batch(&b_p1, d_exec_plan_cfg(.ieee_754))!
			defer {
				p_p1.destroy()
			}
			p_p1.filter(&e_pr)!
			if mut out1 := p_p1.collect(mut bg, d_exec_cfg(4)) {
				out1.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			// Precedence order 2: row 0 overflow, row 1 div-by-zero -> 72008.
			mut bb_p2 := columnar.new_batch_builder(&es, columnar.BatchConfig{
				max_rows:   2
				nan_policy: .allow_nan
			})!
			defer {
				bb_p2.destroy()
			}
			bb_p2.append_bool(0, true)!
			bb_p2.append_i64(1, 2)!
			bb_p2.append_i64(2, max_i64)!
			bb_p2.append_bool(0, true)!
			bb_p2.append_i64(1, 0)!
			bb_p2.append_i64(2, 5)!
			mut b_p2 := bb_p2.finish()!
			defer {
				b_p2.destroy()
			}
			mut p_p2 := query.scan_batch(&b_p2, d_exec_plan_cfg(.ieee_754))!
			defer {
				p_p2.destroy()
			}
			p_p2.filter(&e_pr)!
			if mut out2 := p_p2.collect(mut bg, d_exec_cfg(4)) {
				out2.destroy()
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'topn_stable_heap_parity' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			fields := [
				schema.FieldSpec{ id: 1, name: 'id', kind: .i64_t, requirement: .required },
				schema.FieldSpec{ id: 2, name: 'k1', kind: .i64_t, requirement: .optional },
				schema.FieldSpec{ id: 3, name: 'other_f', kind: .f64_t, requirement: .optional },
			]
			defer {
				unsafe { fields.free() }
			}
			mut s := schema.new_schema('d_ac51', schema.SchemaVersion{ major: 1 }, fields,
				schema.SchemaLimits{ max_fields: 8, max_name_bytes: 16 })!
			defer {
				s.destroy()
			}
			// Batch 0: ids 0..4, k1 = [2, NULL, 1, 2, 1]
			mut bb0 := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   5
				nan_policy: .allow_nan
			})!
			defer {
				bb0.destroy()
			}
			bb0.append_i64(0, 0)!
			bb0.append_i64(1, 2)!
			bb0.append_f64(2, 1.0)!
			bb0.append_i64(0, 1)!
			bb0.append_null(1)!
			bb0.append_f64(2, 2.0)!
			bb0.append_i64(0, 2)!
			bb0.append_i64(1, 1)!
			bb0.append_f64(2, 3.0)!
			bb0.append_i64(0, 3)!
			bb0.append_i64(1, 2)!
			bb0.append_f64(2, 4.0)!
			bb0.append_i64(0, 4)!
			bb0.append_i64(1, 1)!
			bb0.append_f64(2, 5.0)!
			mut b0 := bb0.finish()!
			defer {
				b0.destroy()
			}
			// Batch 1: ids 5..9, k1 = [NULL, 1, 2, 0, 1]
			mut bb1 := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   5
				nan_policy: .allow_nan
			})!
			defer {
				bb1.destroy()
			}
			bb1.append_i64(0, 5)!
			bb1.append_null(1)!
			bb1.append_f64(2, 6.0)!
			bb1.append_i64(0, 6)!
			bb1.append_i64(1, 1)!
			bb1.append_f64(2, 7.0)!
			bb1.append_i64(0, 7)!
			bb1.append_i64(1, 2)!
			bb1.append_f64(2, 8.0)!
			bb1.append_i64(0, 8)!
			bb1.append_i64(1, 0)!
			bb1.append_f64(2, 9.0)!
			bb1.append_i64(0, 9)!
			bb1.append_i64(1, 1)!
			bb1.append_f64(2, 10.0)!
			mut b1 := bb1.finish()!
			defer {
				b1.destroy()
			}
			ptrs := [&b0, &b1]
			defer {
				unsafe { ptrs.free() }
			}
			skeys := [
				query.SortKey{ column: 'k1', direction: .asc, nulls: .nulls_last },
			]
			defer {
				unsafe { skeys.free() }
			}
			mut p := query.scan_batches(ptrs, d_exec_plan_cfg(.ieee_754))!
			defer {
				p.destroy()
			}
			p.sort(skeys)!
			p.limit(1, lim)!
			mut opt := query.optimize(&p, query.OptimizerConfig{
				mode:          .enabled
				topn_pushdown: true
			})!
			defer {
				opt.destroy()
			}
			mut full_res := p.collect(mut bg, d_exec_cfg(8))!
			defer {
				full_res.destroy()
			}
			mut topn_res := opt.collect(mut bg, d_exec_cfg(8))!
			defer {
				topn_res.destroy()
			}
			int_out = i64(topn_res.row_count())
			mut eq_all := topn_res.row_count() == full_res.row_count()
			items_out = []json2.Any{cap: topn_res.row_count()}
			for r in 0 .. topn_res.row_count() {
				id1, _ := full_res.column[i64]('id')!.at(r)!
				id2, _ := topn_res.column[i64]('id')!.at(r)!
				if id1 != id2 {
					eq_all = false
				}
				items_out << json2.Any(id2)
			}
			bool_out = eq_all

			// Tight budget on 200-row batch: full sort (>8 KB) fails 72014 while Top-N (<4 KB) succeeds.
			mut bb_big := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   200
				nan_policy: .allow_nan
			})!
			defer {
				bb_big.destroy()
			}
			for r in 0 .. 200 {
				bb_big.append_i64(0, i64(r))!
				bb_big.append_i64(1, i64(200 - r))!
				bb_big.append_f64(2, f64(r))!
			}
			mut b_big := bb_big.finish()!
			defer {
				b_big.destroy()
			}
			mut p_big := query.scan_batch(&b_big, d_exec_plan_cfg(.ieee_754))!
			defer {
				p_big.destroy()
			}
			p_big.sort(skeys)!
			p_big.limit(0, lim)!
			mut opt_big := query.optimize(&p_big, query.OptimizerConfig{
				mode:          .enabled
				topn_pushdown: true
			})!
			defer {
				opt_big.destroy()
			}
			tight := query.ExecConfig{
				batch_size:          8
				memory_budget_bytes: 5120
				spill_policy:        .forbid_spill
				hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
			}
			if mut fr := p_big.collect(mut bg, tight) {
				fr.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut tr := opt_big.collect(mut bg, tight)!
			tight_ok := tr.row_count() == lim
			tr.destroy()

			// .reject_nan parity on excluded non-key float column under LIMIT 0 -> 72010.
			mut bbn := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   2
				nan_policy: .allow_nan
			})!
			defer {
				bbn.destroy()
			}
			bbn.append_i64(0, 1)!
			bbn.append_i64(1, 1)!
			bbn.append_f64(2, 1.0)!
			bbn.append_i64(0, 2)!
			bbn.append_i64(1, 99)!
			bbn.append_f64(2, math.nan())!
			mut bn := bbn.finish()!
			defer {
				bn.destroy()
			}
			mut pn := query.scan_batch(&bn, d_exec_plan_cfg(.reject_nan))!
			defer {
				pn.destroy()
			}
			pn.sort(skeys)!
			pn.limit(0, 0)!
			mut opt_n := query.optimize(&pn, query.OptimizerConfig{
				mode:          .enabled
				topn_pushdown: true
			})!
			defer {
				opt_n.destroy()
			}
			if mut rn := opt_n.collect(mut bg, d_exec_cfg(4)) {
				rn.destroy()
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			bool_sec = tight_ok
		}
		'external_kway_sort_stable_cleanup' {
			budget_lim := u64(ctx.when_int(case_id, 'int_limit')!)
			fields := [
				schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .optional },
				schema.FieldSpec{ id: 2, name: 'ord', kind: .i64_t, requirement: .required },
				schema.FieldSpec{ id: 3, name: 'f', kind: .f64_t, requirement: .optional },
			]
			defer {
				unsafe { fields.free() }
			}
			mut s := schema.new_schema('extsort_d', schema.SchemaVersion{ major: 1 },
				fields, schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })!
			defer {
				s.destroy()
			}
			// 600 rows @ 2048B budget (~45 rows/run -> ~14 runs > fan-in ~4 -> genuine multi-pass k-way merge!).
			n := 600
			mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   n
				nan_policy: .allow_nan
			})!
			defer {
				bb.destroy()
			}
			for i := 0; i < n; i++ {
				if i % 15 == 0 {
					bb.append_null(0)!
				} else {
					bb.append_i64(0, i64((i * 23) % 17) - 8)!
				}
				bb.append_i64(1, i64(i))!
				bb.append_f64(2, f64(i) * 0.5)!
			}
			mut b := bb.finish()!
			defer {
				b.destroy()
			}
			skeys := [
				query.SortKey{ column: 'k', direction: .asc, nulls: .nulls_last },
			]
			defer {
				unsafe { skeys.free() }
			}
			// Reference in-memory sort.
			mut p_ref := query.scan_batch(&b, d_exec_plan_cfg(.ieee_754))!
			defer {
				p_ref.destroy()
			}
			p_ref.sort(skeys)!
			mut ref_res := p_ref.collect(mut bg, query.ExecConfig{
				batch_size:          64
				memory_budget_bytes: 4 << 20
				spill_policy:        .forbid_spill
				hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
			})!
			defer {
				ref_res.destroy()
			}

			// Multi-pass external k-way merge sort under tight 2048B budget into os.temp_dir().
			spill_dir := '${os.temp_dir()}${os.path_separator}qdrift_ac52_${os.getpid()}'
			if os.exists(spill_dir) {
				os.rmdir_all(spill_dir) or { errors.destroy_error(err) }
			}
			os.mkdir_all(spill_dir)!
			defer {
				if os.exists(spill_dir) {
					os.rmdir_all(spill_dir) or { errors.destroy_error(err) }
				}
			}
			mut p_ext := query.scan_batch(&b, d_exec_plan_cfg(.ieee_754))!
			defer {
				p_ext.destroy()
			}
			p_ext.sort(skeys)!
			mut ext_cur := p_ext.execute(mut bg, query.ExecConfig{
				batch_size:          32
				memory_budget_bytes: budget_lim
				spill_policy:        .spill_to_dir
				spill_dir:           spill_dir
				max_spill_bytes:     4 << 20
				hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
			})!
			defer {
				ext_cur.destroy()
			}
			// Raw dataset is ~14.7 KB; multi-pass spill must write > 28 KB (> 1 pass) and stay <= budget_lim!
			st_ext := ext_cur.stats()
			multipass_ok := st_ext.spilled_batches >= 60 && st_ext.spilled_bytes > b.size_bytes() * 2
				&& st_ext.peak_memory_bytes <= budget_lim
			mut stable_ok := true
			mut seen := 0
			ref_ord := ref_res.column[i64]('ord')!
			for {
				mut cb, has := ext_cur.next(mut bg)!
				if !has {
					break
				}
				c_ord := cb.column[i64]('ord')!
				for r := 0; r < cb.row_count(); r++ {
					ov, _ := c_ord.at(r)!
					rv, _ := ref_ord.at(seen)!
					if ov != rv {
						stable_ok = false
					}
					seen++
				}
				cb.destroy()
			}
			int_out = i64(seen)
			rem := os.ls(spill_dir)!
			clean_ok := rem.len == 0 && ext_cur.stats().peak_memory_bytes <= budget_lim
			unsafe { (&array(&rem)).free() }
			bool_out = multipass_ok && stable_ok
			bool_sec = clean_ok

			// forbid_spill -> 72014; max_spill_bytes exceeded -> 72007.
			if mut b1 := p_ext.collect(mut bg, query.ExecConfig{
				batch_size:          32
				memory_budget_bytes: budget_lim
				spill_policy:        .forbid_spill
				hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
			}) {
				b1.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			if mut b2 := p_ext.collect(mut bg, query.ExecConfig{
				batch_size:          32
				memory_budget_bytes: budget_lim
				spill_policy:        .spill_to_dir
				spill_dir:           spill_dir
				max_spill_bytes:     128
				hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
			}) {
				b2.destroy()
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'direct_addressed_int_agg_parity' {
			fields := [
				schema.FieldSpec{ id: 1, name: 'k', kind: .i64_t, requirement: .optional },
				schema.FieldSpec{ id: 2, name: 'v', kind: .i64_t, requirement: .optional },
			]
			defer {
				unsafe { fields.free() }
			}
			mut s := schema.new_schema('da_agg', schema.SchemaVersion{ major: 1 }, fields,
				schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
			defer {
				s.destroy()
			}
			// 1) Dense extreme near min_i64 + NULL group (3 distinct non-null keys + 1 NULL = 4 groups).
			mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   8
				nan_policy: .allow_nan
			})!
			defer {
				bb.destroy()
			}
			bb.append_i64(0, min_i64)!
			bb.append_i64(1, max_i64)!
			bb.append_i64(0, min_i64)!
			bb.append_i64(1, 1)!
			bb.append_i64(0, min_i64)!
			bb.append_i64(1, -1)!
			bb.append_i64(0, min_i64 + 1)!
			bb.append_i64(1, 50)!
			bb.append_i64(0, min_i64 + 4)!
			bb.append_i64(1, 75)!
			bb.append_null(0)!
			bb.append_i64(1, 100)!
			bb.append_null(0)!
			bb.append_i64(1, 200)!
			mut b := bb.finish()!
			defer {
				b.destroy()
			}
			gkeys := ['k']
			gaggs := [
				query.AggSpec{ kind: .sum, input_col: 'v', output_name: 'sv' },
				query.AggSpec{ kind: .avg, input_col: 'v', output_name: 'av' },
			]
			skeys := [
				query.SortKey{ column: 'k', direction: .asc, nulls: .nulls_first },
			]
			defer {
				unsafe {
					(&array(&gkeys)).free()
					gaggs.free()
					skeys.free()
				}
			}
			mut p := query.scan_batch(&b, d_exec_plan_cfg(.ieee_754))!
			defer {
				p.destroy()
			}
			p.group_by(gkeys, gaggs)!
			p.sort(skeys)!
			mut res := p.collect(mut bg, d_exec_cfg(8))!
			defer {
				res.destroy()
			}
			int_out = i64(res.row_count())
			// Row 0 is NULL group -> sum = 300; Row 1 is min_i64 -> 128-bit sum = max_i64.
			sv0, ok0 := res.column[i64]('sv')!.at(0)!
			sv1, ok1 := res.column[i64]('sv')!.at(1)!
			int_ter = sv0
			bool_out = ok0 && ok1 && sv1 == max_i64

			// 2) Full-span min_i64..max_i64 sparse fallback (no signed overflow!) -> 3 groups.
			mut bb2 := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   4
				nan_policy: .allow_nan
			})!
			defer {
				bb2.destroy()
			}
			bb2.append_i64(0, min_i64)!
			bb2.append_i64(1, 10)!
			bb2.append_i64(0, max_i64)!
			bb2.append_i64(1, 20)!
			bb2.append_null(0)!
			bb2.append_i64(1, 30)!
			mut b2 := bb2.finish()!
			defer {
				b2.destroy()
			}
			mut p2 := query.scan_batch(&b2, d_exec_plan_cfg(.ieee_754))!
			defer {
				p2.destroy()
			}
			p2.group_by(gkeys, gaggs)!
			mut r2 := p2.collect(mut bg, d_exec_cfg(8))!
			defer {
				r2.destroy()
			}
			int_sec = i64(r2.row_count())
			bool_sec = r2.row_count() == 3
		}
		'bloom_probe_join_all_kinds' {
			r_cnt := int(ctx.when_int(case_id, 'int_limit')!)
			l_cnt := r_cnt * 2
			mut s := d_exec_make_kv_schema()!
			defer {
				s.destroy()
			}
			mut bbr := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   r_cnt
				nan_policy: .allow_nan
			})!
			mut bbl := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   l_cnt
				nan_policy: .allow_nan
			})!
			defer {
				bbr.destroy()
				bbl.destroy()
			}
			mut rk := []i64{len: r_cnt, cap: r_cnt}
			mut rnull := []bool{len: r_cnt, cap: r_cnt}
			mut rv := []i64{len: r_cnt, cap: r_cnt}
			mut lk := []i64{len: l_cnt, cap: l_cnt}
			mut lnull := []bool{len: l_cnt, cap: l_cnt}
			mut lv := []i64{len: l_cnt, cap: l_cnt}
			defer {
				unsafe {
					rk.free()
					rnull.free()
					rv.free()
					lk.free()
					lnull.free()
					lv.free()
				}
			}
			for i := 0; i < r_cnt; i++ {
				if i % 32 == 0 {
					bbr.append_null(0)!
					rnull[i] = true
				} else {
					kv := i64(i % 20) * 2
					bbr.append_i64(0, kv)!
					rk[i] = kv
				}
				rv[i] = i64(1000 + i)
				bbr.append_i64(1, rv[i])!
			}
			for i := 0; i < l_cnt; i++ {
				if i % 32 == 0 {
					bbl.append_null(0)!
					lnull[i] = true
				} else if i % 10 == 0 {
					kv := i64(i % 20) * 2
					bbl.append_i64(0, kv)!
					lk[i] = kv
				} else {
					kv := i64(i) * 2 + 1
					bbl.append_i64(0, kv)!
					lk[i] = kv
				}
				lv[i] = i64(i)
				bbl.append_i64(1, lv[i])!
			}
			mut rb := bbr.finish()!
			mut lb := bbl.finish()!
			defer {
				rb.destroy()
				lb.destroy()
			}
			on_cols := ['k']
			kinds := [query.JoinKind.inner, .left_outer, .right_outer, .full_outer, .left_semi,
				.left_anti]
			npols := [query.NullMatchPolicy.sql_null_ne_null, .null_equals_null]
			defer {
				unsafe {
					(&array(&on_cols)).free()
					kinds.free()
					npols.free()
				}
			}
			sem := query.PlanSemantics{
				nan_policy:      .ieee_754
				overflow_policy: .checked_error
			}
			mut passed := 0
			mut semi_anti_ok := true
			for jk in kinds {
				for np in npols {
					jcfg := query.JoinConfig{
						kind:         jk
						on_left:      on_cols
						on_right:     on_cols
						null_match:   np
						left_prefix:  'l_'
						right_prefix: 'r_'
					}
					mut jr := query.hash_join_batches(mut bg, &lb, &rb, jcfg, sem,
						query.ExecConfig{
							batch_size:          64
							memory_budget_bytes: 16 << 20
							spill_policy:        .forbid_spill
							hash_seed:           hash.HashSeed{ k0: 11, k1: 22 }
						})!
					exp_fp := d_exec_bruteforce_join_fingerprint(lk, lnull, lv, rk, rnull,
						rv, jk, np)
					got_fp := d_exec_multiset_fingerprint(&jr)!
					if got_fp == exp_fp {
						passed++
					}
					if jk == .left_semi {
						mut janti := query.hash_join_batches(mut bg, &lb, &rb, query.JoinConfig{
							kind:         .left_anti
							on_left:      on_cols
							on_right:     on_cols
							null_match:   np
							left_prefix:  'l_'
							right_prefix: 'r_'
						}, sem, query.ExecConfig{
							batch_size:          64
							memory_budget_bytes: 16 << 20
							spill_policy:        .forbid_spill
							hash_seed:           hash.HashSeed{ k0: 11, k1: 22 }
						})!
						if jr.row_count() + janti.row_count() != lb.row_count() {
							semi_anti_ok = false
						}
						janti.destroy()
					}
					jr.destroy()
				}
			}
			int_out = i64(passed)
			bool_out = passed == 12
			bool_sec = semi_anti_ok
		}
		'adaptive_radix_spill_join_skew' {
			budget_lim := u64(ctx.when_int(case_id, 'int_limit')!)
			mut s := d_exec_make_kv_schema()!
			defer {
				s.destroy()
			}
			spill_dir := '${os.temp_dir()}${os.path_separator}qdrift_ac55_${os.getpid()}'
			if os.exists(spill_dir) {
				os.rmdir_all(spill_dir) or { errors.destroy_error(err) }
			}
			os.mkdir_all(spill_dir)!
			defer {
				if os.exists(spill_dir) {
					os.rmdir_all(spill_dir) or { errors.destroy_error(err) }
				}
			}
			l_n := 360
			r_n := 320
			mut bbl := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   l_n
				nan_policy: .allow_nan
			})!
			mut bbr := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   r_n
				nan_policy: .allow_nan
			})!
			defer {
				bbl.destroy()
				bbr.destroy()
			}
			for i := 0; i < l_n; i++ {
				if i % 23 == 0 {
					bbl.append_null(0)!
				} else if i < 40 {
					bbl.append_i64(0, 7)!
				} else if i < 75 {
					bbl.append_i64(0, 29)!
				} else {
					bbl.append_i64(0, i64(i % 120))!
				}
				bbl.append_i64(1, i64(i))!
			}
			for i := 0; i < r_n; i++ {
				if i % 21 == 0 {
					bbr.append_null(0)!
				} else if i < 30 {
					bbr.append_i64(0, 7)!
				} else if i < 55 {
					bbr.append_i64(0, 29)!
				} else {
					bbr.append_i64(0, i64((i * 3) % 130))!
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
			kinds := [query.JoinKind.inner, .left_outer, .right_outer, .full_outer, .left_semi,
				.left_anti]
			npols := [query.NullMatchPolicy.sql_null_ne_null, .null_equals_null]
			defer {
				unsafe {
					(&array(&on_cols)).free()
					kinds.free()
					npols.free()
				}
			}
			sem := query.PlanSemantics{
				nan_policy:      .ieee_754
				overflow_policy: .checked_error
			}
			mut parity_cnt := 0
			mut saw_spill := false
			for jk in kinds {
				for np in npols {
					jcfg := query.JoinConfig{
						kind:         jk
						on_left:      on_cols
						on_right:     on_cols
						null_match:   np
						left_prefix:  'l_'
						right_prefix: 'r_'
					}
					mut r_in := query.hash_join_batches(mut bg, &lb, &rb, jcfg, sem,
						query.ExecConfig{
							batch_size:          64
							memory_budget_bytes: 16 << 20
							spill_policy:        .forbid_spill
							hash_seed:           hash.HashSeed{ k0: 5, k1: 11 }
						})!
					mut pl := query.scan_batch(&lb, d_exec_plan_cfg(.ieee_754))!
					mut pr := query.scan_batch(&rb, d_exec_plan_cfg(.ieee_754))!
					pl.join(&pr, jcfg)!
					mut sp_cur := pl.execute(mut bg, query.ExecConfig{
						batch_size:          32
						memory_budget_bytes: budget_lim
						spill_policy:        .spill_to_dir
						spill_dir:           spill_dir
						max_spill_bytes:     8 << 20
						hash_seed:           hash.HashSeed{ k0: 5, k1: 11 }
					})!
					if sp_cur.stats().spilled_batches > 0 {
						saw_spill = true
					}
					sp_cur.destroy()
					pr.destroy()
					pl.destroy()

					mut r_sp := query.hash_join_batches(mut bg, &lb, &rb, jcfg, sem,
						query.ExecConfig{
							batch_size:          32
							memory_budget_bytes: budget_lim
							spill_policy:        .spill_to_dir
							spill_dir:           spill_dir
							max_spill_bytes:     8 << 20
							hash_seed:           hash.HashSeed{ k0: 5, k1: 11 }
						})!
					fp_in := d_exec_multiset_fingerprint(&r_in)!
					fp_sp := d_exec_multiset_fingerprint(&r_sp)!
					if r_in.row_count() == r_sp.row_count() && fp_in == fp_sp {
						parity_cnt++
					}
					r_in.destroy()
					r_sp.destroy()
				}
			}
			int_out = i64(parity_cnt)
			bool_out = parity_cnt == 12 && saw_spill

			// Un-splittable heavy-hitter key exceeding budget fails closed with 72014 and 0 leftover files.
			mut bbh := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   200
				nan_policy: .allow_nan
			})!
			defer {
				bbh.destroy()
			}
			for i := 0; i < 200; i++ {
				bbh.append_i64(0, 42)!
				bbh.append_i64(1, i64(i))!
			}
			mut hb := bbh.finish()!
			defer {
				hb.destroy()
			}
			if mut bad := query.hash_join_batches(mut bg, &hb, &hb, query.JoinConfig{
				kind:         .inner
				on_left:      on_cols
				on_right:     on_cols
				null_match:   .sql_null_ne_null
				left_prefix:  'l_'
				right_prefix: 'r_'
			}, sem, query.ExecConfig{
				batch_size:          16
				memory_budget_bytes: 1024
				spill_policy:        .spill_to_dir
				spill_dir:           spill_dir
				max_spill_bytes:     4 << 20
				hash_seed:           hash.HashSeed{ k0: 5, k1: 11 }
			}) {
				bad.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			rem_hh := os.ls(spill_dir)!
			bool_sec = rem_hh.len == 0
			unsafe { (&array(&rem_hh)).free() }
		}
		else {
			return error('unsupported operation: ${op}')
		}
	}

	mut obs_map := map[string]json2.Any{}
	obs_map['ok'] = json2.Any(ok)
	obs_map['error_code'] = json2.Any(err_code)
	obs_map['category'] = json2.Any(category)
	obs_map['int_output'] = json2.Any(int_out)
	obs_map['int_secondary'] = json2.Any(int_sec)
	obs_map['int_tertiary'] = json2.Any(int_ter)
	obs_map['bool_output'] = json2.Any(bool_out)
	obs_map['bool_secondary'] = json2.Any(bool_sec)
	obs_map['text_output'] = json2.Any(text_out)
	obs_map['items'] = json2.Any(items_out)
	obs := json2.Any(obs_map).json_str()
	defer {
		unsafe {
			obs_map.free()
			if items_out.cap > 0 {
				items_out.free()
			}
			obs.free()
			if err_code != '' {
				err_code.free()
			}
			if text_out != '' {
				text_out.free()
			}
		}
	}
	ctx.check_projection(case_id, obs)!
	if !ctx.in_mutation {
		payload := json2.decode[json2.Any](obs)!
		ctx.record_observation_with_writes(case_id, payload, []string{})
	}
}

fn d_exec_multiset_fingerprint(b &columnar.Batch) !u64 {
	// Order-independent exact multiset fingerprint (sum + xor of salted row hashes + count).
	rc := b.row_count()
	cc := b.column_count()
	hb := hash.new_hash_builder(hash.HashSeed{
		k0: u64(0x243f6a8885a308d3)
		k1: u64(0x13198a2e03707344)
	})
	mut sum_h := u64(0)
	mut xor_h := u64(0)
	for r := 0; r < rc; r++ {
		mut rh := hb.hash_u64(u64(cc))
		for ci := 0; ci < cc; ci++ {
			v, valid := b.column_at[i64](ci)!.at(r)!
			cell_h := if valid {
				hb.hash_u64(u64(v) ^ (u64(ci + 1) * u64(0x9e3779b97f4a7c15)))
			} else {
				hb.hash_u64(u64(0xdeadbeef00000000) ^ u64(ci))
			}
			rh = hb.hash_u64(rh ^ cell_h)
		}
		sum_h += rh
		xor_h ^= rh
	}
	return hb.hash_u64(sum_h) ^ hb.hash_u64(xor_h ^ u64(rc))
}

fn d_exec_bruteforce_join_fingerprint(lk []i64, lnull []bool, lv []i64, rk []i64, rnull []bool, rv []i64, jk query.JoinKind, np query.NullMatchPolicy) u64 {
	hb := hash.new_hash_builder(hash.HashSeed{
		k0: u64(0x243f6a8885a308d3)
		k1: u64(0x13198a2e03707344)
	})
	semi_or_anti := jk == .left_semi || jk == .left_anti
	cc := if semi_or_anti { 2 } else { 4 }
	mut r_matched := []bool{len: rk.len, cap: rk.len}
	defer {
		unsafe { r_matched.free() }
	}
	mut sum_h := u64(0)
	mut xor_h := u64(0)
	mut out_rc := 0
	for li := 0; li < lk.len; li++ {
		mut matched := 0
		for ri := 0; ri < rk.len; ri++ {
			is_eq := if lnull[li] || rnull[ri] {
				np == .null_equals_null && lnull[li] && rnull[ri]
			} else {
				lk[li] == rk[ri]
			}
			if !is_eq {
				continue
			}
			matched++
			if jk in [.right_outer, .full_outer] {
				r_matched[ri] = true
			}
			if jk in [.inner, .left_outer, .right_outer, .full_outer] {
				mut rh := hb.hash_u64(u64(cc))
				c0 := if !lnull[li] {
					hb.hash_u64(u64(lk[li]) ^ (u64(1) * u64(0x9e3779b97f4a7c15)))
				} else {
					hb.hash_u64(u64(0xdeadbeef00000000) ^ u64(0))
				}
				rh = hb.hash_u64(rh ^ c0)
				c1 := hb.hash_u64(u64(lv[li]) ^ (u64(2) * u64(0x9e3779b97f4a7c15)))
				rh = hb.hash_u64(rh ^ c1)
				c2 := if !rnull[ri] {
					hb.hash_u64(u64(rk[ri]) ^ (u64(3) * u64(0x9e3779b97f4a7c15)))
				} else {
					hb.hash_u64(u64(0xdeadbeef00000000) ^ u64(2))
				}
				rh = hb.hash_u64(rh ^ c2)
				c3 := hb.hash_u64(u64(rv[ri]) ^ (u64(4) * u64(0x9e3779b97f4a7c15)))
				rh = hb.hash_u64(rh ^ c3)
				sum_h += rh
				xor_h ^= rh
				out_rc++
			} else if jk == .left_semi {
				mut rh := hb.hash_u64(u64(cc))
				c0 := if !lnull[li] {
					hb.hash_u64(u64(lk[li]) ^ (u64(1) * u64(0x9e3779b97f4a7c15)))
				} else {
					hb.hash_u64(u64(0xdeadbeef00000000) ^ u64(0))
				}
				rh = hb.hash_u64(rh ^ c0)
				c1 := hb.hash_u64(u64(lv[li]) ^ (u64(2) * u64(0x9e3779b97f4a7c15)))
				rh = hb.hash_u64(rh ^ c1)
				sum_h += rh
				xor_h ^= rh
				out_rc++
				break
			} else if jk == .left_anti {
				break
			}
		}
		if matched == 0 && jk in [.left_outer, .full_outer, .left_anti] {
			mut rh := hb.hash_u64(u64(cc))
			c0 := if !lnull[li] {
				hb.hash_u64(u64(lk[li]) ^ (u64(1) * u64(0x9e3779b97f4a7c15)))
			} else {
				hb.hash_u64(u64(0xdeadbeef00000000) ^ u64(0))
			}
			rh = hb.hash_u64(rh ^ c0)
			c1 := hb.hash_u64(u64(lv[li]) ^ (u64(2) * u64(0x9e3779b97f4a7c15)))
			rh = hb.hash_u64(rh ^ c1)
			if !semi_or_anti {
				rh = hb.hash_u64(rh ^ hb.hash_u64(u64(0xdeadbeef00000000) ^ u64(2)))
				rh = hb.hash_u64(rh ^ hb.hash_u64(u64(0xdeadbeef00000000) ^ u64(3)))
			}
			sum_h += rh
			xor_h ^= rh
			out_rc++
		}
	}
	if jk in [.right_outer, .full_outer] {
		for ri := 0; ri < rk.len; ri++ {
			if !r_matched[ri] {
				mut rh := hb.hash_u64(u64(cc))
				rh = hb.hash_u64(rh ^ hb.hash_u64(u64(0xdeadbeef00000000) ^ u64(0)))
				rh = hb.hash_u64(rh ^ hb.hash_u64(u64(0xdeadbeef00000000) ^ u64(1)))
				c2 := if !rnull[ri] {
					hb.hash_u64(u64(rk[ri]) ^ (u64(3) * u64(0x9e3779b97f4a7c15)))
				} else {
					hb.hash_u64(u64(0xdeadbeef00000000) ^ u64(2))
				}
				rh = hb.hash_u64(rh ^ c2)
				c3 := hb.hash_u64(u64(rv[ri]) ^ (u64(4) * u64(0x9e3779b97f4a7c15)))
				rh = hb.hash_u64(rh ^ c3)
				sum_h += rh
				xor_h ^= rh
				out_rc++
			}
		}
	}
	return hb.hash_u64(sum_h) ^ hb.hash_u64(xor_h ^ u64(out_rc))
}

fn test_query_exec_contract() ! {
	cases := [
		'cursor-bounded-batches-eos-closed-sort-limit',
		'exec-cooperative-context-cancel-and-deadline',
		'exec-optimizer-equivalence-and-short-circuit-barriers',
		'hash-aggregate-group-by-null-and-signed-zero',
		'agg-state-associative-merge-including-extreme-i64',
		'hash-join-kinds-multiplicity-and-null-match',
		'spill-forbid-and-max-spill-bytes-exceeded',
		'spill-codec-and-dir-roundtrip-corrupt-and-cleanup',
		'flow-channel-bridge-close-drop-and-fail-fast',
		'external-engine-arrow-adapter-typed-plan-and-schema-check',
		'pull-cursor-lazy-limit-zero-blocking-and-close-once',
		'filter-bitmask-three-valued-null-and-error-precedence',
		'topn-stable-heap-multi-batch-and-reject-nan',
		'external-kway-merge-sort-stable-and-cleanup',
		'direct-addressed-integer-aggregate-parity',
		'bloom-probe-join-all-kinds-multiset-parity',
		'adaptive-radix-spill-join-skew-and-heavy-hitter',
	]
	defer {
		unsafe { cases.free() }
	}
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'query-exec'
		test:     'tools.drift.tests.query_exec_drift_test#test_query_exec_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_query_exec_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
