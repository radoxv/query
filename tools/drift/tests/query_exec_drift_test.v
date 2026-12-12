module main

import base.context as bctx
import base.errors
import codec.schema
import collections.hash
import drift_v
import flow
import os
import query
import query.columnar
import time
import x.json2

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
