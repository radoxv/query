module main

import base.errors
import codec.schema
import drift_v
import math
import query
import query.columnar
import x.json2

fn d_plan_make_id_temp_schema() !schema.Schema {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'id'
			kind:        .i64_t
			requirement: .required
		},
		schema.FieldSpec{
			id:          2
			name:        'temp'
			kind:        .f64_t
			requirement: .optional
		},
	]
	defer {
		unsafe { fields.free() }
	}
	return schema.new_schema('qp_id_temp', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     8
		max_name_bytes: 32
	})
}

fn d_plan_make_abc_schema() !schema.Schema {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'a'
			kind:        .i64_t
			requirement: .optional
		},
		schema.FieldSpec{
			id:          2
			name:        'b'
			kind:        .i64_t
			requirement: .optional
		},
		schema.FieldSpec{
			id:          3
			name:        'c'
			kind:        .i64_t
			requirement: .optional
		},
	]
	defer {
		unsafe { fields.free() }
	}
	return schema.new_schema('qp_abc', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     8
		max_name_bytes: 32
	})
}

fn d_plan_make_dummy_batch_id_temp(s &schema.Schema) !columnar.Batch {
	mut bb := columnar.new_batch_builder(s, columnar.BatchConfig{
		max_rows:   4
		nan_policy: .allow_nan
	})!
	defer {
		bb.destroy()
	}
	bb.append_i64(0, 1)!
	bb.append_f64(1, 20.0)!
	bb.append_i64(0, 3)!
	bb.append_f64(1, 30.0)!
	return bb.finish()
}

fn d_plan_make_dummy_batch_abc(s &schema.Schema) !columnar.Batch {
	mut bb := columnar.new_batch_builder(s, columnar.BatchConfig{
		max_rows:   4
		nan_policy: .allow_nan
	})!
	defer {
		bb.destroy()
	}
	bb.append_i64(0, 2)!
	bb.append_i64(1, 20)!
	bb.append_i64(2, 200)!
	return bb.finish()
}

fn d_plan_default_cfg() query.PlanConfig {
	return query.PlanConfig{
		max_nodes:      32
		max_expr_nodes: 64
		semantics:      query.PlanSemantics{
			nan_policy:      .ieee_754
			overflow_policy: .checked_error
		}
	}
}

fn d_plan_eval_tri_bool(e &query.Expr, b &columnar.Batch, sem query.PlanSemantics) !int {
	mut res := query.eval_expr(e, b, sem)!
	defer {
		res.destroy()
	}
	bv := res.bool_column_at(0)!
	v, valid := bv.at(0)!
	if !valid {
		return 2
	}
	return if v { 1 } else { 0 }
}

fn run_query_plan_case(mut ctx drift_v.DriftContext, case_id string) ! {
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

	sem_ieee := query.PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	}

	match op {
		'expr_kleene_logic' {
			fields := [
				schema.FieldSpec{
					id:          1
					name:        'a'
					kind:        .bool_t
					requirement: .optional
				},
				schema.FieldSpec{
					id:          2
					name:        'b'
					kind:        .bool_t
					requirement: .optional
				},
			]
			defer {
				unsafe { fields.free() }
			}
			mut s := schema.new_schema('kleene', schema.SchemaVersion{ major: 1 }, fields,
				schema.SchemaLimits{
					max_fields:     8
					max_name_bytes: 32
				})!
			defer {
				s.destroy()
			}
			mut eb := query.new_expr_builder(query.ExprBuilderConfig{
				max_nodes: 32
				max_depth: 16
			})!
			defer {
				eb.destroy()
			}
			ca := eb.col('a')!
			cb := eb.col('b')!
			and_id := eb.and(ca, cb)!
			or_id := eb.or_expr(ca, cb)!
			not_id := eb.not(ca)!
			nl := eb.lit_null()!
			nr := eb.lit_null()!
			neq_id := eb.eq(nl, nr)!

			mut e_and := eb.build(and_id)!
			mut e_or := eb.build(or_id)!
			mut e_not := eb.build(not_id)!
			mut e_neq := eb.build(neq_id)!
			defer {
				e_and.destroy()
				e_or.destroy()
				e_not.destroy()
				e_neq.destroy()
			}

			items_out = []json2.Any{cap: 22}
			// AND (9 combos)
			for av in 0 .. 3 {
				for bv in 0 .. 3 {
					mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
						max_rows:   1
						nan_policy: .allow_nan
					})!
					if av == 2 {
						bb.append_null(0)!
					} else {
						bb.append_bool(0, av == 1)!
					}
					if bv == 2 {
						bb.append_null(1)!
					} else {
						bb.append_bool(1, bv == 1)!
					}
					mut batch := bb.finish()!
					bb.destroy()
					items_out << json2.Any(i64(d_plan_eval_tri_bool(&e_and, &batch, sem_ieee)!))
					batch.destroy()
				}
			}
			// OR (9 combos)
			for av in 0 .. 3 {
				for bv in 0 .. 3 {
					mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
						max_rows:   1
						nan_policy: .allow_nan
					})!
					if av == 2 {
						bb.append_null(0)!
					} else {
						bb.append_bool(0, av == 1)!
					}
					if bv == 2 {
						bb.append_null(1)!
					} else {
						bb.append_bool(1, bv == 1)!
					}
					mut batch := bb.finish()!
					bb.destroy()
					items_out << json2.Any(i64(d_plan_eval_tri_bool(&e_or, &batch, sem_ieee)!))
					batch.destroy()
				}
			}
			// NOT (3 inputs)
			for av in 0 .. 3 {
				mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
					max_rows:   1
					nan_policy: .allow_nan
				})!
				if av == 2 {
					bb.append_null(0)!
				} else {
					bb.append_bool(0, av == 1)!
				}
				bb.append_null(1)!
				mut batch := bb.finish()!
				bb.destroy()
				items_out << json2.Any(i64(d_plan_eval_tri_bool(&e_not, &batch, sem_ieee)!))
				batch.destroy()
			}
			// NULL = NULL (1 check)
			mut bb0 := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   1
				nan_policy: .allow_nan
			})!
			bb0.append_null(0)!
			bb0.append_null(1)!
			mut b0 := bb0.finish()!
			bb0.destroy()
			items_out << json2.Any(i64(d_plan_eval_tri_bool(&e_neq, &b0, sem_ieee)!))
			b0.destroy()
			int_out = i64(items_out.len)
		}
		'expr_nan_overflow_divzero' {
			fields := [
				schema.FieldSpec{
					id:          1
					name:        'x'
					kind:        .f64_t
					requirement: .optional
				},
				schema.FieldSpec{
					id:          2
					name:        'iv'
					kind:        .i64_t
					requirement: .optional
				},
			]
			defer {
				unsafe { fields.free() }
			}
			mut s := schema.new_schema('nan_ovf', schema.SchemaVersion{ major: 1 }, fields,
				schema.SchemaLimits{
					max_fields:     8
					max_name_bytes: 32
				})!
			defer {
				s.destroy()
			}
			mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   1
				nan_policy: .allow_nan
			})!
			defer {
				bb.destroy()
			}
			bb.append_f64(0, math.nan())!
			bb.append_i64(1, max_i64)!
			mut batch := bb.finish()!
			defer {
				batch.destroy()
			}

			mut eb := query.new_expr_builder(query.ExprBuilderConfig{
				max_nodes: 32
				max_depth: 16
			})!
			defer {
				eb.destroy()
			}
			cx := eb.col('x')!
			eq_nan_id := eb.eq(cx, cx)!
			mut eq_nan := eb.build(eq_nan_id)!
			defer {
				eq_nan.destroy()
			}

			mut r_ieee := query.eval_expr(&eq_nan, &batch, sem_ieee)!
			bv_ieee := r_ieee.bool_column_at(0)!
			v_ieee, _ := bv_ieee.at(0)!
			bool_out = v_ieee
			r_ieee.destroy()

			sem_tot := query.PlanSemantics{
				nan_policy:      .total_order_nan_greatest
				overflow_policy: .checked_error
			}
			mut r_tot := query.eval_expr(&eq_nan, &batch, sem_tot)!
			bv_tot := r_tot.bool_column_at(0)!
			v_tot, _ := bv_tot.at(0)!
			bool_sec = v_tot
			r_tot.destroy()

			sem_rej := query.PlanSemantics{
				nan_policy:      .reject_nan
				overflow_policy: .checked_error
			}
			if mut r_rej := query.eval_expr(&eq_nan, &batch, sem_rej) {
				r_rej.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			civ := eb.col('iv')!
			one := eb.lit_i64(1)!
			ovf_id := eb.add(civ, one)!
			mut ovf_e := eb.build(ovf_id)!
			defer {
				ovf_e.destroy()
			}
			if mut r_ovf := query.eval_expr(&ovf_e, &batch, sem_ieee) {
				r_ovf.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			ten := eb.lit_i64(10)!
			zero := eb.lit_i64(0)!
			dz_id := eb.div(ten, zero)!
			mut dz_e := eb.build(dz_id)!
			defer {
				dz_e.destroy()
			}
			if mut r_dz := query.eval_expr(&dz_e, &batch, sem_ieee) {
				r_dz.destroy()
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'expr_schema_type_arena' {
			col_name := ctx.when_str(case_id, 'text_arg')!
			missing_name := ctx.when_str(case_id, 'text_extra')!
			fields := [
				schema.FieldSpec{
					id:          1
					name:        col_name
					kind:        .i64_t
					requirement: .required
				},
			]
			defer {
				unsafe { fields.free() }
			}
			mut s := schema.new_schema('typed', schema.SchemaVersion{ major: 1 }, fields,
				schema.SchemaLimits{
					max_fields:     8
					max_name_bytes: 32
				})!
			defer {
				s.destroy()
			}

			mut e_mismatch := query.eq(col_name, query.scalar_string('x'))!
			defer {
				e_mismatch.destroy()
			}
			if _ := e_mismatch.validate_against(&s) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}

			mut e_missing := query.eq(missing_name, query.scalar_i64(1))!
			defer {
				e_missing.destroy()
			}
			if _ := e_missing.validate_against(&s) {
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			mut eb1 := query.new_expr_builder(query.ExprBuilderConfig{
				max_nodes: 16
				max_depth: 16
			})!
			defer {
				eb1.destroy()
			}
			mut eb2 := query.new_expr_builder(query.ExprBuilderConfig{
				max_nodes: 16
				max_depth: 16
			})!
			defer {
				eb2.destroy()
			}
			foreign_id := eb1.col(col_name)!
			if _ := eb2.not(foreign_id) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			if _ := eb1.lit(query.Scalar{}) {
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'plan_atomic_derived_schema' {
			mut s := d_plan_make_id_temp_schema()!
			defer {
				s.destroy()
			}
			mut batch := d_plan_make_dummy_batch_id_temp(&s)!
			defer {
				batch.destroy()
			}
			mut p := query.scan_batch(&batch, d_plan_default_cfg())!
			defer {
				p.destroy()
			}
			mut pred := query.gt('id', query.scalar_i64(0))!
			defer {
				pred.destroy()
			}
			p.filter(&pred)!
			proj_cols := ['temp', 'id']
			defer {
				unsafe { proj_cols.free() }
			}
			p.project(proj_cols)!

			mut bad_pred := query.gt('missing', query.scalar_i64(0))!
			defer {
				bad_pred.destroy()
			}
			if _ := p.filter(&bad_pred) {
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			int_sec = i64(p.node_count())

			mut out_sch := p.output_schema()!
			defer {
				out_sch.destroy()
			}
			f0 := out_sch.field_at(0)!
			f1 := out_sch.field_at(1)!
			text_out = '${f0.name}:${f0.id},${f1.name}:${f1.id}'

			exp := p.explain()!
			defer {
				if exp.len > 0 {
					unsafe { exp.free() }
				}
			}
			bool_out = exp.contains('Project') && exp.contains('Filter') && exp.contains('Scan')
		}
		'optimizer_predicate_pushdown' {
			mut s := d_plan_make_id_temp_schema()!
			defer {
				s.destroy()
			}
			mut batch := d_plan_make_dummy_batch_id_temp(&s)!
			defer {
				batch.destroy()
			}
			mut p := query.scan_batch(&batch, d_plan_default_cfg())!
			defer {
				p.destroy()
			}
			skeys := [
				query.SortKey{
					column:    'id'
					direction: .asc
					nulls:     .nulls_last
				},
			]
			defer {
				unsafe { skeys.free() }
			}
			p.sort(skeys)!
			proj_cols := ['id', 'temp']
			defer {
				unsafe { proj_cols.free() }
			}
			p.project(proj_cols)!
			mut pred := query.gt('id', query.scalar_i64(2))!
			defer {
				pred.destroy()
			}
			p.filter(&pred)!

			mut opt, rep := query.optimize_with_report(&p, query.OptimizerConfig{
				mode:                .enabled
				predicate_pushdown:  true
				projection_pushdown: false
				filter_fusion:       false
				constant_folding:    false
			})!
			defer {
				opt.destroy()
			}
			int_out = i64(rep.predicates_pushed)
			exp := opt.explain()!
			defer {
				if exp.len > 0 {
					unsafe { exp.free() }
				}
			}
			bool_out = exp.contains('Filter((id > 2))\n      Scan(')
		}
		'optimizer_fusion_folding_proj' {
			mut s := d_plan_make_abc_schema()!
			defer {
				s.destroy()
			}
			mut batch := d_plan_make_dummy_batch_abc(&s)!
			defer {
				batch.destroy()
			}
			mut p := query.scan_batch(&batch, d_plan_default_cfg())!
			defer {
				p.destroy()
			}
			mut f1 := query.gt('a', query.scalar_i64(1))!
			mut f2 := query.lt('a', query.scalar_i64(5))!
			defer {
				f1.destroy()
				f2.destroy()
			}
			mut eb := query.new_expr_builder(query.ExprBuilderConfig{
				max_nodes: 16
				max_depth: 16
			})!
			defer {
				eb.destroy()
			}
			one := eb.lit_i64(1)!
			two := eb.lit_i64(2)!
			sum_id := eb.add(one, one)!
			eq_id := eb.eq(sum_id, two)!
			mut f3 := eb.build(eq_id)!
			defer {
				f3.destroy()
			}
			p.filter(&f1)!
			p.filter(&f2)!
			p.filter(&f3)!
			proj_cols := ['a']
			defer {
				unsafe { proj_cols.free() }
			}
			p.project(proj_cols)!

			opt_cfg := query.OptimizerConfig{
				mode:                .enabled
				predicate_pushdown:  true
				projection_pushdown: true
				filter_fusion:       true
				constant_folding:    true
			}
			mut opt, rep := query.optimize_with_report(&p, opt_cfg)!
			defer {
				opt.destroy()
			}
			int_out = i64(rep.filters_fused)
			int_sec = i64(rep.constants_folded)
			int_ter = i64(rep.projections_pruned)

			mut pc := query.scan_batch(&batch, d_plan_default_cfg())!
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
			mut opt_c, rep_c := query.optimize_with_report(&pc, opt_cfg)!
			defer {
				opt_c.destroy()
			}
			exp_c := opt_c.explain()!
			defer {
				if exp_c.len > 0 {
					unsafe { exp_c.free() }
				}
			}
			bool_out = rep_c.projections_pruned == 3 && exp_c.contains('preserve_cardinality=true')
		}
		'optimizer_safety_barriers' {
			mut s := d_plan_make_id_temp_schema()!
			defer {
				s.destroy()
			}
			mut batch := d_plan_make_dummy_batch_id_temp(&s)!
			defer {
				batch.destroy()
			}
			cfg := d_plan_default_cfg()
			opt_cfg := query.OptimizerConfig{
				mode:                .enabled
				predicate_pushdown:  true
				projection_pushdown: true
				filter_fusion:       true
				constant_folding:    true
			}

			// 1) Right-side filter over LEFT OUTER JOIN
			mut pl := query.scan_batch(&batch, cfg)!
			mut pr := query.scan_batch(&batch, cfg)!
			defer {
				pl.destroy()
				pr.destroy()
			}
			on_l := ['id']
			on_r := ['id']
			defer {
				unsafe {
					on_l.free()
					on_r.free()
				}
			}
			pl.join(&pr, query.JoinConfig{
				kind:         .left_outer
				on_left:      on_l
				on_right:     on_r
				null_match:   .sql_null_ne_null
				left_prefix:  'l_'
				right_prefix: 'r_'
			})!
			mut r_pred := query.gt('r_id', query.scalar_i64(0))!
			defer {
				r_pred.destroy()
			}
			pl.filter(&r_pred)!
			mut opt1, rep1 := query.optimize_with_report(&pl, opt_cfg)!
			opt1.destroy()
			int_out = i64(rep1.predicates_pushed)

			// 2) Filter over LIMIT
			mut p_lim := query.scan_batch(&batch, cfg)!
			defer {
				p_lim.destroy()
			}
			p_lim.limit(0, 1)!
			mut id_pred := query.gt('id', query.scalar_i64(0))!
			defer {
				id_pred.destroy()
			}
			p_lim.filter(&id_pred)!
			mut opt2, rep2 := query.optimize_with_report(&p_lim, opt_cfg)!
			opt2.destroy()
			int_sec = i64(rep2.predicates_pushed)

			// 3) HAVING filter over Aggregate
			mut p_agg := query.scan_batch(&batch, cfg)!
			defer {
				p_agg.destroy()
			}
			gkeys := ['id']
			gaggs := [
				query.AggSpec{
					kind:        .count_all
					output_name: 'cnt'
				},
			]
			defer {
				unsafe {
					gkeys.free()
					gaggs.free()
				}
			}
			p_agg.group_by(gkeys, gaggs)!
			mut hav := query.gt('cnt', query.scalar_i64(1))!
			defer {
				hav.destroy()
			}
			p_agg.filter(&hav)!
			mut opt3, rep3 := query.optimize_with_report(&p_agg, opt_cfg)!
			opt3.destroy()
			int_ter = i64(rep3.predicates_pushed)

			// 4) Fallible 10 / id > 1 over row-reducing Filter, plus non-folding 1/0
			mut p_fall := query.scan_batch(&batch, cfg)!
			defer {
				p_fall.destroy()
			}
			mut nz := query.ne('id', query.scalar_i64(0))!
			defer {
				nz.destroy()
			}
			p_fall.filter(&nz)!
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
			one := eb.lit_i64(1)!
			gt_id := eb.gt(div_id, one)!
			mut f_div := eb.build(gt_id)!
			defer {
				f_div.destroy()
			}
			p_fall.filter(&f_div)!

			mut eb0 := query.new_expr_builder(query.ExprBuilderConfig{
				max_nodes: 16
				max_depth: 16
			})!
			defer {
				eb0.destroy()
			}
			z := eb0.lit_i64(0)!
			o := eb0.lit_i64(1)!
			dz_id := eb0.div(o, z)!
			dz_gt := eb0.gt(dz_id, z)!
			mut f_dz := eb0.build(dz_gt)!
			defer {
				f_dz.destroy()
			}
			mut p_dz := query.scan_batch(&batch, cfg)!
			defer {
				p_dz.destroy()
			}
			p_dz.filter(&f_dz)!

			mut opt4, rep4 := query.optimize_with_report(&p_fall, opt_cfg)!
			opt4.destroy()
			mut opt5, rep5 := query.optimize_with_report(&p_dz, opt_cfg)!
			opt5.destroy()
			bool_out = rep4.predicates_pushed == 0
			bool_sec = rep5.constants_folded == 0
		}
		'plan_join_validation' {
			mut s := d_plan_make_id_temp_schema()!
			defer {
				s.destroy()
			}
			mut batch := d_plan_make_dummy_batch_id_temp(&s)!
			defer {
				batch.destroy()
			}
			cfg_a := d_plan_default_cfg()
			cfg_b := query.PlanConfig{
				max_nodes:      32
				max_expr_nodes: 64
				semantics:      query.PlanSemantics{
					nan_policy:      .total_order_nan_greatest
					overflow_policy: .checked_error
				}
			}
			mut pa := query.scan_batch(&batch, cfg_a)!
			mut pb := query.scan_batch(&batch, cfg_b)!
			mut pc := query.scan_batch(&batch, cfg_a)!
			defer {
				pa.destroy()
				pb.destroy()
				pc.destroy()
			}
			on_cols := ['id']
			defer {
				unsafe { on_cols.free() }
			}
			if _ := pa.join(&pb, query.JoinConfig{
				kind:         .inner
				on_left:      on_cols
				on_right:     on_cols
				null_match:   .sql_null_ne_null
				left_prefix:  'l_'
				right_prefix: 'r_'
			})
			{
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			if _ := pa.join(&pc, query.JoinConfig{
				kind:       .inner
				on_left:    on_cols
				on_right:   on_cols
				null_match: .sql_null_ne_null
			})
			{
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'plan_sort_limit_validation' {
			mut s := d_plan_make_id_temp_schema()!
			defer {
				s.destroy()
			}
			mut batch := d_plan_make_dummy_batch_id_temp(&s)!
			defer {
				batch.destroy()
			}
			mut p := query.scan_batch(&batch, d_plan_default_cfg())!
			defer {
				p.destroy()
			}
			bad_keys := [
				query.SortKey{
					column:    'id'
					direction: .unset
					nulls:     .nulls_first
				},
			]
			defer {
				unsafe { bad_keys.free() }
			}
			if _ := p.sort(bad_keys) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			if _ := p.limit(-1, 5) {
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			good_keys := [
				query.SortKey{
					column:    'id'
					direction: .asc
					nulls:     .nulls_last
				},
			]
			defer {
				unsafe { good_keys.free() }
			}
			p.sort(good_keys)!
			p.limit(0, 1)!
			int_sec = i64(p.node_count())
		}
		'plan_unset_zero' {
			mut s := d_plan_make_id_temp_schema()!
			defer {
				s.destroy()
			}
			mut batch := d_plan_make_dummy_batch_id_temp(&s)!
			defer {
				batch.destroy()
			}
			mut p := query.scan_batch(&batch, d_plan_default_cfg())!
			defer {
				p.destroy()
			}
			if mut opt := query.optimize(&p, query.OptimizerConfig{
				mode: .unset
			})
			{
				opt.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			zp := query.Plan{}
			if exp := zp.explain() {
				if exp.len > 0 {
					unsafe { exp.free() }
				}
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'optimizer_topn_and_streaming' {
			mut s := d_plan_make_id_temp_schema()!
			defer {
				s.destroy()
			}
			mut sp := query.scan_schema(&s, d_plan_default_cfg())!
			defer {
				sp.destroy()
			}
			streaming_before := sp.is_streaming()
			skeys := [
				query.SortKey{
					column:    'id'
					direction: .asc
					nulls:     .nulls_last
				},
			]
			defer {
				unsafe { skeys.free() }
			}
			sp.sort(skeys)!
			sp.limit(0, 5)!
			streaming_after := sp.is_streaming()
			bool_out = streaming_before && !streaming_after

			exp_before := sp.explain()!
			defer {
				unsafe { exp_before.free() }
			}
			mut opt_off, rep_off := query.optimize_with_report(&sp, query.OptimizerConfig{
				mode:          .enabled
				topn_pushdown: false
			})!
			opt_off.destroy()
			int_ter = i64(rep_off.topn_fused)

			mut opt_on, rep_on := query.optimize_with_report(&sp, query.OptimizerConfig{
				mode:          .enabled
				topn_pushdown: true
			})!
			defer {
				opt_on.destroy()
			}
			exp_after := opt_on.explain()!
			defer {
				unsafe { exp_after.free() }
			}
			int_out = i64(rep_on.topn_fused)
			int_sec = i64(query.err_blocking_plan)
			bool_sec = exp_before == exp_after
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

fn test_query_plan_contract() ! {
	cases := [
		'expr-kleene-three-valued-null-logic',
		'expr-nan-policies-and-checked-overflow',
		'expr-static-schema-type-mismatch-and-arena-id',
		'plan-error-atomic-derived-schema-and-explain',
		'optimizer-predicate-pushdown-and-rewrite-counts',
		'optimizer-projection-pushdown-fusion-folding-count-star',
		'optimizer-safety-barriers-outer-join-limit-having-fallible',
		'plan-join-semantics-mismatch-and-duplicate-column',
		'plan-sort-and-limit-validation',
		'plan-unset-policy-and-zero-value-rejected',
		'optimizer-topn-pushdown-and-streaming-plan-classification',
	]
	defer {
		unsafe { cases.free() }
	}
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'query-plan'
		test:     'tools.drift.tests.query_plan_drift_test#test_query_plan_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_query_plan_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
