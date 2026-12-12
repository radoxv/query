module query

import base.errors
import codec.schema
import math
import query.columnar

// Independent scalar 3-valued Kleene reference oracle (not shared with eval_expr).
fn oracle_kleene_and(a int, b int) int {
	// 0 = false, 1 = true, 2 = NULL
	if a == 0 || b == 0 {
		return 0
	}
	if a == 1 && b == 1 {
		return 1
	}
	return 2
}

fn oracle_kleene_or(a int, b int) int {
	if a == 1 || b == 1 {
		return 1
	}
	if a == 0 && b == 0 {
		return 0
	}
	return 2
}

fn oracle_kleene_not(a int) int {
	if a == 0 {
		return 1
	}
	if a == 1 {
		return 0
	}
	return 2
}

fn test_law_kleene_truth_tables_differential() {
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
	mut s := schema.new_schema('kleene_law', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     4
		max_name_bytes: 16
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s.destroy()
	}
	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         16
		max_string_bytes: 64
		nan_policy:       .allow_nan
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		bb.destroy()
	}
	for a in 0 .. 3 {
		for b in 0 .. 3 {
			if a == 2 {
				bb.append_null(0) or {
					errors.destroy_error(err)
					assert false
					return
				}
			} else {
				bb.append_bool(0, a == 1) or {
					errors.destroy_error(err)
					assert false
					return
				}
			}
			if b == 2 {
				bb.append_null(1) or {
					errors.destroy_error(err)
					assert false
					return
				}
			} else {
				bb.append_bool(1, b == 1) or {
					errors.destroy_error(err)
					assert false
					return
				}
			}
		}
	}
	mut batch := bb.finish() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		batch.destroy()
	}

	mut eb := new_expr_builder(ExprBuilderConfig{ max_nodes: 16, max_depth: 8 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		eb.destroy()
	}
	a_id := eb.col('a') or {
		errors.destroy_error(err)
		assert false
		return
	}
	b_id := eb.col('b') or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut e_and := eb.build(eb.and(a_id, b_id) or {
		errors.destroy_error(err)
		assert false
		return
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		e_and.destroy()
	}
	mut e_or := eb.build(eb.or_expr(a_id, b_id) or {
		errors.destroy_error(err)
		assert false
		return
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		e_or.destroy()
	}
	mut e_not := eb.build(eb.not(a_id) or {
		errors.destroy_error(err)
		assert false
		return
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		e_not.destroy()
	}
	mut e_isn := eb.build(eb.is_null(a_id) or {
		errors.destroy_error(err)
		assert false
		return
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		e_isn.destroy()
	}
	mut e_isnn := eb.build(eb.is_not_null(a_id) or {
		errors.destroy_error(err)
		assert false
		return
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		e_isnn.destroy()
	}

	sem := PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	}
	mut r_and := eval_expr(&e_and, &batch, sem) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		r_and.destroy()
	}
	mut r_or := eval_expr(&e_or, &batch, sem) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		r_or.destroy()
	}
	mut r_not := eval_expr(&e_not, &batch, sem) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		r_not.destroy()
	}
	mut r_isn := eval_expr(&e_isn, &batch, sem) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		r_isn.destroy()
	}
	mut r_isnn := eval_expr(&e_isnn, &batch, sem) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		r_isnn.destroy()
	}

	mut row := 0
	for a in 0 .. 3 {
		for b in 0 .. 3 {
			va, oka := r_and.bool_column_at(0) or {
				errors.destroy_error(err)
				assert false
				return
			}.at(row) or {
				errors.destroy_error(err)
				assert false
				return
			}
			got_and := if !oka {
				2
			} else if va {
				1
			} else {
				0
			}
			assert got_and == oracle_kleene_and(a, b)

			vo, oko := r_or.bool_column_at(0) or {
				errors.destroy_error(err)
				assert false
				return
			}.at(row) or {
				errors.destroy_error(err)
				assert false
				return
			}
			got_or := if !oko {
				2
			} else if vo {
				1
			} else {
				0
			}
			assert got_or == oracle_kleene_or(a, b)

			vn, okn := r_not.bool_column_at(0) or {
				errors.destroy_error(err)
				assert false
				return
			}.at(row) or {
				errors.destroy_error(err)
				assert false
				return
			}
			got_not := if !okn {
				2
			} else if vn {
				1
			} else {
				0
			}
			assert got_not == oracle_kleene_not(a)

			visn, okisn := r_isn.bool_column_at(0) or {
				errors.destroy_error(err)
				assert false
				return
			}.at(row) or {
				errors.destroy_error(err)
				assert false
				return
			}
			assert okisn && visn == (a == 2)

			visnn, okisnn := r_isnn.bool_column_at(0) or {
				errors.destroy_error(err)
				assert false
				return
			}.at(row) or {
				errors.destroy_error(err)
				assert false
				return
			}
			assert okisnn && visnn == (a != 2)

			row++
		}
	}
}

fn test_law_nan_and_signed_zero_policies() {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'x'
			kind:        .f64_t
			requirement: .optional
		},
		schema.FieldSpec{
			id:          2
			name:        'y'
			kind:        .f64_t
			requirement: .optional
		},
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('flt', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     4
		max_name_bytes: 16
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s.destroy()
	}
	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         4
		max_string_bytes: 64
		nan_policy:       .allow_nan
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		bb.destroy()
	}
	// Row 0: -0.0 vs +0.0
	bb.append_f64(0, -0.0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	bb.append_f64(1, 0.0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	// Row 1: NaN vs +Inf
	bb.append_f64(0, math.nan()) or {
		errors.destroy_error(err)
		assert false
		return
	}
	bb.append_f64(1, math.inf(1)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut batch := bb.finish() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		batch.destroy()
	}

	mut eb := new_expr_builder(ExprBuilderConfig{ max_nodes: 8, max_depth: 4 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		eb.destroy()
	}
	xc := eb.col('x') or {
		errors.destroy_error(err)
		assert false
		return
	}
	yc := eb.col('y') or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut e_eq := eb.build(eb.eq(xc, yc) or {
		errors.destroy_error(err)
		assert false
		return
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		e_eq.destroy()
	}
	mut e_gt := eb.build(eb.gt(xc, yc) or {
		errors.destroy_error(err)
		assert false
		return
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		e_gt.destroy()
	}

	mut r_eq := eval_expr(&e_eq, &batch, PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		r_eq.destroy()
	}
	v0, ok0 := r_eq.bool_column_at(0) or {
		errors.destroy_error(err)
		assert false
		return
	}.at(0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert ok0 && v0 // -0.0 == +0.0

	mut r_gt := eval_expr(&e_gt, &batch, PlanSemantics{
		nan_policy:      .total_order_nan_greatest
		overflow_policy: .checked_error
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		r_gt.destroy()
	}
	v1, ok1 := r_gt.bool_column_at(0) or {
		errors.destroy_error(err)
		assert false
		return
	}.at(1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert ok1 && v1 // NaN > +Inf under total_order_nan_greatest
}

fn test_law_checked_arithmetic_boundaries() {
	// Direct checked arithmetic boundary verification
	if _ := checked_add_i64(max_i64, 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	if _ := checked_sub_i64(min_i64, 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	if _ := checked_mul_i64(max_i64, 2) {
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	if _ := checked_div_i64(min_i64, -1) {
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	if _ := checked_div_i64(10, 0) {
		assert false
	} else {
		assert errors.code_of(err) == err_division_by_zero
		errors.destroy_error(err)
	}
}

fn test_law_optimizer_idempotence() {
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
			kind:        .i64_t
			requirement: .optional
		},
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('idem', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     4
		max_name_bytes: 16
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s.destroy()
	}
	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         4
		max_string_bytes: 64
		nan_policy:       .allow_nan
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		bb.destroy()
	}
	bb.append_i64(0, 1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	bb.append_i64(1, 10) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut batch := bb.finish() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		batch.destroy()
	}

	mut p := scan_batch(&batch, PlanConfig{
		max_nodes:      16
		max_expr_nodes: 16
		semantics:      PlanSemantics{
			nan_policy:      .ieee_754
			overflow_policy: .checked_error
		}
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p.destroy()
	}
	skeys := [
		SortKey{
			column:    'id'
			direction: .asc
			nulls:     .nulls_first
		},
	]
	defer {
		unsafe { skeys.free() }
	}
	p.sort(skeys) or {
		errors.destroy_error(err)
		assert false
		return
	}
	pcols := ['id']
	defer {
		unsafe { (&array(&pcols)).free() }
	}
	p.project(pcols) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut pred := gt('id', scalar_i64(0)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		pred.destroy()
	}
	p.filter(&pred) or {
		errors.destroy_error(err)
		assert false
		return
	}

	ocfg := OptimizerConfig{
		mode:                .enabled
		predicate_pushdown:  true
		projection_pushdown: true
		filter_fusion:       true
		constant_folding:    true
	}
	mut opt1, _ := optimize_with_report(&p, ocfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		opt1.destroy()
	}
	mut opt2, rep2 := optimize_with_report(&opt1, ocfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		opt2.destroy()
	}
	assert rep2.predicates_pushed == 0
	assert rep2.filters_fused == 0
	assert rep2.constants_folded == 0
	assert rep2.projections_pruned == 0

	e1 := opt1.explain() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		if e1.len > 0 {
			unsafe { e1.free() }
		}
	}
	e2 := opt2.explain() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		if e2.len > 0 {
			unsafe { e2.free() }
		}
	}
	assert e1 == e2
}
