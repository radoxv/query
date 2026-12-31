module query

import base.errors
import codec.schema
import math
import query.columnar

fn make_qp_schema_id_temp() !schema.Schema {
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
	return schema.new_schema('sensors', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     8
		max_name_bytes: 32
	})
}

struct CheckedArithCase {
	op   ExprOp
	a    Scalar
	b    Scalar
	code int = err_overflow
}

fn test_checked_integer_arithmetic_rejects_width_and_sign_boundaries() ! {
	mut s := make_qp_schema_id_temp()!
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
	bb.append_i64(0, 0)!
	bb.append_null(1)!
	mut b := bb.finish()!
	defer {
		b.destroy()
	}
	cases := [
		CheckedArithCase{ op: .op_add, a: scalar_i32(max_i32), b: scalar_i32(1) },
		CheckedArithCase{ op: .op_sub, a: scalar_i32(min_i32), b: scalar_i32(1) },
		CheckedArithCase{ op: .op_mul, a: scalar_i32(min_i32), b: scalar_i32(-1) },
		CheckedArithCase{ op: .op_div, a: scalar_i32(min_i32), b: scalar_i32(-1) },
		CheckedArithCase{ op: .op_div, a: scalar_i32(0), b: scalar_i32(0), code: err_division_by_zero },
		CheckedArithCase{ op: .op_add, a: scalar_u64(max_u64), b: scalar_u64(1) },
		CheckedArithCase{ op: .op_sub, a: scalar_u64(0), b: scalar_u64(1) },
		CheckedArithCase{ op: .op_mul, a: scalar_u64(max_u64 / 2 + 1), b: scalar_u64(2) },
		CheckedArithCase{ op: .op_div, a: scalar_u64(max_u64), b: scalar_u64(0), code: err_division_by_zero },
		CheckedArithCase{ op: .op_add, a: scalar_i64(min_i64), b: scalar_i64(-1) },
		CheckedArithCase{ op: .op_sub, a: scalar_i64(max_i64), b: scalar_i64(-1) },
		CheckedArithCase{ op: .op_mul, a: scalar_i64(max_i64), b: scalar_i64(2) },
		CheckedArithCase{ op: .op_mul, a: scalar_i64(3), b: scalar_i64(min_i64 / 3 - 1) },
		CheckedArithCase{ op: .op_mul, a: scalar_i64(min_i64 / 3 - 1), b: scalar_i64(3) },
		CheckedArithCase{ op: .op_mul, a: scalar_i64(min_i64 / 3), b: scalar_i64(-4) },
		CheckedArithCase{ op: .op_div, a: scalar_i64(min_i64), b: scalar_i64(-1) },
	]!
	sem := PlanSemantics{ nan_policy: .ieee_754, overflow_policy: .checked_error }
	for tc in cases {
		mut eb := new_expr_builder(ExprBuilderConfig{ max_nodes: 3, max_depth: 2 })!
		defer {
			eb.destroy()
		}
		lhs := eb.lit(tc.a)!
		rhs := eb.lit(tc.b)!
		root := eb.push_bin(tc.op, lhs, rhs)!
		mut expr := eb.build(root)!
		defer {
			expr.destroy()
		}
		if mut result := eval_expr(&expr, &b, sem) {
			result.destroy()
			assert false
		} else {
			assert errors.code_of(err) == tc.code
			errors.destroy_error(err)
		}
	}
	assert checked_mul_i64(min_i64 / 2, 2)! == min_i64
	assert checked_mul_i64(-max_i64, -1)! == max_i64
	assert checked_div_u64(max_u64, 1)! == max_u64
}

fn make_qp_schema_abc() !schema.Schema {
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
	return schema.new_schema('abc', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     8
		max_name_bytes: 32
	})
}

fn encode_kleene_cell(b &columnar.Batch, row int) !int {
	cv := b.bool_column_at(0)!
	v, ok := cv.at(row)!
	if !ok {
		return 2
	}
	return if v { 1 } else { 0 }
}

fn test_expr_kleene_three_valued_null_logic() {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'p'
			kind:        .bool_t
			requirement: .optional
		},
		schema.FieldSpec{
			id:          2
			name:        'q'
			kind:        .bool_t
			requirement: .optional
		},
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := alloc_slot[schema.Schema]() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s.destroy()
		free_slot(s)
	}
	unsafe {
		*s = schema.new_schema('kleene', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
			max_fields:     4
			max_name_bytes: 16
		}) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}
	mut bb := columnar.new_batch_builder(s, columnar.BatchConfig{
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
	// 9 combinations: (false,false), (false,true), (false,NULL), (true,false), (true,true), (true,NULL), (NULL,false), (NULL,true), (NULL,NULL)
	p_vals := [0, 0, 0, 1, 1, 1, 2, 2, 2]
	q_vals := [0, 1, 2, 0, 1, 2, 0, 1, 2]
	defer {
		unsafe { p_vals.free() }
		unsafe { q_vals.free() }
	}
	for i in 0 .. 9 {
		if p_vals[i] == 2 {
			bb.append_null(0) or {
				errors.destroy_error(err)
				assert false
				return
			}
		} else {
			bb.append_bool(0, p_vals[i] == 1) or {
				errors.destroy_error(err)
				assert false
				return
			}
		}
		if q_vals[i] == 2 {
			bb.append_null(1) or {
				errors.destroy_error(err)
				assert false
				return
			}
		} else {
			bb.append_bool(1, q_vals[i] == 1) or {
				errors.destroy_error(err)
				assert false
				return
			}
		}
	}
	mut batch := alloc_slot[columnar.Batch]() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		batch.destroy()
		free_slot(batch)
	}
	unsafe {
		*batch = bb.finish() or {
			errors.destroy_error(err)
			assert false
			return
		}
	}

	sem := PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	}
	mut eb := alloc_slot[ExprBuilder]() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		eb.destroy()
		free_slot(eb)
	}
	unsafe {
		*eb = new_expr_builder(ExprBuilderConfig{ max_nodes: 16, max_depth: 8 }) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}
	p_id := eb.col('p') or {
		errors.destroy_error(err)
		assert false
		return
	}
	q_id := eb.col('q') or {
		errors.destroy_error(err)
		assert false
		return
	}
	and_id := eb.and(p_id, q_id) or {
		errors.destroy_error(err)
		assert false
		return
	}
	or_id := eb.or_expr(p_id, q_id) or {
		errors.destroy_error(err)
		assert false
		return
	}
	not_id := eb.not(p_id) or {
		errors.destroy_error(err)
		assert false
		return
	}
	null_a := eb.lit_null() or {
		errors.destroy_error(err)
		assert false
		return
	}
	null_b := eb.lit_null() or {
		errors.destroy_error(err)
		assert false
		return
	}
	null_eq_id := eb.eq(null_a, null_b) or {
		errors.destroy_error(err)
		assert false
		return
	}

	mut e_and := alloc_slot[Expr]() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		e_and.destroy()
		free_slot(e_and)
	}
	unsafe {
		*e_and = eb.build(and_id) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}
	mut e_or := alloc_slot[Expr]() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		e_or.destroy()
		free_slot(e_or)
	}
	unsafe {
		*e_or = eb.build(or_id) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}
	mut e_not := alloc_slot[Expr]() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		e_not.destroy()
		free_slot(e_not)
	}
	unsafe {
		*e_not = eb.build(not_id) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}
	mut e_neq := alloc_slot[Expr]() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		e_neq.destroy()
		free_slot(e_neq)
	}
	unsafe {
		*e_neq = eb.build(null_eq_id) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}

	mut r_and := alloc_slot[columnar.Batch]() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		r_and.destroy()
		free_slot(r_and)
	}
	unsafe {
		*r_and = eval_expr(e_and, batch, sem) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}
	mut r_or := alloc_slot[columnar.Batch]() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		r_or.destroy()
		free_slot(r_or)
	}
	unsafe {
		*r_or = eval_expr(e_or, batch, sem) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}
	mut r_not := alloc_slot[columnar.Batch]() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		r_not.destroy()
		free_slot(r_not)
	}
	unsafe {
		*r_not = eval_expr(e_not, batch, sem) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}
	mut r_neq := alloc_slot[columnar.Batch]() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		r_neq.destroy()
		free_slot(r_neq)
	}
	unsafe {
		*r_neq = eval_expr(e_neq, batch, sem) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}

	mut got := []int{cap: 22}
	defer {
		unsafe { got.free() }
	}
	for i in 0 .. 9 {
		got << encode_kleene_cell(r_and, i) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}
	for i in 0 .. 9 {
		got << encode_kleene_cell(r_or, i) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}
	// NOT on {false (0), true (3), NULL (6)}
	not_idxs := [0, 3, 6]
	defer {
		unsafe { not_idxs.free() }
	}
	for idx in not_idxs {
		got << encode_kleene_cell(r_not, idx) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}
	got << encode_kleene_cell(r_neq, 0) or {
		errors.destroy_error(err)
		assert false
		return
	}

	expected := [0, 0, 0, 0, 1, 2, 0, 2, 2, 0, 1, 2, 1, 1, 1, 2, 1, 2, 1, 0, 2, 2]
	defer {
		unsafe { expected.free() }
	}
	assert got.len == 22
	assert got == expected
}

fn test_expr_nan_policies_and_checked_overflow() {
	mut s := make_qp_schema_id_temp() or {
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
	bb.append_i64(0, max_i64) or {
		errors.destroy_error(err)
		assert false
		return
	}
	bb.append_f64(1, math.nan()) or {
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

	mut eb := new_expr_builder(ExprBuilderConfig{ max_nodes: 16, max_depth: 8 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		eb.destroy()
	}
	t_col := eb.col('temp') or {
		errors.destroy_error(err)
		assert false
		return
	}
	nan_cmp := eb.eq(t_col, t_col) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut e_nan := alloc_slot[Expr]() or {
		errors.destroy_error(err)
		assert false
		return
	}
	unsafe {
		*e_nan = eb.build(nan_cmp) or {
			free_slot(e_nan)
			errors.destroy_error(err)
			assert false
			return
		}
	}

	mut res_ieee := eval_expr(e_nan, &batch, PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	}) or {
		e_nan.destroy()
		free_slot(e_nan)
		errors.destroy_error(err)
		assert false
		return
	}
	v_ieee, ok_ieee := res_ieee.bool_column_at(0) or {
		res_ieee.destroy()
		e_nan.destroy()
		free_slot(e_nan)
		errors.destroy_error(err)
		assert false
		return
	}.at(0) or {
		res_ieee.destroy()
		e_nan.destroy()
		free_slot(e_nan)
		errors.destroy_error(err)
		assert false
		return
	}
	res_ieee.destroy()
	assert ok_ieee && !v_ieee

	mut res_tot := eval_expr(e_nan, &batch, PlanSemantics{
		nan_policy:      .total_order_nan_greatest
		overflow_policy: .checked_error
	}) or {
		e_nan.destroy()
		free_slot(e_nan)
		errors.destroy_error(err)
		assert false
		return
	}
	v_tot, ok_tot := res_tot.bool_column_at(0) or {
		res_tot.destroy()
		e_nan.destroy()
		free_slot(e_nan)
		errors.destroy_error(err)
		assert false
		return
	}.at(0) or {
		res_tot.destroy()
		e_nan.destroy()
		free_slot(e_nan)
		errors.destroy_error(err)
		assert false
		return
	}
	res_tot.destroy()
	assert ok_tot && v_tot

	if mut _ := eval_expr(e_nan, &batch, PlanSemantics{
		nan_policy:      .reject_nan
		overflow_policy: .checked_error
	})
	{
		e_nan.destroy()
		free_slot(e_nan)
		assert false
	} else {
		assert errors.code_of(err) == err_non_finite
		errors.destroy_error(err)
	}
	e_nan.destroy()
	free_slot(e_nan)

	// Overflow: max_i64 + 1
	id_col := eb.col('id') or {
		errors.destroy_error(err)
		assert false
		return
	}
	one_id := eb.lit_i64(1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	add_id := eb.add(id_col, one_id) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut e_ovf := alloc_slot[Expr]() or {
		errors.destroy_error(err)
		assert false
		return
	}
	unsafe {
		*e_ovf = eb.build(add_id) or {
			free_slot(e_ovf)
			errors.destroy_error(err)
			assert false
			return
		}
	}
	if mut _ := eval_expr(e_ovf, &batch, PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	})
	{
		e_ovf.destroy()
		free_slot(e_ovf)
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	e_ovf.destroy()
	free_slot(e_ovf)

	// Div by zero: 10 / 0
	ten_id := eb.lit_i64(10) or {
		errors.destroy_error(err)
		assert false
		return
	}
	zero_id := eb.lit_i64(0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	div_id := eb.div(ten_id, zero_id) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut e_div0 := alloc_slot[Expr]() or {
		errors.destroy_error(err)
		assert false
		return
	}
	unsafe {
		*e_div0 = eb.build(div_id) or {
			free_slot(e_div0)
			errors.destroy_error(err)
			assert false
			return
		}
	}
	if mut _ := eval_expr(e_div0, &batch, PlanSemantics{
		nan_policy:      .ieee_754
		overflow_policy: .checked_error
	})
	{
		e_div0.destroy()
		free_slot(e_div0)
		assert false
	} else {
		assert errors.code_of(err) == err_division_by_zero
		errors.destroy_error(err)
	}
	e_div0.destroy()
	free_slot(e_div0)
}

fn test_expr_static_schema_type_mismatch_and_arena_id() {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'sensor'
			kind:        .i64_t
			requirement: .required
		},
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('s', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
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

	mut e_bad_type := eq('sensor', scalar_string('x')) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		e_bad_type.destroy()
	}
	if _ := e_bad_type.validate_against(&s) {
		assert false
	} else {
		assert errors.code_of(err) == err_type_mismatch
		errors.destroy_error(err)
	}

	mut e_missing := eq('missing', scalar_i64(1)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		e_missing.destroy()
	}
	if _ := e_missing.validate_against(&s) {
		assert false
	} else {
		assert errors.code_of(err) == err_column_not_found
		errors.destroy_error(err)
	}

	mut eb1 := new_expr_builder(ExprBuilderConfig{ max_nodes: 8, max_depth: 4 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		eb1.destroy()
	}
	mut eb2 := new_expr_builder(ExprBuilderConfig{ max_nodes: 8, max_depth: 4 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		eb2.destroy()
	}
	id1 := eb1.col('sensor') or {
		errors.destroy_error(err)
		assert false
		return
	}
	id2 := eb2.lit_i64(5) or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := eb1.eq(id1, id2) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_expr
		errors.destroy_error(err)
	}

	if _ := eb1.lit(Scalar{}) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_expr
		errors.destroy_error(err)
	}
}

fn test_plan_error_atomic_derived_schema_and_explain() {
	mut s := make_qp_schema_id_temp() or {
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
	bb.append_f64(1, 25.0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut batch := bb.finish() or {
		errors.destroy_error(err)
		assert false
		return
	}

	mut p := scan_batch(&batch, PlanConfig{
		max_nodes:      16
		max_expr_nodes: 16
		semantics:      PlanSemantics{
			nan_policy:      .ieee_754
			overflow_policy: .checked_error
		}
	}) or {
		batch.destroy()
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p.destroy()
	}
	// Destroy original batch immediately; plan retains O(columns) refcount hold.
	batch.destroy()

	mut pred := gt('temp', scalar_f64(20.0)) or {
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
	proj_cols := ['temp', 'id']
	defer {
		unsafe { (&array(&proj_cols)).free() }
	}
	p.project(proj_cols) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert p.node_count() == 3

	// Invalid filter must fail atomically leaving node_count() == 3.
	mut bad_pred := eq('missing', scalar_i64(1)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		bad_pred.destroy()
	}
	if _ := p.filter(&bad_pred) {
		assert false
	} else {
		assert errors.code_of(err) == err_column_not_found
		errors.destroy_error(err)
	}
	assert p.node_count() == 3

	mut out_s := p.output_schema() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		out_s.destroy()
	}
	f0 := out_s.field_at(0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	f1 := out_s.field_at(1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert f0.name == 'temp' && f0.id == 1
	assert f1.name == 'id' && f1.id == 2

	exp := p.explain() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		if exp.len > 0 {
			unsafe { exp.free() }
		}
	}
	assert exp.contains('Project(')
	assert exp.contains('Filter(')
	assert exp.contains('Scan(')

	mut desc := p.descriptor() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		desc.destroy()
	}
	assert desc.descriptor_version == 1
	assert desc.input_count == 1
	assert desc.op_count() == 3
}

fn test_optimizer_predicate_pushdown_and_rewrite_counts() {
	mut s := make_qp_schema_id_temp() or {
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
	bb.append_f64(1, 10.0) or {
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
	pcols := ['id', 'temp']
	defer {
		unsafe { (&array(&pcols)).free() }
	}
	p.project(pcols) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut pred := gt('id', scalar_i64(2)) or {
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

	mut opt, rep := optimize_with_report(&p, OptimizerConfig{
		mode:                .enabled
		predicate_pushdown:  true
		projection_pushdown: true
		filter_fusion:       true
		constant_folding:    true
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		opt.destroy()
	}
	assert opt.is_optimized()
	assert rep.predicates_pushed == 2

	exp := opt.explain() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		if exp.len > 0 {
			unsafe { exp.free() }
		}
	}
	// Filter must be directly above Scan
	assert exp.contains('Filter((id > 2))\n      Scan(')
}

fn test_optimizer_projection_pushdown_fusion_folding_count_star() {
	mut s := make_qp_schema_abc() or {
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
	bb.append_i64(0, 2) or {
		errors.destroy_error(err)
		assert false
		return
	}
	bb.append_i64(1, 3) or {
		errors.destroy_error(err)
		assert false
		return
	}
	bb.append_i64(2, 4) or {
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
	mut f1 := gt('a', scalar_i64(1)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		f1.destroy()
	}
	mut f2 := lt('a', scalar_i64(5)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		f2.destroy()
	}
	mut eb := new_expr_builder(ExprBuilderConfig{ max_nodes: 8, max_depth: 4 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		eb.destroy()
	}
	l1 := eb.lit_i64(1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	l2 := eb.lit_i64(1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	add12 := eb.add(l1, l2) or {
		errors.destroy_error(err)
		assert false
		return
	}
	l_two := eb.lit_i64(2) or {
		errors.destroy_error(err)
		assert false
		return
	}
	eq12 := eb.eq(add12, l_two) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut f3 := eb.build(eq12) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		f3.destroy()
	}

	p.filter(&f1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	p.filter(&f2) or {
		errors.destroy_error(err)
		assert false
		return
	}
	p.filter(&f3) or {
		errors.destroy_error(err)
		assert false
		return
	}
	pcols := ['a']
	defer {
		unsafe { (&array(&pcols)).free() }
	}
	p.project(pcols) or {
		errors.destroy_error(err)
		assert false
		return
	}

	mut opt, rep := optimize_with_report(&p, OptimizerConfig{
		mode:                .enabled
		predicate_pushdown:  true
		projection_pushdown: true
		filter_fusion:       true
		constant_folding:    true
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		opt.destroy()
	}
	assert rep.filters_fused == 2
	assert rep.constants_folded == 1
	assert rep.projections_pruned == 2

	// COUNT(*) preserves cardinality
	mut pc := scan_batch(&batch, PlanConfig{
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
		pc.destroy()
	}
	empty_keys := []string{}
	aggs := [
		AggSpec{
			kind:        .count_all
			output_name: 'cnt'
		},
	]
	defer {
		unsafe { aggs.free() }
	}
	pc.group_by(empty_keys, aggs) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut opt_c, rep_c := optimize_with_report(&pc, OptimizerConfig{
		mode:                .enabled
		predicate_pushdown:  true
		projection_pushdown: true
		filter_fusion:       true
		constant_folding:    true
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		opt_c.destroy()
	}
	assert rep_c.projections_pruned == 3
	exp_c := opt_c.explain() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		if exp_c.len > 0 {
			unsafe { exp_c.free() }
		}
	}
	assert exp_c.contains('preserve_cardinality=true')
}

fn test_optimizer_safety_barriers_outer_join_limit_having_fallible() {
	mut s := make_qp_schema_id_temp() or {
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
	bb.append_f64(1, 10.0) or {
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

	cfg := PlanConfig{
		max_nodes:      16
		max_expr_nodes: 16
		semantics:      PlanSemantics{
			nan_policy:      .ieee_754
			overflow_policy: .checked_error
		}
	}
	ocfg := OptimizerConfig{
		mode:                .enabled
		predicate_pushdown:  true
		projection_pushdown: true
		filter_fusion:       true
		constant_folding:    true
	}

	// 1) Right-side filter over LEFT OUTER JOIN must NOT push
	mut pl := scan_batch(&batch, cfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		pl.destroy()
	}
	mut pr := scan_batch(&batch, cfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		pr.destroy()
	}
	on_l := ['id']
	on_r := ['id']
	defer {
		unsafe { (&array(&on_l)).free() }
		unsafe { (&array(&on_r)).free() }
	}
	pl.join(&pr, JoinConfig{
		kind:         .left_outer
		on_left:      on_l
		on_right:     on_r
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut r_pred := gt('r_temp', scalar_f64(5.0)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		r_pred.destroy()
	}
	pl.filter(&r_pred) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut opt1, rep1 := optimize_with_report(&pl, ocfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		opt1.destroy()
	}
	assert rep1.predicates_pushed == 0

	// 2) Filter over LIMIT must NOT push
	mut p_lim := scan_batch(&batch, cfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p_lim.destroy()
	}
	p_lim.limit(0, 1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut id_pred := gt('id', scalar_i64(0)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		id_pred.destroy()
	}
	p_lim.filter(&id_pred) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut opt2, rep2 := optimize_with_report(&p_lim, ocfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		opt2.destroy()
	}
	assert rep2.predicates_pushed == 0

	// 3) HAVING filter over Aggregate must NOT push
	mut p_agg := scan_batch(&batch, cfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p_agg.destroy()
	}
	gkeys := ['id']
	gaggs := [
		AggSpec{
			kind:        .count_all
			output_name: 'cnt'
		},
	]
	defer {
		unsafe { (&array(&gkeys)).free() }
		unsafe { gaggs.free() }
	}
	p_agg.group_by(gkeys, gaggs) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut hav := gt('cnt', scalar_i64(1)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		hav.destroy()
	}
	p_agg.filter(&hav) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut opt3, rep3 := optimize_with_report(&p_agg, ocfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		opt3.destroy()
	}
	assert rep3.predicates_pushed == 0

	// 4) Fallible 10 / id > 1 over row-reducing Filter must NOT push, and 1/0 must NOT fold
	mut p_fall := scan_batch(&batch, cfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p_fall.destroy()
	}
	mut nz := ne('id', scalar_i64(0)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		nz.destroy()
	}
	p_fall.filter(&nz) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut eb := new_expr_builder(ExprBuilderConfig{ max_nodes: 16, max_depth: 8 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		eb.destroy()
	}
	ten := eb.lit_i64(10) or {
		errors.destroy_error(err)
		assert false
		return
	}
	idc := eb.col('id') or {
		errors.destroy_error(err)
		assert false
		return
	}
	d_id := eb.div(ten, idc) or {
		errors.destroy_error(err)
		assert false
		return
	}
	one := eb.lit_i64(1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	gt_id := eb.gt(d_id, one) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut fall_pred := eb.build(gt_id) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		fall_pred.destroy()
	}
	p_fall.filter(&fall_pred) or {
		errors.destroy_error(err)
		assert false
		return
	}

	// Also 1 / 0 == 0 constant must NOT fold
	c_one := eb.lit_i64(1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	c_zero := eb.lit_i64(0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	c_div0 := eb.div(c_one, c_zero) or {
		errors.destroy_error(err)
		assert false
		return
	}
	c_eq0 := eb.eq(c_div0, c_zero) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut e_div0 := eb.build(c_eq0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		e_div0.destroy()
	}
	p_fall.filter(&e_div0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut opt4, rep4 := optimize_with_report(&p_fall, ocfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		opt4.destroy()
	}
	assert rep4.predicates_pushed == 0
	assert rep4.constants_folded == 0
}

fn test_plan_join_semantics_mismatch_and_duplicate_column() {
	mut s := make_qp_schema_id_temp() or {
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
	bb.append_f64(1, 1.0) or {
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

	mut pl := scan_batch(&batch, PlanConfig{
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
		pl.destroy()
	}
	mut pr_diff := scan_batch(&batch, PlanConfig{
		max_nodes:      16
		max_expr_nodes: 16
		semantics:      PlanSemantics{
			nan_policy:      .total_order_nan_greatest
			overflow_policy: .checked_error
		}
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		pr_diff.destroy()
	}
	on_l := ['id']
	on_r := ['id']
	defer {
		unsafe { (&array(&on_l)).free() }
		unsafe { (&array(&on_r)).free() }
	}
	if _ := pl.join(&pr_diff, JoinConfig{
		kind:       .inner
		on_left:    on_l
		on_right:   on_r
		null_match: .sql_null_ne_null
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	mut pr_same := scan_batch(&batch, PlanConfig{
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
		pr_same.destroy()
	}
	if _ := pl.join(&pr_same, JoinConfig{
		kind:       .inner
		on_left:    on_l
		on_right:   on_r
		null_match: .sql_null_ne_null
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_duplicate_column
		errors.destroy_error(err)
	}
}

fn test_expr_builder_destroy_monotonic_arena_id() {
	mut eb1 := new_expr_builder(ExprBuilderConfig{ max_nodes: 8, max_depth: 4 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	old_id := eb1.col('a') or {
		eb1.destroy()
		errors.destroy_error(err)
		assert false
		return
	}
	eb1.destroy()

	for _ in 0 .. 5 {
		mut eb2 := new_expr_builder(ExprBuilderConfig{ max_nodes: 8, max_depth: 4 }) or {
			errors.destroy_error(err)
			assert false
			return
		}
		new_id := eb2.lit_i64(1) or {
			eb2.destroy()
			errors.destroy_error(err)
			assert false
			return
		}
		if _ := eb2.eq(old_id, new_id) {
			eb2.destroy()
			assert false
		} else {
			assert errors.code_of(err) == err_invalid_expr
			errors.destroy_error(err)
		}
		eb2.destroy()
	}
}

fn test_plan_fail_closed_unsupported_key_and_expr_types() {
	specs := [
		schema.FieldSpec{
			id:          1
			name:        'raw'
			kind:        .bytes_t
			requirement: .optional
		},
		schema.FieldSpec{
			id:          2
			name:        'u32col'
			kind:        .u32_t
			requirement: .optional
		},
	]
	defer {
		unsafe { specs.free() }
	}
	mut s := schema.new_schema('narrow_bytes', schema.SchemaVersion{ major: 1 }, specs,
		schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s.destroy()
	}
	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         2
		max_string_bytes: 32
		nan_policy:       .allow_nan
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		bb.destroy()
	}
	bval := [u8(1), 2]
	defer {
		unsafe { bval.free() }
	}
	bb.append_bytes(0, bval) or { assert false }
	bb.append_u32(1, 7) or { assert false }
	mut batch := bb.finish() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		batch.destroy()
	}
	pcfg := PlanConfig{
		max_nodes:      16
		max_expr_nodes: 16
		semantics:      PlanSemantics{
			nan_policy:      .ieee_754
			overflow_policy: .checked_error
		}
	}
	mut p := scan_batch(&batch, pcfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p.destroy()
	}

	// group_by on bytes_t and u32_t fail at plan-build time
	gb_raw := ['raw']
	gb_u32 := ['u32col']
	aggs := [AggSpec{
		kind:        .count_all
		output_name: 'cnt'
	}]
	defer {
		unsafe {
			(&array(&gb_raw)).free()
			(&array(&gb_u32)).free()
			aggs.free()
		}
	}
	if _ := p.group_by(gb_raw, aggs) {
		assert false
	} else {
		assert errors.code_of(err) == err_type_mismatch
		errors.destroy_error(err)
	}
	if _ := p.group_by(gb_u32, aggs) {
		assert false
	} else {
		assert errors.code_of(err) == err_type_mismatch
		errors.destroy_error(err)
	}

	// sort on bytes_t fails at plan-build time
	s_raw := [SortKey{
		column:    'raw'
		direction: .asc
		nulls:     .nulls_last
	}]
	defer {
		unsafe { s_raw.free() }
	}
	if _ := p.sort(s_raw) {
		assert false
	} else {
		assert errors.code_of(err) == err_type_mismatch
		errors.destroy_error(err)
	}

	// join on bytes_t and u32_t fail at plan-build time
	if _ := p.join(&p, JoinConfig{
		kind:         .inner
		on_left:      gb_raw
		on_right:     gb_raw
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_type_mismatch
		errors.destroy_error(err)
	}
	if _ := p.join(&p, JoinConfig{
		kind:         .inner
		on_left:      gb_u32
		on_right:     gb_u32
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_type_mismatch
		errors.destroy_error(err)
	}

	// filter on bytes_t fails at plan-build time
	mut pred_raw := is_null('raw') or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		pred_raw.destroy()
	}
	if _ := p.filter(&pred_raw) {
		assert false
	} else {
		assert errors.code_of(err) == err_type_mismatch
		errors.destroy_error(err)
	}
}

fn test_plan_sort_and_limit_validation() {
	mut s := make_qp_schema_id_temp() or {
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
	bb.append_f64(1, 1.0) or {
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

	bad_skeys := [
		SortKey{
			column:    'id'
			direction: .unset
			nulls:     .nulls_first
		},
	]
	defer {
		unsafe { bad_skeys.free() }
	}
	if _ := p.sort(bad_skeys) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	if _ := p.limit(-1, 5) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	good_skeys := [
		SortKey{
			column:    'id'
			direction: .asc
			nulls:     .nulls_first
		},
	]
	defer {
		unsafe { good_skeys.free() }
	}
	p.sort(good_skeys) or {
		errors.destroy_error(err)
		assert false
		return
	}
	p.limit(0, 5) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert p.node_count() == 3
}

fn test_plan_unset_policy_and_zero_value_rejected() {
	mut p_zero := Plan{}
	assert !p_zero.is_valid()
	assert !p_zero.is_optimized()
	assert p_zero.node_count() == 0
	if _ := p_zero.explain() {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	p_zero.destroy()
	p_zero.destroy()

	mut e_zero := Expr{}
	assert !e_zero.is_valid()
	if _ := e_zero.format() {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	e_zero.destroy()
	e_zero.destroy()

	mut s := make_qp_schema_id_temp() or {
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
	bb.append_f64(1, 1.0) or {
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
		max_nodes:      8
		max_expr_nodes: 8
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

	if mut _ := optimize(&p, OptimizerConfig{ mode: .unset }) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
}

fn test_descriptor_agg_and_join_metadata_distinct() ! {
	mut s := make_qp_schema_abc()!
	defer {
		s.destroy()
	}
	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         2
		max_string_bytes: 32
		nan_policy:       .allow_nan
	})!
	defer {
		bb.destroy()
	}
	bb.append_i64(0, 1)!
	bb.append_i64(1, 2)!
	bb.append_i64(2, 3)!
	mut batch := bb.finish()!
	defer {
		batch.destroy()
	}
	cfg := PlanConfig{
		max_nodes:      16
		max_expr_nodes: 16
		semantics:      PlanSemantics{
			nan_policy:      .ieee_754
			overflow_policy: .checked_error
		}
	}

	// SUM(a) AS s vs SUM(b) AS s must produce distinct PlanDescriptors
	mut p1 := scan_batch(&batch, cfg)!
	defer {
		p1.destroy()
	}
	mut p2 := scan_batch(&batch, cfg)!
	defer {
		p2.destroy()
	}
	keys_c := ['c']
	agg_a := [AggSpec{ kind: .sum, input_col: 'a', output_name: 's' }]
	agg_b := [AggSpec{ kind: .sum, input_col: 'b', output_name: 's' }]
	defer {
		unsafe {
			(&array(&keys_c)).free()
			agg_a.free()
			agg_b.free()
		}
	}
	p1.group_by(keys_c, agg_a)!
	p2.group_by(keys_c, agg_b)!
	mut d1 := p1.descriptor()!
	defer {
		d1.destroy()
	}
	mut d2 := p2.descriptor()!
	defer {
		d2.destroy()
	}
	assert d1.op_at(1)!.detail != d2.op_at(1)!.detail

	// Joins differing only in null_match must produce distinct PlanDescriptors
	mut j1 := scan_batch(&batch, cfg)!
	defer {
		j1.destroy()
	}
	mut j2 := scan_batch(&batch, cfg)!
	defer {
		j2.destroy()
	}
	mut jr := scan_batch(&batch, cfg)!
	defer {
		jr.destroy()
	}
	jkeys := ['a']
	defer {
		unsafe { (&array(&jkeys)).free() }
	}
	j1.join(&jr, JoinConfig{
		kind:         .inner
		on_left:      jkeys
		on_right:     jkeys
		null_match:   .sql_null_ne_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	})!
	j2.join(&jr, JoinConfig{
		kind:         .inner
		on_left:      jkeys
		on_right:     jkeys
		null_match:   .null_equals_null
		left_prefix:  'l_'
		right_prefix: 'r_'
	})!
	mut jd1 := j1.descriptor()!
	defer {
		jd1.destroy()
	}
	mut jd2 := j2.descriptor()!
	defer {
		jd2.destroy()
	}
	assert jd1.op_at(2)!.detail != jd2.op_at(2)!.detail
}

fn worker_alloc_arena_id() u64 {
	mut eb := new_expr_builder(ExprBuilderConfig{ max_nodes: 4, max_depth: 2 }) or {
		errors.destroy_error(err)
		return 0
	}
	id := eb.arena_id
	eb.destroy()
	return id
}

fn test_expr_builder_concurrent_arena_ids_tsan() {
	mut threads := []thread u64{cap: 4}
	for _ in 0 .. 4 {
		threads << spawn worker_alloc_arena_id()
	}
	mut ids := threads.wait()
	defer {
		unsafe {
			threads.free()
			ids.free()
		}
	}
	assert ids.len == 4
	for i in 0 .. ids.len {
		assert ids[i] != 0
		for j := i + 1; j < ids.len; j++ {
			assert ids[i] != ids[j]
		}
	}
}

fn test_expr_builder_dag_expansion_capped() ! {
	mut eb := new_expr_builder(ExprBuilderConfig{ max_nodes: 5, max_depth: 5 })!
	defer {
		eb.destroy()
	}
	n0 := eb.lit_i64(1)!
	n1 := eb.add(n0, n0)!
	n2 := eb.add(n1, n1)!
	n3 := eb.add(n2, n2)!
	n4 := eb.add(n3, n3)!
	if mut e := eb.build(n4) {
		e.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
}

fn test_optimizer_identity_projection_preserves_field_ids() ! {
	fields := [
		schema.FieldSpec{ id: 10, name: 'x', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 20, name: 'y', kind: .f64_t, requirement: .optional },
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('id_proj', schema.SchemaVersion{ major: 1 }, fields,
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
	bb.append_i64(0, 42)!
	bb.append_f64(1, 3.5)!
	mut batch := bb.finish()!
	defer {
		batch.destroy()
	}
	mut p := scan_batch(&batch, PlanConfig{
		max_nodes:      8
		max_expr_nodes: 8
		semantics:      PlanSemantics{
			nan_policy:      .ieee_754
			overflow_policy: .checked_error
		}
	})!
	defer {
		p.destroy()
	}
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
	mut s_before := p.output_schema()!
	defer {
		s_before.destroy()
	}
	mut s_after := opt.output_schema()!
	defer {
		s_after.destroy()
	}
	assert s_after.field_at(0)!.id == 10
	assert s_after.field_at(1)!.id == 20
	assert s_before.fingerprint()! == s_after.fingerprint()!
}
