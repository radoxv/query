module query

import base.errors
import kernels.bits as kbits
import math.bits as mbits
import query.columnar

struct FilterMaskResult {
mut:
	words    []u64
	selected int
}

fn (mut r FilterMaskResult) destroy() {
	if r.words.cap > 0 {
		unsafe { r.words.free() }
	}
	r.words = []u64{}
	r.selected = 0
}

@[inline]
fn mask_word_count(rows int) int {
	return if rows <= 0 { 0 } else { (rows + 63) / 64 }
}

@[inline]
fn mask_tail_bits(rows int) u64 {
	rem := rows & 63
	return if rem == 0 { max_u64 } else { (u64(1) << u64(rem)) - u64(1) }
}

fn flip_cmp_op(op ExprOp) ExprOp {
	return match op {
		.op_lt { .op_gt }
		.op_le { .op_ge }
		.op_gt { .op_lt }
		.op_ge { .op_le }
		else { op }
	}
}

@[inline]
fn col_entry_validity_word(cv &EvalColEntry, wi int) u64 {
	return match cv.kind {
		.bool_t { cv.col_bool.validity_word(wi) }
		.i32_t { cv.col_i32.validity_word(wi) }
		.i64_t { cv.col_i64.validity_word(wi) }
		.u64_t { cv.col_u64.validity_word(wi) }
		.f32_t { cv.col_f32.validity_word(wi) }
		.f64_t { cv.col_f64.validity_word(wi) }
		.string_t { cv.col_str.validity_word(wi) }
		else { u64(0) }
	}
}

fn resolve_expr_cols_for_mask(e &Expr, b &columnar.Batch, mut node_col_idx []int, mut col_views []EvalColEntry) ! {
	for ni in 0 .. e.nodes.len {
		if e.nodes[ni].op == .op_col {
			cidx := b.column_index(e.strings[e.nodes[ni].str_idx]) or {
				return errors.new_literal(err_column_not_found, .not_found, 'column not found')
			}
			node_col_idx[ni] = cidx
			if !col_views[cidx].resolved {
				fv := b.field_at(cidx) or {
					errors.destroy_error(err)
					return errors.new_literal(err_column_not_found, .not_found, 'field lookup failed')
				}
				col_views[cidx].kind = fv.kind
				match fv.kind {
					.bool_t { col_views[cidx].col_bool = b.bool_column_at(cidx)! }
					.i32_t { col_views[cidx].col_i32 = b.column_at[i32](cidx)! }
					.i64_t { col_views[cidx].col_i64 = b.column_at[i64](cidx)! }
					.u64_t { col_views[cidx].col_u64 = b.column_at[u64](cidx)! }
					.f32_t { col_views[cidx].col_f32 = b.column_at[f32](cidx)! }
					.f64_t { col_views[cidx].col_f64 = b.column_at[f64](cidx)! }
					.string_t { col_views[cidx].col_str = b.string_column_at(cidx)! }
					else {
						return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported column kind in expr')
					}
				}
				col_views[cidx].resolved = true
			}
		}
	}
}

fn eval_cmp_int_col_lit[T](cv &columnar.ColumnView[T], op ExprOp, lit T, active []u64, mut out_t []u64, mut out_v []u64) ! {
	vv := cv.values_view()!
	ptr := unsafe { &T(vv.raw_ptr()) }
	n_words := active.len
	for wi := 0; wi < n_words; wi++ {
		aw := active[wi]
		if aw == 0 {
			out_t[wi] = 0
			out_v[wi] = 0
			continue
		}
		vw := cv.validity_word(wi)
		valid_m := aw & vw
		out_v[wi] = valid_m
		if valid_m == 0 {
			out_t[wi] = 0
			continue
		}
		base := wi * 64
		mut tm := u64(0)
		if valid_m == max_u64 {
			match op {
				.op_eq {
					for b := 0; b < 64; b++ {
						if unsafe { ptr[base + b] } == lit {
							tm |= u64(1) << u64(b)
						}
					}
				}
				.op_ne {
					for b := 0; b < 64; b++ {
						if unsafe { ptr[base + b] } != lit {
							tm |= u64(1) << u64(b)
						}
					}
				}
				.op_lt {
					for b := 0; b < 64; b++ {
						if unsafe { ptr[base + b] } < lit {
							tm |= u64(1) << u64(b)
						}
					}
				}
				.op_le {
					for b := 0; b < 64; b++ {
						if unsafe { ptr[base + b] } <= lit {
							tm |= u64(1) << u64(b)
						}
					}
				}
				.op_gt {
					for b := 0; b < 64; b++ {
						if unsafe { ptr[base + b] } > lit {
							tm |= u64(1) << u64(b)
						}
					}
				}
				.op_ge {
					for b := 0; b < 64; b++ {
						if unsafe { ptr[base + b] } >= lit {
							tm |= u64(1) << u64(b)
						}
					}
				}
				else {}
			}
		} else {
			mut m := valid_m
			match op {
				.op_eq {
					for m != 0 {
						tz := mbits.trailing_zeros_64(m)
						if unsafe { ptr[base + tz] } == lit {
							tm |= u64(1) << u64(tz)
						}
						m &= m - 1
					}
				}
				.op_ne {
					for m != 0 {
						tz := mbits.trailing_zeros_64(m)
						if unsafe { ptr[base + tz] } != lit {
							tm |= u64(1) << u64(tz)
						}
						m &= m - 1
					}
				}
				.op_lt {
					for m != 0 {
						tz := mbits.trailing_zeros_64(m)
						if unsafe { ptr[base + tz] } < lit {
							tm |= u64(1) << u64(tz)
						}
						m &= m - 1
					}
				}
				.op_le {
					for m != 0 {
						tz := mbits.trailing_zeros_64(m)
						if unsafe { ptr[base + tz] } <= lit {
							tm |= u64(1) << u64(tz)
						}
						m &= m - 1
					}
				}
				.op_gt {
					for m != 0 {
						tz := mbits.trailing_zeros_64(m)
						if unsafe { ptr[base + tz] } > lit {
							tm |= u64(1) << u64(tz)
						}
						m &= m - 1
					}
				}
				.op_ge {
					for m != 0 {
						tz := mbits.trailing_zeros_64(m)
						if unsafe { ptr[base + tz] } >= lit {
							tm |= u64(1) << u64(tz)
						}
						m &= m - 1
					}
				}
				else {}
			}
		}
		out_t[wi] = tm
	}
}

fn eval_cmp_f64_col_lit(cv &columnar.ColumnView[f64], op ExprOp, lit f64, sem PlanSemantics, active []u64, mut out_t []u64, mut out_v []u64) ! {
	if sem.nan_policy == .reject_nan && !is_finite_f64(lit) {
		if kbits.find_first_set_u64_slice(active) != none {
			return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f64 literal under reject_nan')
		}
		return
	}
	vv := cv.values_view()!
	ptr := unsafe { &f64(vv.raw_ptr()) }
	n_words := active.len
	for wi := 0; wi < n_words; wi++ {
		aw := active[wi]
		if aw == 0 {
			out_t[wi] = 0
			out_v[wi] = 0
			continue
		}
		vw := cv.validity_word(wi)
		valid_m := aw & vw
		out_v[wi] = valid_m
		if valid_m == 0 {
			out_t[wi] = 0
			continue
		}
		base := wi * 64
		mut tm := u64(0)
		if sem.nan_policy == .ieee_754 {
			if valid_m == max_u64 {
				match op {
					.op_eq {
						for b := 0; b < 64; b++ {
							if unsafe { ptr[base + b] } == lit {
								tm |= u64(1) << u64(b)
							}
						}
					}
					.op_ne {
						for b := 0; b < 64; b++ {
							if unsafe { ptr[base + b] } != lit {
								tm |= u64(1) << u64(b)
							}
						}
					}
					.op_lt {
						for b := 0; b < 64; b++ {
							if unsafe { ptr[base + b] } < lit {
								tm |= u64(1) << u64(b)
							}
						}
					}
					.op_le {
						for b := 0; b < 64; b++ {
							if unsafe { ptr[base + b] } <= lit {
								tm |= u64(1) << u64(b)
							}
						}
					}
					.op_gt {
						for b := 0; b < 64; b++ {
							if unsafe { ptr[base + b] } > lit {
								tm |= u64(1) << u64(b)
							}
						}
					}
					.op_ge {
						for b := 0; b < 64; b++ {
							if unsafe { ptr[base + b] } >= lit {
								tm |= u64(1) << u64(b)
							}
						}
					}
					else {}
				}
			} else {
				mut m := valid_m
				match op {
					.op_eq {
						for m != 0 {
							tz := mbits.trailing_zeros_64(m)
							if unsafe { ptr[base + tz] } == lit {
								tm |= u64(1) << u64(tz)
							}
							m &= m - 1
						}
					}
					.op_ne {
						for m != 0 {
							tz := mbits.trailing_zeros_64(m)
							if unsafe { ptr[base + tz] } != lit {
								tm |= u64(1) << u64(tz)
							}
							m &= m - 1
						}
					}
					.op_lt {
						for m != 0 {
							tz := mbits.trailing_zeros_64(m)
							if unsafe { ptr[base + tz] } < lit {
								tm |= u64(1) << u64(tz)
							}
							m &= m - 1
						}
					}
					.op_le {
						for m != 0 {
							tz := mbits.trailing_zeros_64(m)
							if unsafe { ptr[base + tz] } <= lit {
								tm |= u64(1) << u64(tz)
							}
							m &= m - 1
						}
					}
					.op_gt {
						for m != 0 {
							tz := mbits.trailing_zeros_64(m)
							if unsafe { ptr[base + tz] } > lit {
								tm |= u64(1) << u64(tz)
							}
							m &= m - 1
						}
					}
					.op_ge {
						for m != 0 {
							tz := mbits.trailing_zeros_64(m)
							if unsafe { ptr[base + tz] } >= lit {
								tm |= u64(1) << u64(tz)
							}
							m &= m - 1
						}
					}
					else {}
				}
			}
		} else {
			mut m := valid_m
			for m != 0 {
				tz := mbits.trailing_zeros_64(m)
				val := unsafe { ptr[base + tz] }
				if sem.nan_policy == .reject_nan && !is_finite_f64(val) {
					return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f64 under reject_nan')
				}
				c := compare_f64_total(val, lit)
				ok := match op {
					.op_eq { c == 0 }
					.op_ne { c != 0 }
					.op_lt { c < 0 }
					.op_le { c <= 0 }
					.op_gt { c > 0 }
					.op_ge { c >= 0 }
					else { false }
				}
				if ok {
					tm |= u64(1) << u64(tz)
				}
				m &= m - 1
			}
		}
		out_t[wi] = tm
	}
}

fn eval_cmp_f32_col_lit(cv &columnar.ColumnView[f32], op ExprOp, lit f32, sem PlanSemantics, active []u64, mut out_t []u64, mut out_v []u64) ! {
	if sem.nan_policy == .reject_nan && !is_finite_f32(lit) {
		if kbits.find_first_set_u64_slice(active) != none {
			return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f32 literal under reject_nan')
		}
		return
	}
	vv := cv.values_view()!
	ptr := unsafe { &f32(vv.raw_ptr()) }
	n_words := active.len
	for wi := 0; wi < n_words; wi++ {
		aw := active[wi]
		if aw == 0 {
			out_t[wi] = 0
			out_v[wi] = 0
			continue
		}
		vw := cv.validity_word(wi)
		valid_m := aw & vw
		out_v[wi] = valid_m
		if valid_m == 0 {
			out_t[wi] = 0
			continue
		}
		base := wi * 64
		mut tm := u64(0)
		mut m := valid_m
		if sem.nan_policy == .ieee_754 {
			for m != 0 {
				tz := mbits.trailing_zeros_64(m)
				val := unsafe { ptr[base + tz] }
				ok := match op {
					.op_eq { val == lit }
					.op_ne { val != lit }
					.op_lt { val < lit }
					.op_le { val <= lit }
					.op_gt { val > lit }
					.op_ge { val >= lit }
					else { false }
				}
				if ok {
					tm |= u64(1) << u64(tz)
				}
				m &= m - 1
			}
		} else {
			for m != 0 {
				tz := mbits.trailing_zeros_64(m)
				val := unsafe { ptr[base + tz] }
				if sem.nan_policy == .reject_nan && !is_finite_f32(val) {
					return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f32 under reject_nan')
				}
				c := compare_f64_total(f64(val), f64(lit))
				ok := match op {
					.op_eq { c == 0 }
					.op_ne { c != 0 }
					.op_lt { c < 0 }
					.op_le { c <= 0 }
					.op_gt { c > 0 }
					.op_ge { c >= 0 }
					else { false }
				}
				if ok {
					tm |= u64(1) << u64(tz)
				}
				m &= m - 1
			}
		}
		out_t[wi] = tm
	}
}

fn eval_cmp_int_col_col[T](ca &columnar.ColumnView[T], cb &columnar.ColumnView[T], op ExprOp, active []u64, mut out_t []u64, mut out_v []u64) ! {
	va := ca.values_view()!
	vb := cb.values_view()!
	pa := unsafe { &T(va.raw_ptr()) }
	pb := unsafe { &T(vb.raw_ptr()) }
	n_words := active.len
	for wi := 0; wi < n_words; wi++ {
		aw := active[wi]
		if aw == 0 {
			out_t[wi] = 0
			out_v[wi] = 0
			continue
		}
		valid_m := aw & ca.validity_word(wi) & cb.validity_word(wi)
		out_v[wi] = valid_m
		if valid_m == 0 {
			out_t[wi] = 0
			continue
		}
		base := wi * 64
		mut tm := u64(0)
		mut m := valid_m
		for m != 0 {
			tz := mbits.trailing_zeros_64(m)
			a := unsafe { pa[base + tz] }
			b := unsafe { pb[base + tz] }
			ok := match op {
				.op_eq { a == b }
				.op_ne { a != b }
				.op_lt { a < b }
				.op_le { a <= b }
				.op_gt { a > b }
				.op_ge { a >= b }
				else { false }
			}
			if ok {
				tm |= u64(1) << u64(tz)
			}
			m &= m - 1
		}
		out_t[wi] = tm
	}
}

fn eval_bool_expr_mask_scalar_ctz(e &Expr, idx int, node_col_idx []int, col_views []EvalColEntry, sem PlanSemantics, active []u64, mut out_t []u64, mut out_v []u64) ! {
	n_words := active.len
	for wi := 0; wi < n_words; wi++ {
		aw := active[wi]
		if aw == 0 {
			out_t[wi] = 0
			out_v[wi] = 0
			continue
		}
		base := wi * 64
		mut tm := u64(0)
		mut vm := u64(0)
		mut m := aw
		for m != 0 {
			tz := mbits.trailing_zeros_64(m)
			v := eval_expr_node(e, idx, node_col_idx, col_views, base + tz, sem)!
			if !v.is_null {
				bit := u64(1) << u64(tz)
				vm |= bit
				if v.bool_v {
					tm |= bit
				}
			}
			m &= m - 1
		}
		out_t[wi] = tm
		out_v[wi] = vm
	}
}

fn try_eval_cmp_fast(e &Expr, op ExprOp, left_idx int, right_idx int, node_col_idx []int, col_views []EvalColEntry, sem PlanSemantics, active []u64, mut out_t []u64, mut out_v []u64) !bool {
	ln := e.nodes[left_idx]
	rn := e.nodes[right_idx]

	if ln.op == .op_col && rn.op == .op_lit {
		cidx := node_col_idx[left_idx]
		cv := &col_views[cidx]
		if rn.scalar.k == .null_val {
			if sem.nan_policy == .reject_nan && (cv.kind == .f32_t || cv.kind == .f64_t) {
				return false
			}
			for wi := 0; wi < active.len; wi++ {
				out_t[wi] = 0
				out_v[wi] = 0
			}
			return true
		}
		match cv.kind {
			.i32_t {
				if rn.scalar.k == .i32_val {
					eval_cmp_int_col_lit[i32](&cv.col_i32, op, rn.scalar.i32_v, active, mut
						out_t, mut out_v)!
					return true
				}
			}
			.i64_t {
				if rn.scalar.k == .i64_val {
					eval_cmp_int_col_lit[i64](&cv.col_i64, op, rn.scalar.i64_v, active, mut
						out_t, mut out_v)!
					return true
				}
			}
			.u64_t {
				if rn.scalar.k == .u64_val {
					eval_cmp_int_col_lit[u64](&cv.col_u64, op, rn.scalar.u64_v, active, mut
						out_t, mut out_v)!
					return true
				}
			}
			.f32_t {
				if rn.scalar.k == .f32_val {
					eval_cmp_f32_col_lit(&cv.col_f32, op, rn.scalar.f32_v, sem, active, mut
						out_t, mut out_v)!
					return true
				}
			}
			.f64_t {
				if rn.scalar.k == .f64_val {
					eval_cmp_f64_col_lit(&cv.col_f64, op, rn.scalar.f64_v, sem, active, mut
						out_t, mut out_v)!
					return true
				}
			}
			.bool_t {
				if rn.scalar.k == .bool_val && (op == .op_eq || op == .op_ne) {
					want_true := (op == .op_eq && rn.scalar.bool_v)
						|| (op == .op_ne && !rn.scalar.bool_v)
					for wi := 0; wi < active.len; wi++ {
						aw := active[wi]
						if aw == 0 {
							out_t[wi] = 0
							out_v[wi] = 0
							continue
						}
						vm := aw & cv.col_bool.validity_word(wi)
						bv := cv.col_bool.bits_word(wi)
						out_v[wi] = vm
						out_t[wi] = if want_true { vm & bv } else { vm & (~bv) }
					}
					return true
				}
			}
			.string_t {
				if rn.scalar.k == .string_val && (op == .op_eq || op == .op_ne) {
					target := e.strings[rn.str_idx]
					want_eq := op == .op_eq
					for wi := 0; wi < active.len; wi++ {
						aw := active[wi]
						if aw == 0 {
							out_t[wi] = 0
							out_v[wi] = 0
							continue
						}
						vm := aw & cv.col_str.validity_word(wi)
						out_v[wi] = vm
						if vm == 0 {
							out_t[wi] = 0
							continue
						}
						base := wi * 64
						mut tm := u64(0)
						mut m := vm
						for m != 0 {
							tz := mbits.trailing_zeros_64(m)
							ts, valid := cv.col_str.at(base + tz)!
							if valid && (ts.equals_str(target) == want_eq) {
								tm |= u64(1) << u64(tz)
							}
							m &= m - 1
						}
						out_t[wi] = tm
					}
					return true
				}
			}
			else {}
		}
		return false
	}

	if ln.op == .op_lit && rn.op == .op_col {
		return try_eval_cmp_fast(e, flip_cmp_op(op), right_idx, left_idx, node_col_idx,
			col_views, sem, active, mut out_t, mut out_v)
	}

	if ln.op == .op_col && rn.op == .op_col {
		cidx_l := node_col_idx[left_idx]
		cidx_r := node_col_idx[right_idx]
		cl := &col_views[cidx_l]
		cr := &col_views[cidx_r]
		if cl.kind != cr.kind {
			return false
		}
		match cl.kind {
			.i32_t {
				eval_cmp_int_col_col[i32](&cl.col_i32, &cr.col_i32, op, active, mut out_t, mut
					out_v)!
				return true
			}
			.i64_t {
				eval_cmp_int_col_col[i64](&cl.col_i64, &cr.col_i64, op, active, mut out_t, mut
					out_v)!
				return true
			}
			.u64_t {
				eval_cmp_int_col_col[u64](&cl.col_u64, &cr.col_u64, op, active, mut out_t, mut
					out_v)!
				return true
			}
			.bool_t {
				if op == .op_eq || op == .op_ne {
					for wi := 0; wi < active.len; wi++ {
						aw := active[wi]
						if aw == 0 {
							out_t[wi] = 0
							out_v[wi] = 0
							continue
						}
						vm := aw & cl.col_bool.validity_word(wi) & cr.col_bool.validity_word(wi)
						ba := cl.col_bool.bits_word(wi)
						bb := cr.col_bool.bits_word(wi)
						out_v[wi] = vm
						out_t[wi] = if op == .op_eq { vm & (~(ba ^ bb)) } else { vm & (ba ^ bb) }
					}
					return true
				}
			}
			else {}
		}
	}
	return false
}

fn eval_bool_expr_mask(e &Expr, idx int, node_col_idx []int, col_views []EvalColEntry, sem PlanSemantics, active []u64, mut out_t []u64, mut out_v []u64) ! {
	n := e.nodes[idx]
	n_words := active.len
	match n.op {
		.op_lit {
			match n.scalar.k {
				.bool_val {
					for wi := 0; wi < n_words; wi++ {
						aw := active[wi]
						out_v[wi] = aw
						out_t[wi] = if n.scalar.bool_v { aw } else { u64(0) }
					}
					return
				}
				.null_val {
					for wi := 0; wi < n_words; wi++ {
						out_v[wi] = 0
						out_t[wi] = 0
					}
					return
				}
				else {}
			}
		}
		.op_col {
			cidx := node_col_idx[idx]
			cv := &col_views[cidx]
			if cv.kind == .bool_t {
				for wi := 0; wi < n_words; wi++ {
					aw := active[wi]
					if aw == 0 {
						out_v[wi] = 0
						out_t[wi] = 0
						continue
					}
					vm := aw & cv.col_bool.validity_word(wi)
					out_v[wi] = vm
					out_t[wi] = vm & cv.col_bool.bits_word(wi)
				}
				return
			}
		}
		.op_is_null, .op_is_not_null {
			ln := e.nodes[n.left]
			if ln.op == .op_col {
				cidx := node_col_idx[n.left]
				cv := &col_views[cidx]
				if !(sem.nan_policy == .reject_nan && (cv.kind == .f32_t || cv.kind == .f64_t)) {
					want_null := n.op == .op_is_null
					for wi := 0; wi < n_words; wi++ {
						aw := active[wi]
						if aw == 0 {
							out_v[wi] = 0
							out_t[wi] = 0
							continue
						}
						cvw := col_entry_validity_word(cv, wi)
						out_v[wi] = aw
						out_t[wi] = if want_null { (~cvw) & aw } else { cvw & aw }
					}
					return
				}
			}
		}
		.op_not {
			mut left_t := []u64{len: n_words, cap: n_words}
			mut left_v := []u64{len: n_words, cap: n_words}
			defer {
				unsafe {
					left_t.free()
					left_v.free()
				}
			}
			eval_bool_expr_mask(e, n.left, node_col_idx, col_views, sem, active, mut left_t, mut
				left_v)!
			for wi := 0; wi < n_words; wi++ {
				vm := left_v[wi] & active[wi]
				out_v[wi] = vm
				out_t[wi] = (~left_t[wi]) & vm
			}
			return
		}
		.op_and {
			// When both branches are fallible, scan active rows in ascending order to
			// preserve exact first-error precedence between left(row_b) and right(row_a).
			if expr_node_is_fallible(e, n.left, sem) && expr_node_is_fallible(e, n.right, sem) {
				eval_bool_expr_mask_scalar_ctz(e, idx, node_col_idx, col_views, sem, active, mut
					out_t, mut out_v)!
				return
			}
			mut left_t := []u64{len: n_words, cap: n_words}
			mut left_v := []u64{len: n_words, cap: n_words}
			mut r_active := []u64{len: n_words, cap: n_words}
			mut right_t := []u64{len: n_words, cap: n_words}
			mut right_v := []u64{len: n_words, cap: n_words}
			defer {
				unsafe {
					left_t.free()
					left_v.free()
					r_active.free()
					right_t.free()
					right_v.free()
				}
			}
			eval_bool_expr_mask(e, n.left, node_col_idx, col_views, sem, active, mut left_t, mut
				left_v)!
			for wi := 0; wi < n_words; wi++ {
				l_false := left_v[wi] & (~left_t[wi])
				r_active[wi] = active[wi] & (~l_false)
			}
			if kbits.find_first_set_u64_slice(r_active) != none {
				eval_bool_expr_mask(e, n.right, node_col_idx, col_views, sem, r_active, mut
					right_t, mut right_v)!
			}
			for wi := 0; wi < n_words; wi++ {
				aw := active[wi]
				l_false := left_v[wi] & (~left_t[wi])
				r_false := right_v[wi] & (~right_t[wi])
				both_true := (left_v[wi] & left_t[wi]) & (right_v[wi] & right_t[wi])
				out_t[wi] = both_true & aw
				out_v[wi] = (both_true | l_false | r_false) & aw
			}
			return
		}
		.op_or {
			if expr_node_is_fallible(e, n.left, sem) && expr_node_is_fallible(e, n.right, sem) {
				eval_bool_expr_mask_scalar_ctz(e, idx, node_col_idx, col_views, sem, active, mut
					out_t, mut out_v)!
				return
			}
			mut left_t := []u64{len: n_words, cap: n_words}
			mut left_v := []u64{len: n_words, cap: n_words}
			mut r_active := []u64{len: n_words, cap: n_words}
			mut right_t := []u64{len: n_words, cap: n_words}
			mut right_v := []u64{len: n_words, cap: n_words}
			defer {
				unsafe {
					left_t.free()
					left_v.free()
					r_active.free()
					right_t.free()
					right_v.free()
				}
			}
			eval_bool_expr_mask(e, n.left, node_col_idx, col_views, sem, active, mut left_t, mut
				left_v)!
			for wi := 0; wi < n_words; wi++ {
				l_true := left_v[wi] & left_t[wi]
				r_active[wi] = active[wi] & (~l_true)
			}
			if kbits.find_first_set_u64_slice(r_active) != none {
				eval_bool_expr_mask(e, n.right, node_col_idx, col_views, sem, r_active, mut
					right_t, mut right_v)!
			}
			for wi := 0; wi < n_words; wi++ {
				aw := active[wi]
				l_true := left_v[wi] & left_t[wi]
				r_true := right_v[wi] & right_t[wi]
				both_false := (left_v[wi] & (~left_t[wi])) & (right_v[wi] & (~right_t[wi]))
				out_t[wi] = (l_true | r_true) & aw
				out_v[wi] = (l_true | r_true | both_false) & aw
			}
			return
		}
		.op_eq, .op_ne, .op_lt, .op_le, .op_gt, .op_ge {
			handled := try_eval_cmp_fast(e, n.op, n.left, n.right, node_col_idx, col_views,
				sem, active, mut out_t, mut out_v)!
			if handled {
				return
			}
		}
		else {}
	}
	eval_bool_expr_mask_scalar_ctz(e, idx, node_col_idx, col_views, sem, active, mut out_t, mut
		out_v)!
}

fn eval_filter_mask_words(preds []Expr, b &columnar.Batch, sem PlanSemantics) !FilterMaskResult {
	sem.validate()!
	if b == unsafe { nil } || !b.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	rc := b.row_count()
	if rc == 0 {
		return FilterMaskResult{
			words:    []u64{}
			selected: 0
		}
	}
	n_words := mask_word_count(rc)
	mut active := []u64{len: n_words, cap: n_words, init: max_u64}
	active[n_words - 1] &= mask_tail_bits(rc)
	mut ok := false
	defer {
		if !ok && active.cap > 0 {
			unsafe { active.free() }
		}
	}
	if preds.len == 0 {
		ok = true
		return FilterMaskResult{
			words:    active
			selected: rc
		}
	}
	mut col_views := []EvalColEntry{len: b.column_count(), cap: b.column_count()}
	mut res_t := []u64{len: n_words, cap: n_words}
	mut res_v := []u64{len: n_words, cap: n_words}
	defer {
		if col_views.cap > 0 {
			unsafe { col_views.free() }
		}
		unsafe {
			res_t.free()
			res_v.free()
		}
	}

	mut max_nodes := 1
	for pi in 0 .. preds.len {
		if !preds[pi].is_valid() {
			return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized filter predicate')
		}
		if preds[pi].nodes.len > max_nodes {
			max_nodes = preds[pi].nodes.len
		}
	}
	mut node_col_idx := []int{len: max_nodes, cap: max_nodes, init: -1}
	defer {
		unsafe { node_col_idx.free() }
	}

	mut total_sel := u64(rc)
	for pi in 0 .. preds.len {
		pred := &preds[pi]
		for ni in 0 .. pred.nodes.len {
			node_col_idx[ni] = -1
		}
		resolve_expr_cols_for_mask(pred, b, mut node_col_idx, mut col_views)!
		eval_bool_expr_mask(pred, pred.root, node_col_idx, col_views, sem, active, mut res_t, mut
			res_v)!
		// Top-level filter keeps ONLY rows evaluating to TRUE (valid=1 && true=1); FALSE and NULL are dropped.
		kbits.bitwise_and_into(mut res_t, res_t, res_v, .allow_overlap) or {
			errors.destroy_error(err)
			for wi := 0; wi < n_words; wi++ {
				res_t[wi] &= res_v[wi]
			}
		}
		kbits.bitwise_and_into(mut active, active, res_t, .allow_overlap) or {
			errors.destroy_error(err)
			for wi := 0; wi < n_words; wi++ {
				active[wi] &= res_t[wi]
			}
		}
		active[n_words - 1] &= mask_tail_bits(rc)
		total_sel = kbits.popcount_u64_slice(active)
		if total_sel == 0 {
			break
		}
	}
	ok = true
	return FilterMaskResult{
		words:    active
		selected: int(total_sel)
	}
}
