module query

import base.context as bctx
import base.errors
import base.resources
import codec.schema
import collections.hash
import kernels
import kernels.stats
import math
import query.columnar

// AggState holds a single partial aggregate accumulator supporting exact
// associative merge (128-bit integer accumulators for sum; Chan/Pebay via
// kernels.stats.Moments for avg/variance).
// Single owner; call destroy() idempotently under -gc none.
pub struct AggState {
mut:
	kind           AggKind
	input_kind     schema.FieldKind
	nan_pol        NaNComparePolicy
	ovf_pol        OverflowPolicy
	cnt            u64
	sum_i128_hi    i64
	sum_i128_lo    u64
	sum_u128_hi    u64
	sum_u128_lo    u64
	sum_f64        f64
	has_minmax     bool
	min_i64        i64
	max_i64        i64
	min_u64        u64
	max_u64        u64
	min_f64        f64
	max_f64        f64
	min_bool       bool
	max_bool       bool
	min_str        string
	max_str        string
	moments        stats.Moments
	has_int_origin bool
	int_origin_i64 i64
	int_origin_u64 u64
	shifted_mean   f64
	shifted_m2     f64
	initialized    bool
}

fn agg_kind_accepts_input(kind AggKind, input_kind schema.FieldKind) bool {
	return match kind {
		.count_all {
			true
		}
		.count {
			input_kind != .unset
		}
		.sum, .avg, .variance_pop, .variance_sample {
			input_kind in [.i32_t, .i64_t, .u64_t, .f32_t, .f64_t]
		}
		.min, .max {
			input_kind in [.i32_t, .i64_t, .u64_t, .f32_t, .f64_t, .bool_t, .string_t]
		}
		.unset {
			false
		}
	}
}

// new_agg_state constructs an initialized AggState for kind and input_kind under explicit policies.
pub fn new_agg_state(kind AggKind, input_kind schema.FieldKind, nan_policy NaNComparePolicy, overflow_policy OverflowPolicy) !AggState {
	if kind == .unset || nan_policy == .unset || overflow_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'aggregate policies must not be unset')
	}
	if !agg_kind_accepts_input(kind, input_kind) {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'aggregate kind incompatible with input field kind')
	}
	mut moments := stats.Moments{}
	if kind in [.avg, .variance_pop, .variance_sample] {
		kpol := if nan_policy == .reject_nan {
			kernels.NanPolicy.reject
		} else {
			kernels.NanPolicy.propagate
		}
		moments = stats.new_moments(kpol) or {
			errors.destroy_error(err)
			return errors.new_literal(err_invalid_config, .invalid_input, 'failed to init moments')
		}
	}
	return AggState{
		kind:        kind
		input_kind:  input_kind
		nan_pol:     nan_policy
		ovf_pol:     overflow_policy
		moments:     moments
		initialized: true
	}
}

fn i64_diff_f64(a i64, b i64) f64 {
	if a >= b {
		return f64(u64(a) - u64(b))
	}
	return -f64(u64(b) - u64(a))
}

fn u64_diff_f64(a u64, b u64) f64 {
	if a >= b {
		return f64(a - b)
	}
	return -f64(b - a)
}

fn div_u128_by_u64(hi u64, lo u64, d u64) (u64, u64) {
	mut rem := hi
	mut q := u64(0)
	for bit := 63; bit >= 0; bit-- {
		carry := rem >> 63
		rem = (rem << 1) | ((lo >> u64(bit)) & 1)
		if carry != 0 || rem >= d {
			rem -= d
			q |= u64(1) << u64(bit)
		}
	}
	return q, rem
}

fn exact_avg_i128(hi i64, lo u64, cnt u64) f64 {
	mut neg := false
	mut uhi := u64(hi)
	mut ulo := lo
	if hi < 0 {
		neg = true
		ulo = ~lo + 1
		uhi = ~u64(hi) + if ulo == 0 { u64(1) } else { u64(0) }
	}
	q, rem := div_u128_by_u64(uhi, ulo, cnt)
	val := f64(q) + f64(rem) / f64(cnt)
	return if neg { -val } else { val }
}

fn exact_avg_u128(hi u64, lo u64, cnt u64) f64 {
	q, rem := div_u128_by_u64(hi, lo, cnt)
	return f64(q) + f64(rem) / f64(cnt)
}

fn (mut s AggState) add_i128(v i64) {
	lo_add := u64(v)
	new_lo := s.sum_i128_lo + lo_add
	carry := if new_lo < s.sum_i128_lo { u64(1) } else { u64(0) }
	hi_add := if v < 0 { u64(i64(-1)) } else { u64(0) }
	s.sum_i128_hi = i64(u64(s.sum_i128_hi) + hi_add + carry)
	s.sum_i128_lo = new_lo
}

fn (mut s AggState) add_u128(v u64) {
	new_lo := s.sum_u128_lo + v
	carry := if new_lo < s.sum_u128_lo { u64(1) } else { u64(0) }
	s.sum_u128_hi = s.sum_u128_hi + carry
	s.sum_u128_lo = new_lo
}

// update_i64 folds a signed 64-bit integer using a widened exact 128-bit accumulator for sum.
pub fn (mut s AggState) update_i64(v i64) ! {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized agg state')
	}
	if s.cnt == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'aggregate count overflow')
	}
	if s.kind == .count_all || s.kind == .count {
		s.cnt++
		return
	}
	if s.input_kind !in [.i32_t, .i64_t] {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'agg state expects non-i64 input')
	}
	if s.input_kind == .i32_t && (v < i64(min_i32) || v > i64(max_i32)) {
		return errors.new_literal(err_overflow, .invalid_input, 'value out of i32 range for aggregate')
	}
	match s.kind {
		.sum {
			s.add_i128(v)
		}
		.min {
			if !s.has_minmax || v < s.min_i64 {
				s.min_i64 = v
				s.has_minmax = true
			}
		}
		.max {
			if !s.has_minmax || v > s.max_i64 {
				s.max_i64 = v
				s.has_minmax = true
			}
		}
		.avg, .variance_pop, .variance_sample {
			if s.input_kind == .i64_t {
				if s.kind == .avg {
					s.add_i128(v)
				}
				if !s.has_int_origin {
					s.has_int_origin = true
					s.int_origin_i64 = v
					s.shifted_mean = 0.0
					s.shifted_m2 = 0.0
				} else {
					x := i64_diff_f64(v, s.int_origin_i64)
					new_n := s.cnt + 1
					delta := x - s.shifted_mean
					new_mean := s.shifted_mean + delta / f64(new_n)
					delta2 := x - new_mean
					s.shifted_m2 += delta * delta2
					s.shifted_mean = new_mean
				}
			} else {
				s.moments.add(f64(v)) or {
					errors.destroy_error(err)
					return errors.new_literal(err_non_finite, .invalid_input, 'moments add failed')
				}
			}
		}
		else {}
	}
	s.cnt++
}

// update_u64 folds an unsigned 64-bit integer using a widened exact 128-bit accumulator for sum.
pub fn (mut s AggState) update_u64(v u64) ! {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized agg state')
	}
	if s.cnt == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'aggregate count overflow')
	}
	if s.kind == .count_all || s.kind == .count {
		s.cnt++
		return
	}
	if s.input_kind != .u64_t {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'agg state expects non-u64 input')
	}
	match s.kind {
		.sum {
			s.add_u128(v)
		}
		.min {
			if !s.has_minmax || v < s.min_u64 {
				s.min_u64 = v
				s.has_minmax = true
			}
		}
		.max {
			if !s.has_minmax || v > s.max_u64 {
				s.max_u64 = v
				s.has_minmax = true
			}
		}
		.avg, .variance_pop, .variance_sample {
			if s.kind == .avg {
				s.add_u128(v)
			}
			if !s.has_int_origin {
				s.has_int_origin = true
				s.int_origin_u64 = v
				s.shifted_mean = 0.0
				s.shifted_m2 = 0.0
			} else {
				x := u64_diff_f64(v, s.int_origin_u64)
				new_n := s.cnt + 1
				delta := x - s.shifted_mean
				new_mean := s.shifted_mean + delta / f64(new_n)
				delta2 := x - new_mean
				s.shifted_m2 += delta * delta2
				s.shifted_mean = new_mean
			}
		}
		else {}
	}
	s.cnt++
}

// update_f64 folds a 64-bit float obeying s's NaNComparePolicy (backed by kernels.stats.Moments for avg/variance).
pub fn (mut s AggState) update_f64(v f64) ! {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized agg state')
	}
	if s.cnt == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'aggregate count overflow')
	}
	if s.nan_pol == .reject_nan && !is_finite_f64(v) {
		return errors.new_literal(err_non_finite, .invalid_input, 'non-finite float rejected in aggregate')
	}
	if s.kind == .count_all || s.kind == .count {
		s.cnt++
		return
	}
	if s.input_kind !in [.f32_t, .f64_t] {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'agg state expects non-float input')
	}
	if s.input_kind == .f32_t && s.nan_pol == .reject_nan && !is_finite_f32(f32(v)) {
		return errors.new_literal(err_non_finite, .invalid_input, 'float overflows f32 in aggregate')
	}
	match s.kind {
		.sum {
			s.sum_f64 += v
		}
		.min {
			if !s.has_minmax || compare_f64_total(v, s.min_f64) < 0 {
				s.min_f64 = v
				s.has_minmax = true
			}
		}
		.max {
			if !s.has_minmax || compare_f64_total(v, s.max_f64) > 0 {
				s.max_f64 = v
				s.has_minmax = true
			}
		}
		.avg, .variance_pop, .variance_sample {
			s.moments.add(v) or {
				errors.destroy_error(err)
				return errors.new_literal(err_non_finite, .invalid_input, 'moments add failed')
			}
		}
		else {}
	}
	s.cnt++
}

// update_bool folds a boolean value (supported for count_all, count, min, max).
pub fn (mut s AggState) update_bool(v bool) ! {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized agg state')
	}
	if s.cnt == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'aggregate count overflow')
	}
	if s.kind == .count_all || s.kind == .count {
		s.cnt++
		return
	}
	if s.input_kind != .bool_t {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'agg state expects non-bool input')
	}
	match s.kind {
		.min {
			if !s.has_minmax || (!v && s.min_bool) {
				s.min_bool = v
				s.has_minmax = true
			}
		}
		.max {
			if !s.has_minmax || (v && !s.max_bool) {
				s.max_bool = v
				s.has_minmax = true
			}
		}
		else {}
	}
	s.cnt++
}

// update_string folds a UTF-8 string value (supported for count_all, count, min, max).
pub fn (mut s AggState) update_string(v string) ! {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized agg state')
	}
	if s.cnt == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'aggregate count overflow')
	}
	if s.kind == .count_all || s.kind == .count {
		s.cnt++
		return
	}
	if s.input_kind != .string_t {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'agg state expects non-string input')
	}
	match s.kind {
		.min {
			if !s.has_minmax || v < s.min_str {
				if s.has_minmax && s.min_str.len > 0 {
					unsafe { s.min_str.free() }
				}
				s.min_str = clone_owned_str(v)
				s.has_minmax = true
			}
		}
		.max {
			if !s.has_minmax || v > s.max_str {
				if s.has_minmax && s.max_str.len > 0 {
					unsafe { s.max_str.free() }
				}
				s.max_str = clone_owned_str(v)
				s.has_minmax = true
			}
		}
		else {}
	}
	s.cnt++
}

// update_null folds a NULL observation (incrementing count_all only).
pub fn (mut s AggState) update_null() ! {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized agg state')
	}
	if s.kind == .count_all {
		if s.cnt == max_u64 {
			return errors.new_literal(err_overflow, .invalid_input, 'aggregate count overflow')
		}
		s.cnt++
	}
}

// merge combines s and other associatively without mutating either operand.
pub fn (s &AggState) merge(other &AggState) !AggState {
	if !s.initialized || other == unsafe { nil } || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized agg state')
	}
	if s.kind != other.kind || s.input_kind != other.input_kind || s.nan_pol != other.nan_pol
		|| s.ovf_pol != other.ovf_pol {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'incompatible agg states in merge')
	}
	if s.ovf_pol == .checked_error && s.cnt > max_u64 - other.cnt {
		return errors.new_literal(err_overflow, .invalid_input, 'aggregate count overflow')
	}
	mut out := new_agg_state(s.kind, s.input_kind, s.nan_pol, s.ovf_pol)!
	mut ok := false
	defer {
		if !ok {
			out.destroy()
		}
	}
	out.cnt = s.cnt + other.cnt
	match s.kind {
		.count_all, .count {}
		.sum {
			match s.input_kind {
				.i32_t, .i64_t {
					new_lo := s.sum_i128_lo + other.sum_i128_lo
					carry := if new_lo < s.sum_i128_lo { u64(1) } else { u64(0) }
					out.sum_i128_hi = i64(u64(s.sum_i128_hi) + u64(other.sum_i128_hi) + carry)
					out.sum_i128_lo = new_lo
				}
				.u64_t {
					new_lo := s.sum_u128_lo + other.sum_u128_lo
					carry := if new_lo < s.sum_u128_lo { u64(1) } else { u64(0) }
					out.sum_u128_hi = s.sum_u128_hi + other.sum_u128_hi + carry
					out.sum_u128_lo = new_lo
				}
				.f32_t, .f64_t {
					out.sum_f64 = s.sum_f64 + other.sum_f64
				}
				else {}
			}
		}
		.min {
			if s.has_minmax && !other.has_minmax {
				out.has_minmax = true
				out.min_i64 = s.min_i64
				out.min_u64 = s.min_u64
				out.min_f64 = s.min_f64
				out.min_bool = s.min_bool
				if s.input_kind == .string_t {
					out.min_str = clone_owned_str(s.min_str)
				}
			} else if !s.has_minmax && other.has_minmax {
				out.has_minmax = true
				out.min_i64 = other.min_i64
				out.min_u64 = other.min_u64
				out.min_f64 = other.min_f64
				out.min_bool = other.min_bool
				if s.input_kind == .string_t {
					out.min_str = clone_owned_str(other.min_str)
				}
			} else if s.has_minmax && other.has_minmax {
				out.has_minmax = true
				match s.input_kind {
					.i32_t, .i64_t {
						out.min_i64 = if s.min_i64 < other.min_i64 {
							s.min_i64
						} else {
							other.min_i64
						}
					}
					.u64_t {
						out.min_u64 = if s.min_u64 < other.min_u64 {
							s.min_u64
						} else {
							other.min_u64
						}
					}
					.f32_t, .f64_t {
						out.min_f64 = if compare_f64_total(s.min_f64, other.min_f64) < 0 {
							s.min_f64
						} else {
							other.min_f64
						}
					}
					.bool_t {
						out.min_bool = s.min_bool && other.min_bool
					}
					.string_t {
						chosen := if s.min_str < other.min_str { s.min_str } else { other.min_str }
						out.min_str = clone_owned_str(chosen)
					}
					else {}
				}
			}
		}
		.max {
			if s.has_minmax && !other.has_minmax {
				out.has_minmax = true
				out.max_i64 = s.max_i64
				out.max_u64 = s.max_u64
				out.max_f64 = s.max_f64
				out.max_bool = s.max_bool
				if s.input_kind == .string_t {
					out.max_str = clone_owned_str(s.max_str)
				}
			} else if !s.has_minmax && other.has_minmax {
				out.has_minmax = true
				out.max_i64 = other.max_i64
				out.max_u64 = other.max_u64
				out.max_f64 = other.max_f64
				out.max_bool = other.max_bool
				if s.input_kind == .string_t {
					out.max_str = clone_owned_str(other.max_str)
				}
			} else if s.has_minmax && other.has_minmax {
				out.has_minmax = true
				match s.input_kind {
					.i32_t, .i64_t {
						out.max_i64 = if s.max_i64 > other.max_i64 {
							s.max_i64
						} else {
							other.max_i64
						}
					}
					.u64_t {
						out.max_u64 = if s.max_u64 > other.max_u64 {
							s.max_u64
						} else {
							other.max_u64
						}
					}
					.f32_t, .f64_t {
						out.max_f64 = if compare_f64_total(s.max_f64, other.max_f64) > 0 {
							s.max_f64
						} else {
							other.max_f64
						}
					}
					.bool_t {
						out.max_bool = s.max_bool || other.max_bool
					}
					.string_t {
						chosen := if s.max_str > other.max_str { s.max_str } else { other.max_str }
						out.max_str = clone_owned_str(chosen)
					}
					else {}
				}
			}
		}
		.avg, .variance_pop, .variance_sample {
			if s.input_kind in [.i64_t, .u64_t] {
				if s.kind == .avg {
					if s.input_kind == .i64_t {
						new_lo := s.sum_i128_lo + other.sum_i128_lo
						carry := if new_lo < s.sum_i128_lo { u64(1) } else { u64(0) }
						out.sum_i128_hi = i64(u64(s.sum_i128_hi) + u64(other.sum_i128_hi) + carry)
						out.sum_i128_lo = new_lo
					} else {
						new_lo := s.sum_u128_lo + other.sum_u128_lo
						carry := if new_lo < s.sum_u128_lo { u64(1) } else { u64(0) }
						out.sum_u128_hi = s.sum_u128_hi + other.sum_u128_hi + carry
						out.sum_u128_lo = new_lo
					}
				}
				if s.cnt == 0 && other.cnt > 0 {
					out.has_int_origin = other.has_int_origin
					out.int_origin_i64 = other.int_origin_i64
					out.int_origin_u64 = other.int_origin_u64
					out.shifted_mean = other.shifted_mean
					out.shifted_m2 = other.shifted_m2
				} else if s.cnt > 0 && other.cnt == 0 {
					out.has_int_origin = s.has_int_origin
					out.int_origin_i64 = s.int_origin_i64
					out.int_origin_u64 = s.int_origin_u64
					out.shifted_mean = s.shifted_mean
					out.shifted_m2 = s.shifted_m2
				} else if s.cnt > 0 && other.cnt > 0 {
					out.has_int_origin = true
					out.int_origin_i64 = s.int_origin_i64
					out.int_origin_u64 = s.int_origin_u64
					origin_shift := if s.input_kind == .i64_t {
						i64_diff_f64(other.int_origin_i64, s.int_origin_i64)
					} else {
						u64_diff_f64(other.int_origin_u64, s.int_origin_u64)
					}
					other_mean_in_s := origin_shift + other.shifted_mean
					n1 := s.cnt
					n2 := other.cnt
					total := n1 + n2
					delta := other_mean_in_s - s.shifted_mean
					p := f64(n1) / f64(total)
					q := f64(n2) / f64(total)
					out.shifted_mean = s.shifted_mean + delta * q
					cross := if n1 <= n2 {
						scaled := delta * p
						(scaled * delta) * f64(n2)
					} else {
						scaled := delta * q
						(scaled * delta) * f64(n1)
					}
					out.shifted_m2 = s.shifted_m2 + other.shifted_m2 + cross
				}
			} else {
				out.moments = s.moments.merge(other.moments) or {
					errors.destroy_error(err)
					return errors.new_literal(err_non_finite, .invalid_input, 'moments merge failed')
				}
			}
		}
		.unset {}
	}
	ok = true
	return out
}

// finalize computes the final Scalar result (caller calls destroy() under -gc none).
pub fn (s &AggState) finalize() !Scalar {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized agg state')
	}
	match s.kind {
		.count_all, .count {
			if s.cnt > u64(max_i64) {
				return errors.new_literal(err_overflow, .invalid_input, 'count exceeds max_i64')
			}
			return scalar_i64(i64(s.cnt))
		}
		.sum {
			if s.cnt == 0 {
				return scalar_null()
			}
			match s.input_kind {
				.i32_t, .i64_t {
					in_pos := s.sum_i128_hi == 0 && s.sum_i128_lo <= u64(max_i64)
					in_neg := s.sum_i128_hi == -1 && s.sum_i128_lo >= u64(min_i64)
					if !in_pos && !in_neg {
						return errors.new_literal(err_overflow, .invalid_input, '128-bit sum overflowed i64')
					}
					return scalar_i64(i64(s.sum_i128_lo))
				}
				.u64_t {
					if s.sum_u128_hi != 0 {
						return errors.new_literal(err_overflow, .invalid_input, '128-bit sum overflowed u64')
					}
					return scalar_u64(s.sum_u128_lo)
				}
				.f32_t, .f64_t {
					if s.nan_pol == .reject_nan && !is_finite_f64(s.sum_f64) {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite float sum')
					}
					return scalar_f64(s.sum_f64)
				}
				else {
					return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported sum type')
				}
			}
		}
		.min {
			if !s.has_minmax {
				return scalar_null()
			}
			return match s.input_kind {
				.i32_t { scalar_i32(i32(s.min_i64)) }
				.i64_t { scalar_i64(s.min_i64) }
				.u64_t { scalar_u64(s.min_u64) }
				.f32_t { scalar_f32(f32(s.min_f64)) }
				.f64_t { scalar_f64(s.min_f64) }
				.bool_t { scalar_bool(s.min_bool) }
				.string_t {
					Scalar{
						k:         .string_val
						str_v:     clone_owned_str(s.min_str)
						owned_str: true
					}
				}
				else { scalar_null() }
			}
		}
		.max {
			if !s.has_minmax {
				return scalar_null()
			}
			return match s.input_kind {
				.i32_t { scalar_i32(i32(s.max_i64)) }
				.i64_t { scalar_i64(s.max_i64) }
				.u64_t { scalar_u64(s.max_u64) }
				.f32_t { scalar_f32(f32(s.max_f64)) }
				.f64_t { scalar_f64(s.max_f64) }
				.bool_t { scalar_bool(s.max_bool) }
				.string_t {
					Scalar{
						k:         .string_val
						str_v:     clone_owned_str(s.max_str)
						owned_str: true
					}
				}
				else { scalar_null() }
			}
		}
		.avg {
			if s.cnt == 0 {
				return scalar_null()
			}
			if s.input_kind == .i64_t {
				return scalar_f64(exact_avg_i128(s.sum_i128_hi, s.sum_i128_lo, s.cnt))
			}
			if s.input_kind == .u64_t {
				return scalar_f64(exact_avg_u128(s.sum_u128_hi, s.sum_u128_lo, s.cnt))
			}
			m := s.moments.mean() or {
				errors.destroy_error(err)
				return errors.new_literal(err_non_finite, .invalid_input, 'moments mean failed')
			}
			if s.nan_pol == .reject_nan && !is_finite_f64(m) {
				return errors.new_literal(err_non_finite, .invalid_input, 'non-finite avg')
			}
			return scalar_f64(m)
		}
		.variance_pop {
			if s.cnt == 0 {
				return scalar_null()
			}
			if s.input_kind in [.i64_t, .u64_t] {
				if s.cnt == 1 {
					return scalar_f64(0.0)
				}
				return scalar_f64(s.shifted_m2 / f64(s.cnt))
			}
			if s.cnt == 1 {
				m := s.moments.mean() or {
					errors.destroy_error(err)
					return errors.new_literal(err_non_finite, .invalid_input, 'moments mean failed')
				}
				if !is_finite_f64(m) {
					if s.nan_pol == .reject_nan {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite variance_pop')
					}
					return scalar_f64(math.nan())
				}
				return scalar_f64(0.0)
			}
			v := s.moments.variance(0) or {
				errors.destroy_error(err)
				return errors.new_literal(err_non_finite, .invalid_input, 'moments variance failed')
			}
			if s.nan_pol == .reject_nan && !is_finite_f64(v) {
				return errors.new_literal(err_non_finite, .invalid_input, 'non-finite variance_pop')
			}
			return scalar_f64(v)
		}
		.variance_sample {
			if s.cnt < 2 {
				return scalar_null()
			}
			if s.input_kind in [.i64_t, .u64_t] {
				return scalar_f64(s.shifted_m2 / f64(s.cnt - 1))
			}
			v := s.moments.variance(1) or {
				errors.destroy_error(err)
				return errors.new_literal(err_non_finite, .invalid_input, 'moments variance failed')
			}
			if s.nan_pol == .reject_nan && !is_finite_f64(v) {
				return errors.new_literal(err_non_finite, .invalid_input, 'non-finite variance_sample')
			}
			return scalar_f64(v)
		}
		.unset {
			return errors.new_literal(err_invalid_config, .invalid_input, 'unset agg kind')
		}
	}
}

// count returns the number of observations accumulated by s (0 if uninitialized).
pub fn (s &AggState) count() u64 {
	return if s.initialized { s.cnt } else { 0 }
}

// is_valid reports whether s is initialized and not destroyed.
pub fn (s &AggState) is_valid() bool {
	return s.initialized
}

// destroy releases any owned string extrema in s idempotently under -gc none.
pub fn (mut s AggState) destroy() {
	if s.min_str.len > 0 {
		unsafe { s.min_str.free() }
	}
	if s.max_str.len > 0 {
		unsafe { s.max_str.free() }
	}
	s = AggState{}
}

// --- Hash Aggregation Executor ---

struct AggGroup {
mut:
	key_bytes []u8
	key_vals  []Scalar
	states    []AggState
	next_idx  int = -1
}

fn destroy_agg_group(mut g AggGroup) {
	if g.key_bytes.cap > 0 {
		unsafe { g.key_bytes.free() }
	}
	for i in 0 .. g.key_vals.len {
		g.key_vals[i].destroy()
	}
	if g.key_vals.cap > 0 {
		unsafe { g.key_vals.free() }
	}
	for i in 0 .. g.states.len {
		g.states[i].destroy()
	}
	if g.states.cap > 0 {
		unsafe { g.states.free() }
	}
	g = AggGroup{}
}

fn buf_push_u32_le(mut dst []u8, v u32) {
	dst << u8(v)
	dst << u8(v >> 8)
	dst << u8(v >> 16)
	dst << u8(v >> 24)
}

fn buf_push_u64_le(mut dst []u8, v u64) {
	dst << u8(v)
	dst << u8(v >> 8)
	dst << u8(v >> 16)
	dst << u8(v >> 24)
	dst << u8(v >> 32)
	dst << u8(v >> 40)
	dst << u8(v >> 48)
	dst << u8(v >> 56)
}

const direct_agg_max_span = u64(65536)

struct AggColView {
mut:
	kind     schema.FieldKind
	is_empty bool
	col_bool columnar.BoolColumnView
	col_i32  columnar.ColumnView[i32]
	col_i64  columnar.ColumnView[i64]
	col_u64  columnar.ColumnView[u64]
	col_f32  columnar.ColumnView[f32]
	col_f64  columnar.ColumnView[f64]
	col_str  columnar.StringColumnView
}

fn resolve_agg_col_view(batch &columnar.Batch, col_idx int, kind schema.FieldKind) !AggColView {
	if col_idx < 0 || kind == .unset {
		return AggColView{
			kind:     kind
			is_empty: true
		}
	}
	mut v := AggColView{
		kind: kind
	}
	match kind {
		.bool_t { v.col_bool = batch.bool_column_at(col_idx)! }
		.i32_t { v.col_i32 = batch.column_at[i32](col_idx)! }
		.i64_t { v.col_i64 = batch.column_at[i64](col_idx)! }
		.u64_t { v.col_u64 = batch.column_at[u64](col_idx)! }
		.f32_t { v.col_f32 = batch.column_at[f32](col_idx)! }
		.f64_t { v.col_f64 = batch.column_at[f64](col_idx)! }
		.string_t { v.col_str = batch.string_column_at(col_idx)! }
		else {
			return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported aggregate column kind')
		}
	}
	return v
}

fn encode_group_key_views_row(key_views []AggColView, row int, nan_pol NaNComparePolicy, mut key_buf []u8) ! {
	key_buf.clear()
	for ki in 0 .. key_views.len {
		kv := &key_views[ki]
		match kv.kind {
			.bool_t {
				v, valid := kv.col_bool.at(row)!
				ensure_u8_buf_cap(mut key_buf, 2)
				if !valid {
					key_buf << u8(0)
				} else {
					key_buf << u8(1)
					key_buf << if v { u8(1) } else { u8(0) }
				}
			}
			.i32_t {
				v, valid := kv.col_i32.at(row)!
				ensure_u8_buf_cap(mut key_buf, 5)
				if !valid {
					key_buf << u8(0)
				} else {
					key_buf << u8(1)
					buf_push_u32_le(mut key_buf, u32(v))
				}
			}
			.i64_t {
				v, valid := kv.col_i64.at(row)!
				ensure_u8_buf_cap(mut key_buf, 9)
				if !valid {
					key_buf << u8(0)
				} else {
					key_buf << u8(1)
					buf_push_u64_le(mut key_buf, u64(v))
				}
			}
			.u64_t {
				v, valid := kv.col_u64.at(row)!
				ensure_u8_buf_cap(mut key_buf, 9)
				if !valid {
					key_buf << u8(0)
				} else {
					key_buf << u8(1)
					buf_push_u64_le(mut key_buf, v)
				}
			}
			.f32_t {
				v, valid := kv.col_f32.at(row)!
				ensure_u8_buf_cap(mut key_buf, 9)
				if !valid {
					key_buf << u8(0)
				} else {
					if nan_pol == .reject_nan && !is_finite_f32(v) {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f32 group key')
					}
					key_buf << u8(1)
					buf_push_u64_le(mut key_buf, canon_f64_bits(f64(v)))
				}
			}
			.f64_t {
				v, valid := kv.col_f64.at(row)!
				ensure_u8_buf_cap(mut key_buf, 9)
				if !valid {
					key_buf << u8(0)
				} else {
					if nan_pol == .reject_nan && !is_finite_f64(v) {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f64 group key')
					}
					key_buf << u8(1)
					buf_push_u64_le(mut key_buf, canon_f64_bits(v))
				}
			}
			.string_t {
				ts, valid := kv.col_str.at(row)!
				if !valid {
					ensure_u8_buf_cap(mut key_buf, 1)
					key_buf << u8(0)
				} else {
					ensure_u8_buf_cap(mut key_buf, 5 + ts.len())
					key_buf << u8(1)
					buf_push_u32_le(mut key_buf, u32(ts.len()))
					for bi in 0 .. ts.len() {
						key_buf << ts.byte_at(bi)!
					}
				}
			}
			else {
				return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported group key type')
			}
		}
	}
}

fn read_key_scalars_views_row(key_views []AggColView, row int) ![]Scalar {
	mut out := []Scalar{cap: key_views.len}
	mut ok := false
	defer {
		if !ok {
			for i in 0 .. out.len {
				out[i].destroy()
			}
			if out.cap > 0 {
				unsafe { out.free() }
			}
		}
	}
	for ki in 0 .. key_views.len {
		kv := &key_views[ki]
		match kv.kind {
			.bool_t {
				v, valid := kv.col_bool.at(row)!
				out << if valid { scalar_bool(v) } else { scalar_null() }
			}
			.i32_t {
				v, valid := kv.col_i32.at(row)!
				out << if valid { scalar_i32(v) } else { scalar_null() }
			}
			.i64_t {
				v, valid := kv.col_i64.at(row)!
				out << if valid { scalar_i64(v) } else { scalar_null() }
			}
			.u64_t {
				v, valid := kv.col_u64.at(row)!
				out << if valid { scalar_u64(v) } else { scalar_null() }
			}
			.f32_t {
				v, valid := kv.col_f32.at(row)!
				out << if valid { scalar_f32(v) } else { scalar_null() }
			}
			.f64_t {
				v, valid := kv.col_f64.at(row)!
				out << if valid { scalar_f64(v) } else { scalar_null() }
			}
			.string_t {
				s, valid := kv.col_str.clone_at(row)!
				if valid {
					out << Scalar{
						k:         .string_val
						str_v:     s
						owned_str: true
					}
				} else {
					out << scalar_null()
				}
			}
			else {
				return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported group key type')
			}
		}
	}
	ok = true
	return out
}

fn fold_row_views_into_flat_states(agg_views []AggColView, row int, mut states []AggState, base int, n_aggs int) ! {
	for ai in 0 .. n_aggs {
		si := base + ai
		if states[si].kind == .count_all {
			states[si].update_null()!
			continue
		}
		av := &agg_views[ai]
		match av.kind {
			.bool_t {
				v, valid := av.col_bool.at(row)!
				if !valid {
					states[si].update_null()!
				} else {
					states[si].update_bool(v)!
				}
			}
			.i32_t {
				v, valid := av.col_i32.at(row)!
				if !valid {
					states[si].update_null()!
				} else {
					states[si].update_i64(i64(v))!
				}
			}
			.i64_t {
				v, valid := av.col_i64.at(row)!
				if !valid {
					states[si].update_null()!
				} else {
					states[si].update_i64(v)!
				}
			}
			.u64_t {
				v, valid := av.col_u64.at(row)!
				if !valid {
					states[si].update_null()!
				} else {
					states[si].update_u64(v)!
				}
			}
			.f32_t {
				v, valid := av.col_f32.at(row)!
				if !valid {
					states[si].update_null()!
				} else {
					states[si].update_f64(f64(v))!
				}
			}
			.f64_t {
				v, valid := av.col_f64.at(row)!
				if !valid {
					states[si].update_null()!
				} else {
					states[si].update_f64(v)!
				}
			}
			.string_t {
				ts, valid := av.col_str.at(row)!
				if !valid {
					states[si].update_null()!
				} else {
					s := ts.clone_string()!
					states[si].update_string(s) or {
						if s.len > 0 {
							unsafe { s.free() }
						}
						return err
					}
					if s.len > 0 {
						unsafe { s.free() }
					}
				}
			}
			else {
				return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported aggregate input column kind')
			}
		}
	}
}

fn agg_states_slice_string_bytes(states []AggState, base int, n_aggs int) u64 {
	mut total := u64(0)
	for ai in 0 .. n_aggs {
		total += u64(states[base + ai].min_str.len) + u64(states[base + ai].max_str.len)
	}
	return total
}

struct DirectIntRangeProbe {
	ok           bool
	has_non_null bool
	min_uk       u64
	span         u64
}

fn probe_direct_int_range(inputs []columnar.Batch, key_col_idx int, key_kind schema.FieldKind, max_span u64) !DirectIntRangeProbe {
	mut has_non_null := false
	mut min_uk := u64(0)
	mut max_uk := u64(0)
	for bi in 0 .. inputs.len {
		rc := inputs[bi].row_count()
		if rc == 0 {
			continue
		}
		match key_kind {
			.i32_t {
				cv := inputs[bi].column_at[i32](key_col_idx)!
				for r := 0; r < rc; r++ {
					if v := cv.value(r) {
						uk := u64(u32(v) ^ u32(0x80000000))
						if !has_non_null {
							min_uk = uk
							max_uk = uk
							has_non_null = true
						} else {
							if uk < min_uk {
								min_uk = uk
							} else if uk > max_uk {
								max_uk = uk
							}
							if max_uk - min_uk > max_span {
								return DirectIntRangeProbe{
									ok: false
								}
							}
						}
					}
				}
			}
			.i64_t {
				cv := inputs[bi].column_at[i64](key_col_idx)!
				for r := 0; r < rc; r++ {
					if v := cv.value(r) {
						uk := u64(v) ^ (u64(1) << 63)
						if !has_non_null {
							min_uk = uk
							max_uk = uk
							has_non_null = true
						} else {
							if uk < min_uk {
								min_uk = uk
							} else if uk > max_uk {
								max_uk = uk
							}
							if max_uk - min_uk > max_span {
								return DirectIntRangeProbe{
									ok: false
								}
							}
						}
					}
				}
			}
			.u64_t {
				cv := inputs[bi].column_at[u64](key_col_idx)!
				for r := 0; r < rc; r++ {
					if uk := cv.value(r) {
						if !has_non_null {
							min_uk = uk
							max_uk = uk
							has_non_null = true
						} else {
							if uk < min_uk {
								min_uk = uk
							} else if uk > max_uk {
								max_uk = uk
							}
							if max_uk - min_uk > max_span {
								return DirectIntRangeProbe{
									ok: false
								}
							}
						}
					}
				}
			}
			else {
				return DirectIntRangeProbe{
					ok: false
				}
			}
		}
	}
	return DirectIntRangeProbe{
		ok:           true
		has_non_null: has_non_null
		min_uk:       min_uk
		span:         if has_non_null { max_uk - min_uk } else { u64(0) }
	}
}

fn append_direct_group(mut group_keys []Scalar, mut flat_states []AggState, key_sc Scalar, templates []AggState) int {
	n_aggs := templates.len
	new_idx := group_keys.len
	if group_keys.len >= group_keys.cap {
		new_gcap := if group_keys.cap == 0 { 64 } else { group_keys.cap * 2 }
		mut next_keys := []Scalar{cap: new_gcap}
		for i in 0 .. group_keys.len {
			next_keys << group_keys[i]
		}
		if group_keys.cap > 0 {
			unsafe { (&array(&group_keys)).free() }
		}
		unsafe {
			group_keys = next_keys
		}
	}
	if flat_states.len + n_aggs > flat_states.cap {
		mut new_scap := if flat_states.cap == 0 {
			64 * (if n_aggs > 0 { n_aggs } else { 1 })
		} else {
			flat_states.cap * 2
		}
		for new_scap < flat_states.len + n_aggs {
			new_scap *= 2
		}
		mut next_st := []AggState{cap: new_scap}
		for i in 0 .. flat_states.len {
			next_st << flat_states[i]
		}
		if flat_states.cap > 0 {
			unsafe { (&array(&flat_states)).free() }
		}
		unsafe {
			flat_states = next_st
		}
	}
	for ai in 0 .. n_aggs {
		flat_states << templates[ai]
	}
	group_keys << key_sc
	return new_idx
}

fn acquire_budget_chunked(mut budget resources.Budget, mut mem_lease resources.Lease, needed u64, max_budget u64) ! {
	if needed > max_budget {
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'group_by exceeded memory budget')
	}
	if needed <= mem_lease.amount() {
		return
	}
	mut target := needed + u64(65536)
	if target < needed || target > max_budget {
		target = max_budget
	}
	mem_lease.close()
	mem_lease = budget.acquire(target) or {
		errors.destroy_error(err)
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'group_by exceeded memory budget')
	}
}

fn build_direct_agg_output_batch(group_keys []Scalar, flat_states []AggState, offset int, take int, aggs []AggSpec, out_schema &schema.Schema, nan_pol NaNComparePolicy) !columnar.Batch {
	n_aggs := aggs.len
	mut finalized := []Scalar{cap: take * n_aggs}
	defer {
		for i in 0 .. finalized.len {
			finalized[i].destroy()
		}
		if finalized.cap > 0 {
			unsafe { finalized.free() }
		}
	}
	mut sum_sbytes := u64(0)
	for gi in 0 .. take {
		base := (offset + gi) * n_aggs
		for ai in 0 .. n_aggs {
			sc := flat_states[base + ai].finalize()!
			if sc.kind() == .string_val {
				sum_sbytes += u64(sc.str_v.len)
			}
			finalized << sc
		}
	}
	max_sbytes := if sum_sbytes == 0 {
		1
	} else if sum_sbytes > u64(max_i32) {
		max_i32
	} else {
		int(sum_sbytes)
	}
	mut bb := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb = columnar.new_batch_builder(out_schema, columnar.BatchConfig{
			max_rows:         take
			max_string_bytes: max_sbytes
			nan_policy:       make_col_nan_policy(nan_pol)
		}) or {
			free_slot(bb)
			return err
		}
	}
	defer {
		bb.destroy()
		free_slot(bb)
	}
	mut f_idx := 0
	for gi in 0 .. take {
		append_scalar_to_builder(mut bb, 0, group_keys[offset + gi])!
		for ai in 0 .. n_aggs {
			append_scalar_to_builder(mut bb, 1 + ai, finalized[f_idx])!
			f_idx++
		}
	}
	res := bb.finish()!
	return res
}

fn exec_direct_int_aggregate(mut ctx bctx.Context, inputs []columnar.Batch, total_rows_in u64, key_col_idx int, key_kind schema.FieldKind, probe DirectIntRangeProbe, aggs []AggSpec, agg_col_indices []int, agg_input_kinds []schema.FieldKind, out_schema &schema.Schema, sem PlanSemantics, exec_cfg ExecConfig, mut budget resources.Budget, mut mem_lease resources.Lease) !([]columnar.Batch, ExecStats) {
	n_aggs := aggs.len
	slot_len := if probe.has_non_null { int(probe.span) + 1 } else { 0 }
	table_bytes := u64(slot_len) * u64(sizeof(i32))
	mut non_str_mem := table_bytes
	mut cur_str_mem := u64(0)
	if non_str_mem > 0 {
		mem_lease.close()
		mem_lease = budget.acquire(non_str_mem) or {
			errors.destroy_error(err)
			return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'direct group_by table exceeded memory budget')
		}
	}

	mut slot_to_group := []i32{len: slot_len, cap: slot_len, init: -1}
	defer {
		if slot_to_group.cap > 0 {
			unsafe { slot_to_group.free() }
		}
	}
	init_gcap := if !probe.has_non_null {
		1
	} else if slot_len > 0 && slot_len + 1 < 64 {
		slot_len + 1
	} else if total_rows_in < 64 {
		int(total_rows_in)
	} else {
		64
	}
	mut group_keys := []Scalar{cap: init_gcap}
	mut flat_states := []AggState{cap: init_gcap * (if n_aggs > 0 { n_aggs } else { 1 })}
	mut agg_views := []AggColView{len: n_aggs, cap: n_aggs}
	mut templates := []AggState{cap: n_aggs}
	defer {
		for i in 0 .. flat_states.len {
			flat_states[i].destroy()
		}
		if flat_states.cap > 0 {
			unsafe { (&array(&flat_states)).free() }
		}
		if group_keys.cap > 0 {
			unsafe { (&array(&group_keys)).free() }
		}
		if agg_views.cap > 0 {
			unsafe { agg_views.free() }
		}
		if templates.cap > 0 {
			unsafe { (&array(&templates)).free() }
		}
	}
	for ai in 0 .. n_aggs {
		templates << new_agg_state(aggs[ai].kind, agg_input_kinds[ai], sem.nan_policy,
			sem.overflow_policy)!
	}

	mut null_group_idx := i32(-1)
	min_uk := probe.min_uk
	group_est_cost := checked_add_u64(u64(sizeof(Scalar)), checked_mul_u64(u64(n_aggs),
		u64(sizeof(AggState)))!)!
	mut peak_used := non_str_mem
	mut has_string_agg := false
	for ai in 0 .. n_aggs {
		if agg_input_kinds[ai] == .string_t {
			has_string_agg = true
			break
		}
	}

	for bi in 0 .. inputs.len {
		check_ctx_ready(&ctx)!
		rc := inputs[bi].row_count()
		if rc == 0 {
			continue
		}
		for ai in 0 .. n_aggs {
			agg_views[ai] = resolve_agg_col_view(&inputs[bi], agg_col_indices[ai], agg_input_kinds[ai])!
		}
		match key_kind {
			.i32_t {
				kv := inputs[bi].column_at[i32](key_col_idx)!
				for r := 0; r < rc; r++ {
					if (r & 4095) == 0 && r > 0 {
						check_ctx_ready(&ctx)!
					}
					mut gidx := -1
					if v := kv.value(r) {
						slot := int((u64(u32(v) ^ u32(0x80000000))) - min_uk)
						gidx = int(slot_to_group[slot])
						if gidx < 0 {
							non_str_mem += group_est_cost
							needed := non_str_mem + cur_str_mem
							if needed > peak_used {
								peak_used = needed
							}
							acquire_budget_chunked(mut budget, mut mem_lease, needed,
								exec_cfg.memory_budget_bytes)!
							gidx = append_direct_group(mut group_keys, mut flat_states,
								scalar_i32(v), templates)
							slot_to_group[slot] = i32(gidx)
						}
					} else {
						gidx = int(null_group_idx)
						if gidx < 0 {
							non_str_mem += group_est_cost
							needed := non_str_mem + cur_str_mem
							if needed > peak_used {
								peak_used = needed
							}
							acquire_budget_chunked(mut budget, mut mem_lease, needed,
								exec_cfg.memory_budget_bytes)!
							gidx = append_direct_group(mut group_keys, mut flat_states,
								scalar_null(), templates)
							null_group_idx = i32(gidx)
						}
					}
					base := gidx * n_aggs
					if has_string_agg {
						before_s := agg_states_slice_string_bytes(flat_states, base, n_aggs)
						fold_row_views_into_flat_states(agg_views, r, mut flat_states,
							base, n_aggs)!
						after_s := agg_states_slice_string_bytes(flat_states, base, n_aggs)
						if after_s != before_s {
							cur_str_mem = cur_str_mem - before_s + after_s
							needed := non_str_mem + cur_str_mem
							if needed > peak_used {
								peak_used = needed
							}
							acquire_budget_chunked(mut budget, mut mem_lease, needed,
								exec_cfg.memory_budget_bytes)!
						}
					} else {
						fold_row_views_into_flat_states(agg_views, r, mut flat_states,
							base, n_aggs)!
					}
				}
			}
			.i64_t {
				kv := inputs[bi].column_at[i64](key_col_idx)!
				for r := 0; r < rc; r++ {
					if (r & 4095) == 0 && r > 0 {
						check_ctx_ready(&ctx)!
					}
					mut gidx := -1
					if v := kv.value(r) {
						slot := int((u64(v) ^ (u64(1) << 63)) - min_uk)
						gidx = int(slot_to_group[slot])
						if gidx < 0 {
							non_str_mem += group_est_cost
							needed := non_str_mem + cur_str_mem
							if needed > peak_used {
								peak_used = needed
							}
							acquire_budget_chunked(mut budget, mut mem_lease, needed,
								exec_cfg.memory_budget_bytes)!
							gidx = append_direct_group(mut group_keys, mut flat_states,
								scalar_i64(v), templates)
							slot_to_group[slot] = i32(gidx)
						}
					} else {
						gidx = int(null_group_idx)
						if gidx < 0 {
							non_str_mem += group_est_cost
							needed := non_str_mem + cur_str_mem
							if needed > peak_used {
								peak_used = needed
							}
							acquire_budget_chunked(mut budget, mut mem_lease, needed,
								exec_cfg.memory_budget_bytes)!
							gidx = append_direct_group(mut group_keys, mut flat_states,
								scalar_null(), templates)
							null_group_idx = i32(gidx)
						}
					}
					base := gidx * n_aggs
					if has_string_agg {
						before_s := agg_states_slice_string_bytes(flat_states, base, n_aggs)
						fold_row_views_into_flat_states(agg_views, r, mut flat_states,
							base, n_aggs)!
						after_s := agg_states_slice_string_bytes(flat_states, base, n_aggs)
						if after_s != before_s {
							cur_str_mem = cur_str_mem - before_s + after_s
							needed := non_str_mem + cur_str_mem
							if needed > peak_used {
								peak_used = needed
							}
							acquire_budget_chunked(mut budget, mut mem_lease, needed,
								exec_cfg.memory_budget_bytes)!
						}
					} else {
						fold_row_views_into_flat_states(agg_views, r, mut flat_states,
							base, n_aggs)!
					}
				}
			}
			.u64_t {
				kv := inputs[bi].column_at[u64](key_col_idx)!
				for r := 0; r < rc; r++ {
					if (r & 4095) == 0 && r > 0 {
						check_ctx_ready(&ctx)!
					}
					mut gidx := -1
					if uk := kv.value(r) {
						slot := int(uk - min_uk)
						gidx = int(slot_to_group[slot])
						if gidx < 0 {
							non_str_mem += group_est_cost
							needed := non_str_mem + cur_str_mem
							if needed > peak_used {
								peak_used = needed
							}
							acquire_budget_chunked(mut budget, mut mem_lease, needed,
								exec_cfg.memory_budget_bytes)!
							gidx = append_direct_group(mut group_keys, mut flat_states,
								scalar_u64(uk), templates)
							slot_to_group[slot] = i32(gidx)
						}
					} else {
						gidx = int(null_group_idx)
						if gidx < 0 {
							non_str_mem += group_est_cost
							needed := non_str_mem + cur_str_mem
							if needed > peak_used {
								peak_used = needed
							}
							acquire_budget_chunked(mut budget, mut mem_lease, needed,
								exec_cfg.memory_budget_bytes)!
							gidx = append_direct_group(mut group_keys, mut flat_states,
								scalar_null(), templates)
							null_group_idx = i32(gidx)
						}
					}
					base := gidx * n_aggs
					if has_string_agg {
						before_s := agg_states_slice_string_bytes(flat_states, base, n_aggs)
						fold_row_views_into_flat_states(agg_views, r, mut flat_states,
							base, n_aggs)!
						after_s := agg_states_slice_string_bytes(flat_states, base, n_aggs)
						if after_s != before_s {
							cur_str_mem = cur_str_mem - before_s + after_s
							needed := non_str_mem + cur_str_mem
							if needed > peak_used {
								peak_used = needed
							}
							acquire_budget_chunked(mut budget, mut mem_lease, needed,
								exec_cfg.memory_budget_bytes)!
						}
					} else {
						fold_row_views_into_flat_states(agg_views, r, mut flat_states,
							base, n_aggs)!
					}
				}
			}
			else {}
		}
	}

	peak_mem := peak_used
	n_groups := group_keys.len
	n_out := ceil_div_pos(n_groups, exec_cfg.batch_size)
	mut out_batches := []columnar.Batch{cap: n_out}
	mut out_ok := false
	defer {
		if !out_ok {
			for i in 0 .. out_batches.len {
				out_batches[i].destroy()
			}
			if out_batches.cap > 0 {
				unsafe { (&array(&out_batches)).free() }
			}
		}
	}
	mut offset := 0
	for offset < n_groups {
		check_ctx_ready(&ctx)!
		rem := n_groups - offset
		take := if rem < exec_cfg.batch_size { rem } else { exec_cfg.batch_size }
		b := build_direct_agg_output_batch(group_keys, flat_states, offset, take, aggs,
			out_schema, sem.nan_policy)!
		out_batches << b
		offset += take
	}
	out_ok = true
	return out_batches, ExecStats{
		batches_in:        u64(inputs.len)
		batches_out:       u64(out_batches.len)
		rows_in:           total_rows_in
		rows_out:          u64(n_groups)
		peak_memory_bytes: peak_mem
	}
}

fn create_agg_group_from_views(key_views []AggColView, row int, aggs []AggSpec, agg_input_kinds []schema.FieldKind, sem PlanSemantics, key_buf []u8, next_idx int) !AggGroup {
	mut kv := read_key_scalars_views_row(key_views, row)!
	mut ok := false
	mut st_arr := []AggState{cap: aggs.len}
	defer {
		if !ok {
			for i in 0 .. st_arr.len {
				st_arr[i].destroy()
			}
			if st_arr.cap > 0 {
				unsafe { st_arr.free() }
			}
			for i in 0 .. kv.len {
				kv[i].destroy()
			}
			if kv.cap > 0 {
				unsafe { kv.free() }
			}
		}
	}
	for ai in 0 .. aggs.len {
		st_arr << new_agg_state(aggs[ai].kind, agg_input_kinds[ai], sem.nan_policy,
			sem.overflow_policy)!
	}
	mut kb_copy := []u8{len: key_buf.len, cap: key_buf.len}
	for ki in 0 .. key_buf.len {
		kb_copy[ki] = key_buf[ki]
	}
	ok = true
	return AggGroup{
		key_bytes: kb_copy
		key_vals:  kv
		states:    st_arr
		next_idx:  next_idx
	}
}

fn append_scalar_to_builder(mut bb columnar.BatchBuilder, col_idx int, s Scalar) ! {
	if s.is_null() {
		bb.append_null(col_idx)!
		return
	}
	match s.kind() {
		.bool_val { bb.append_bool(col_idx, s.as_bool()!)! }
		.i32_val { bb.append_i32(col_idx, s.as_i32()!)! }
		.i64_val { bb.append_i64(col_idx, s.as_i64()!)! }
		.u64_val { bb.append_u64(col_idx, s.as_u64()!)! }
		.f32_val { bb.append_f32(col_idx, s.as_f32()!)! }
		.f64_val { bb.append_f64(col_idx, s.as_f64()!)! }
		.string_val { bb.append_string(col_idx, s.as_string()!)! }
		else {
			return errors.new_literal(err_invalid_expr, .invalid_input, 'invalid scalar in aggregate output')
		}
	}
}

fn build_agg_output_batch(groups []AggGroup, offset int, take int, keys []string, aggs []AggSpec, out_schema &schema.Schema, nan_pol NaNComparePolicy) !columnar.Batch {
	mut finalized := []Scalar{cap: take * aggs.len}
	defer {
		for i in 0 .. finalized.len {
			finalized[i].destroy()
		}
		if finalized.cap > 0 {
			unsafe { finalized.free() }
		}
	}
	mut sum_sbytes := u64(0)
	for gi in 0 .. take {
		g := &groups[offset + gi]
		for ki in 0 .. keys.len {
			if g.key_vals[ki].kind() == .string_val {
				sum_sbytes += u64(g.key_vals[ki].str_v.len)
			}
		}
		for ai in 0 .. aggs.len {
			sc := g.states[ai].finalize()!
			if sc.kind() == .string_val {
				sum_sbytes += u64(sc.str_v.len)
			}
			finalized << sc
		}
	}
	max_sbytes := if sum_sbytes == 0 {
		1
	} else if sum_sbytes > u64(max_i32) {
		max_i32
	} else {
		int(sum_sbytes)
	}
	mut bb := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb = columnar.new_batch_builder(out_schema, columnar.BatchConfig{
			max_rows:         take
			max_string_bytes: max_sbytes
			nan_policy:       make_col_nan_policy(nan_pol)
		}) or {
			free_slot(bb)
			return err
		}
	}
	defer {
		bb.destroy()
		free_slot(bb)
	}
	mut f_idx := 0
	for gi in 0 .. take {
		g := &groups[offset + gi]
		for ki in 0 .. keys.len {
			append_scalar_to_builder(mut bb, ki, g.key_vals[ki])!
		}
		for ai in 0 .. aggs.len {
			append_scalar_to_builder(mut bb, keys.len + ai, finalized[f_idx])!
			f_idx++
		}
	}
	res := bb.finish()!
	return res
}

fn make_col_nan_policy(pol NaNComparePolicy) columnar.NaNPolicy {
	return if pol == .reject_nan {
		columnar.NaNPolicy.reject_nan
	} else {
		columnar.NaNPolicy.allow_nan
	}
}

fn agg_states_string_bytes(states []AggState) u64 {
	mut total := u64(0)
	for i in 0 .. states.len {
		total += u64(states[i].min_str.len) + u64(states[i].max_str.len)
	}
	return total
}

fn exec_hash_aggregate(mut ctx bctx.Context, inputs []columnar.Batch, in_schema &schema.Schema, keys []string, aggs []AggSpec, out_schema &schema.Schema, sem PlanSemantics, exec_cfg ExecConfig) !([]columnar.Batch, ExecStats) {
	check_ctx_ready(&ctx)!
	mut actual_s_slot := alloc_slot[schema.Schema]()!
	mut has_actual_s := false
	defer {
		if has_actual_s {
			actual_s_slot.destroy()
		}
		free_slot(actual_s_slot)
	}
	if inputs.len > 0 {
		unsafe {
			*actual_s_slot = inputs[0].clone_schema()!
		}
		has_actual_s = true
	}
	effective_schema := if has_actual_s { actual_s_slot } else { in_schema }
	mut key_indices := []int{cap: keys.len}
	mut key_kinds := []schema.FieldKind{cap: keys.len}
	defer {
		if key_indices.cap > 0 {
			unsafe { key_indices.free() }
		}
		if key_kinds.cap > 0 {
			unsafe { key_kinds.free() }
		}
	}
	for k in keys {
		idx := effective_schema.field(k) or {
			return errors.new_literal(err_column_not_found, .not_found, 'group_by key not found')
		}
		// find positional index
		mut pos := -1
		for fi in 0 .. effective_schema.field_count() {
			fv := effective_schema.field_at(fi)!
			if fv.name == k {
				pos = fi
				break
			}
		}
		key_indices << pos
		key_kinds << idx.kind
	}

	mut agg_col_indices := []int{cap: aggs.len}
	mut agg_input_kinds := []schema.FieldKind{cap: aggs.len}
	defer {
		if agg_col_indices.cap > 0 {
			unsafe { agg_col_indices.free() }
		}
		if agg_input_kinds.cap > 0 {
			unsafe { agg_input_kinds.free() }
		}
	}
	for a in aggs {
		if a.kind == .count_all {
			agg_col_indices << -1
			agg_input_kinds << schema.FieldKind.unset
		} else {
			mut pos := -1
			mut fkind := schema.FieldKind.unset
			for fi in 0 .. effective_schema.field_count() {
				fv := effective_schema.field_at(fi)!
				if fv.name == a.input_col {
					pos = fi
					fkind = fv.kind
					break
				}
			}
			if pos < 0 {
				return errors.new_literal(err_column_not_found, .not_found, 'agg input column not found')
			}
			agg_col_indices << pos
			agg_input_kinds << fkind
		}
	}

	mut budget := alloc_slot[resources.Budget]()!
	unsafe {
		*budget = resources.new_budget(resources.BudgetOptions{
			limits:            resources.Limits{
				soft: resources.finite_limit(exec_cfg.memory_budget_bytes)
				hard: resources.finite_limit(exec_cfg.memory_budget_bytes)
			}
			max_active_leases: 64
		}) or {
			free_slot(budget)
			errors.destroy_error(err)
			return errors.new_literal(err_invalid_config, .invalid_input, 'failed to init agg budget')
		}
	}
	defer {
		budget.destroy()
		free_slot(budget)
	}

	mut mem_lease := alloc_slot[resources.Lease]()!
	defer {
		mem_lease.close()
		free_slot(mem_lease)
	}

	mut total_rows_in := u64(0)
	for b in inputs {
		total_rows_in += u64(b.row_count())
	}

	// Global aggregation (0 keys) always emits 1 row even on 0 input rows.
	if keys.len == 0 {
		base_cost := u64(aggs.len) * 64 + 64
		unsafe {
			*mem_lease = budget.acquire(base_cost) or {
				errors.destroy_error(err)
				return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'global aggregate exceeded memory budget')
			}
		}
		mut states := []AggState{cap: aggs.len}
		defer {
			for i in 0 .. states.len {
				states[i].destroy()
			}
			if states.cap > 0 {
				unsafe { states.free() }
			}
		}
		for ai in 0 .. aggs.len {
			states << new_agg_state(aggs[ai].kind, agg_input_kinds[ai], sem.nan_policy,
				sem.overflow_policy)!
		}
		mut agg_views := []AggColView{len: aggs.len, cap: aggs.len}
		defer {
			if agg_views.cap > 0 {
				unsafe { agg_views.free() }
			}
		}
		mut cur_str_mem := u64(0)
		for bi in 0 .. inputs.len {
			check_ctx_ready(&ctx)!
			rc := inputs[bi].row_count()
			if rc == 0 {
				continue
			}
			for ai in 0 .. aggs.len {
				agg_views[ai] = resolve_agg_col_view(&inputs[bi], agg_col_indices[ai],
					agg_input_kinds[ai])!
			}
			for r in 0 .. rc {
				before_s := agg_states_string_bytes(states)
				fold_row_views_into_flat_states(agg_views, r, mut states, 0, aggs.len)!
				after_s := agg_states_string_bytes(states)
				if after_s != before_s {
					cur_str_mem = cur_str_mem - before_s + after_s
					needed := base_cost + cur_str_mem
					if needed > mem_lease.amount() {
						mem_lease.close()
						unsafe {
							*mem_lease = budget.acquire(needed) or {
								errors.destroy_error(err)
								return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'aggregate string exceeded memory budget')
							}
						}
					}
				}
			}
		}
		mut finalized := []Scalar{cap: aggs.len}
		defer {
			for i in 0 .. finalized.len {
				finalized[i].destroy()
			}
			if finalized.cap > 0 {
				unsafe { finalized.free() }
			}
		}
		mut sum_sbytes := u64(0)
		for ai in 0 .. aggs.len {
			sc := states[ai].finalize()!
			if sc.kind() == .string_val {
				sum_sbytes += u64(sc.str_v.len)
			}
			finalized << sc
		}
		max_sbytes := if sum_sbytes == 0 {
			1
		} else if sum_sbytes > u64(max_i32) {
			max_i32
		} else {
			int(sum_sbytes)
		}
		mut bb := alloc_slot[columnar.BatchBuilder]()!
		unsafe {
			*bb = columnar.new_batch_builder(out_schema, columnar.BatchConfig{
				max_rows:         1
				max_string_bytes: max_sbytes
				nan_policy:       make_col_nan_policy(sem.nan_policy)
			}) or {
				free_slot(bb)
				return err
			}
		}
		defer {
			bb.destroy()
			free_slot(bb)
		}
		for ai in 0 .. aggs.len {
			append_scalar_to_builder(mut bb, ai, finalized[ai])!
		}
		mut out_b := bb.finish()!
		mut out_batches := []columnar.Batch{cap: 1}
		out_batches << out_b
		return out_batches, ExecStats{
			batches_in:        u64(inputs.len)
			batches_out:       1
			rows_in:           total_rows_in
			rows_out:          1
			peak_memory_bytes: budget.used()
		}
	}

	// Keyed group_by: 0 input rows -> 0 output rows.
	if total_rows_in == 0 {
		return []columnar.Batch{}, ExecStats{
			batches_in:  u64(inputs.len)
			batches_out: 0
			rows_in:     0
			rows_out:    0
		}
	}

	// Fast path (AC-53): direct-addressed array aggregation for single bounded integer keys.
	// If direct-table overhead ever exhausts a tight budget, release the lease and fall back
	// to hashing so direct addressing never fails a query that hashing can execute.
	if keys.len == 1 && (key_kinds[0] == .i32_t || key_kinds[0] == .i64_t || key_kinds[0] == .u64_t) {
		probe := probe_direct_int_range(inputs, key_indices[0], key_kinds[0], direct_agg_max_span)!
		if probe.ok {
			slot_len := if probe.has_non_null { probe.span + 1 } else { u64(0) }
			table_bytes := slot_len * u64(sizeof(i32))
			if table_bytes == 0 || table_bytes <= exec_cfg.memory_budget_bytes / 4 {
				if out_b, st := exec_direct_int_aggregate(mut ctx, inputs, total_rows_in,
					key_indices[0], key_kinds[0], probe, aggs, agg_col_indices, agg_input_kinds,
					out_schema, sem, exec_cfg, mut budget, mut mem_lease)
				{
					return out_b, st
				} else {
					if errors.code_of(err) != err_memory_budget_exceeded {
						return err
					}
					errors.destroy_error(err)
					mem_lease.close()
				}
			}
		}
	}

	return exec_hash_map_aggregate(mut ctx, inputs, total_rows_in, keys, key_indices, key_kinds,
		aggs, agg_col_indices, agg_input_kinds, out_schema, sem, exec_cfg, mut budget,
		mut mem_lease)
}

fn exec_hash_map_aggregate(mut ctx bctx.Context, inputs []columnar.Batch, total_rows_in u64, keys []string, key_indices []int, key_kinds []schema.FieldKind, aggs []AggSpec, agg_col_indices []int, agg_input_kinds []schema.FieldKind, out_schema &schema.Schema, sem PlanSemantics, exec_cfg ExecConfig, mut budget resources.Budget, mut mem_lease resources.Lease) !([]columnar.Batch, ExecStats) {
	hb := hash.new_hash_builder(exec_cfg.hash_seed)
	init_cap := if total_rows_in < 64 { int(total_rows_in) } else { 64 }
	init_buckets := 8
	mut buckets := []i32{len: init_buckets, init: -1}
	mut mask := u64(buckets.len - 1)
	mut group_hashes := []u64{len: init_buckets}
	mut groups := []AggGroup{cap: init_cap}
	defer {
		for i in 0 .. groups.len {
			destroy_agg_group(mut groups[i])
		}
		if groups.cap > 0 {
			unsafe { groups.free() }
		}
		unsafe {
			buckets.free()
			group_hashes.free()
		}
	}
	mut key_buf := []u8{cap: 64}
	mut key_views := []AggColView{len: keys.len, cap: keys.len}
	mut agg_views := []AggColView{len: aggs.len, cap: aggs.len}
	defer {
		if key_buf.cap > 0 {
			unsafe { key_buf.free() }
		}
		if key_views.cap > 0 {
			unsafe { key_views.free() }
		}
		if agg_views.cap > 0 {
			unsafe { agg_views.free() }
		}
	}

	mut non_str_mem := u64(0)
	mut cur_str_mem := u64(0)
	mut peak_mem := u64(0)

	for bi in 0 .. inputs.len {
		check_ctx_ready(&ctx)!
		rc := inputs[bi].row_count()
		if rc == 0 {
			continue
		}
		for ki in 0 .. keys.len {
			key_views[ki] = resolve_agg_col_view(&inputs[bi], key_indices[ki], key_kinds[ki])!
		}
		for ai in 0 .. aggs.len {
			agg_views[ai] = resolve_agg_col_view(&inputs[bi], agg_col_indices[ai], agg_input_kinds[ai])!
		}
		for r in 0 .. rc {
			encode_group_key_views_row(key_views, r, sem.nan_policy, mut key_buf)!
			h := hb.hash_bytes(key_buf)
			mut gidx := -1
			mut slot := int(h & mask)
			mut cur := int(buckets[slot])
			for cur >= 0 {
				if group_hashes[cur] == h && groups[cur].key_bytes == key_buf {
					gidx = cur
					break
				}
				cur = groups[cur].next_idx
			}
			if gidx < 0 {
				mut n_buckets := buckets.len
				if groups.len * 4 >= n_buckets * 3 {
					if n_buckets >= (1 << 24) {
						return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'group_by hash table full')
					}
					n_buckets *= 2
				}
				// Bucket heads and saved hashes fit in the existing 128-byte per-group allowance.
				est_cost := u64(128) + u64(key_buf.len) * 2 + u64(aggs.len) * 96
				non_str_mem += est_cost
				needed := non_str_mem + cur_str_mem
				if needed > peak_mem {
					acquire_budget_chunked(mut budget, mut mem_lease, needed,
						exec_cfg.memory_budget_bytes)!
					peak_mem = needed
				}
				if n_buckets != buckets.len {
					mut grown := []i32{len: n_buckets, init: -1}
					mut grown_hashes := []u64{len: n_buckets}
					mask = u64(n_buckets - 1)
					for gi in 0 .. groups.len {
						dst := int(group_hashes[gi] & mask)
						groups[gi].next_idx = int(grown[dst])
						grown[dst] = i32(gi)
					}
					unsafe {
						vmemcpy(grown_hashes.data, group_hashes.data,
							groups.len * int(sizeof(u64)))
						group_hashes.free()
						buckets.free()
						buckets = grown
						group_hashes = grown_hashes
					}
					slot = int(h & mask)
				}
				if groups.len == groups.cap {
					next_cap := groups.cap * 2
					mut grown := []AggGroup{cap: next_cap}
					for gi in 0 .. groups.len {
						grown << groups[gi]
					}
					unsafe {
						(&array(&groups)).free()
						groups = grown
					}
				}
				new_idx := groups.len
				grp := create_agg_group_from_views(key_views, r, aggs, agg_input_kinds,
					sem, key_buf, int(buckets[slot]))!
				groups << grp
				group_hashes[new_idx] = h
				buckets[slot] = i32(new_idx)
				gidx = new_idx
			}
			before_s := agg_states_string_bytes(groups[gidx].states)
			fold_row_views_into_flat_states(agg_views, r, mut groups[gidx].states, 0,
				aggs.len)!
			after_s := agg_states_string_bytes(groups[gidx].states)
			if after_s != before_s {
				cur_str_mem = cur_str_mem - before_s + after_s
				needed := non_str_mem + cur_str_mem
				if needed > peak_mem {
					acquire_budget_chunked(mut budget, mut mem_lease, needed,
						exec_cfg.memory_budget_bytes) or {
						errors.destroy_error(err)
						return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'group_by string exceeded memory budget')
					}
					peak_mem = needed
				}
			}
		}
	}

	// Emit groups in bounded batches of exec_cfg.batch_size.
	n_out := ceil_div_pos(groups.len, exec_cfg.batch_size)
	mut out_batches := []columnar.Batch{cap: n_out}
	mut out_ok := false
	defer {
		if !out_ok {
			for i in 0 .. out_batches.len {
				out_batches[i].destroy()
			}
			if out_batches.cap > 0 {
				unsafe { out_batches.free() }
			}
		}
	}
	mut offset := 0
	for offset < groups.len {
		check_ctx_ready(&ctx)!
		rem := groups.len - offset
		take := if rem < exec_cfg.batch_size { rem } else { exec_cfg.batch_size }
		b := build_agg_output_batch(groups, offset, take, keys, aggs, out_schema, sem.nan_policy)!
		out_batches << b
		offset += take
	}
	out_ok = true
	return out_batches, ExecStats{
		batches_in:        u64(inputs.len)
		batches_out:       u64(out_batches.len)
		rows_in:           total_rows_in
		rows_out:          u64(groups.len)
		peak_memory_bytes: peak_mem
	}
}
