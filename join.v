module query

import base.context as bctx
import base.errors
import codec.schema
import collections.hash
import query.columnar

fn derive_join_output_schema(ls &schema.Schema, rs &schema.Schema, cfg JoinConfig) !schema.Schema {
	ln := ls.field_count()
	rn := rs.field_count()
	semi_or_anti := cfg.kind == .left_semi || cfg.kind == .left_anti
	out_cap := if semi_or_anti { ln } else { ln + rn }
	mut specs := []schema.FieldSpec{cap: out_cap}
	mut spec_names := []string{cap: out_cap}
	defer {
		for i in 0 .. spec_names.len {
			if spec_names[i].len > 0 {
				unsafe { spec_names[i].free() }
			}
		}
		if spec_names.cap > 0 {
			unsafe { (&array(&spec_names)).free() }
		}
		if specs.cap > 0 {
			unsafe { specs.free() }
		}
	}
	for i in 0 .. ln {
		fv := ls.field_at(i)!
		oname := concat_prefixed(cfg.left_prefix, fv.name)
		for j in 0 .. spec_names.len {
			if spec_names[j] == oname {
				if oname.len > 0 {
					unsafe { oname.free() }
				}
				return errors.new_literal(err_duplicate_column, .conflict, 'duplicate column in join output')
			}
		}
		spec_names << oname
		req := if cfg.kind == .right_outer || cfg.kind == .full_outer {
			schema.FieldRequirement.optional
		} else {
			fv.requirement
		}
		specs << schema.FieldSpec{
			id:          u32(specs.len + 1)
			name:        oname
			kind:        fv.kind
			requirement: req
			default_val: fv.default_val
			max_bytes:   fv.max_bytes
		}
	}
	if !semi_or_anti {
		for i in 0 .. rn {
			fv := rs.field_at(i)!
			oname := concat_prefixed(cfg.right_prefix, fv.name)
			for j in 0 .. spec_names.len {
				if spec_names[j] == oname {
					if oname.len > 0 {
						unsafe { oname.free() }
					}
					return errors.new_literal(err_duplicate_column, .conflict, 'duplicate column in join output')
				}
			}
			spec_names << oname
			req := if cfg.kind == .left_outer || cfg.kind == .full_outer {
				schema.FieldRequirement.optional
			} else {
				fv.requirement
			}
			specs << schema.FieldSpec{
				id:          u32(specs.len + 1)
				name:        oname
				kind:        fv.kind
				requirement: req
				default_val: fv.default_val
				max_bytes:   fv.max_bytes
			}
		}
	}
	return derive_sequential_schema(ls.name(), specs)
}

fn encode_join_key_into(batch &columnar.Batch, key_indices []int, key_kinds []schema.FieldKind, row int, sem PlanSemantics, null_match NullMatchPolicy, mut key_buf []u8, mut out_matchable &bool) ! {
	m := encode_join_key_row(batch, key_indices, key_kinds, row, sem, null_match, mut key_buf)!
	unsafe {
		*out_matchable = m
	}
}

fn find_schema_col_index(s &schema.Schema, name string) !(int, schema.FieldKind) {
	for i in 0 .. s.field_count() {
		fv := s.field_at(i)!
		if fv.name == name {
			return i, fv.kind
		}
	}
	return errors.new_literal(err_column_not_found, .not_found, 'join key column not found')
}

fn append_join_pair(mut pairs []JoinPair, p JoinPair) {
	if pairs.len >= pairs.cap {
		new_cap := if pairs.cap == 0 { 16 } else { pairs.cap * 2 }
		mut next := []JoinPair{cap: new_cap}
		for item in pairs {
			next << item
		}
		if pairs.cap > 0 {
			unsafe { pairs.free() }
		}
		unsafe {
			pairs = next
		}
	}
	pairs << p
}

fn append_join_pair_budgeted(mut pairs []JoinPair, p JoinPair, build_mem u64, budget_bytes u64) ! {
	next_mem := u64(pairs.len + 1) * u64(sizeof(JoinPair))
	if build_mem > budget_bytes || next_mem > budget_bytes - build_mem {
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'join pairs exceed memory_budget_bytes')
	}
	append_join_pair(mut pairs, p)
}

fn append_batch_owned(mut dst []columnar.Batch, b columnar.Batch) {
	if dst.len >= dst.cap {
		new_cap := if dst.cap == 0 { 8 } else { dst.cap * 2 }
		mut next := []columnar.Batch{cap: new_cap}
		for item in dst {
			next << item
		}
		if dst.cap > 0 {
			unsafe { (&array(&dst)).free() }
		}
		unsafe {
			dst = next
		}
	}
	dst << b
}

fn encode_join_key_row(batch &columnar.Batch, key_indices []int, key_kinds []schema.FieldKind, row int, sem PlanSemantics, null_match NullMatchPolicy, mut key_buf []u8) !bool {
	key_buf.clear()
	mut matchable := true
	for ki in 0 .. key_indices.len {
		col_idx := key_indices[ki]
		kind := key_kinds[ki]
		match kind {
			.bool_t {
				v, valid := batch.bool_column_at(col_idx)!.at(row)!
				ensure_u8_buf_cap(mut key_buf, 2)
				if !valid {
					if null_match == .sql_null_ne_null {
						matchable = false
					}
					key_buf << u8(0)
				} else {
					key_buf << u8(1)
					key_buf << if v { u8(1) } else { u8(0) }
				}
			}
			.i32_t {
				v, valid := batch.column_at[i32](col_idx)!.at(row)!
				ensure_u8_buf_cap(mut key_buf, 5)
				if !valid {
					if null_match == .sql_null_ne_null {
						matchable = false
					}
					key_buf << u8(0)
				} else {
					key_buf << u8(1)
					buf_push_u32_le(mut key_buf, u32(v))
				}
			}
			.i64_t {
				v, valid := batch.column_at[i64](col_idx)!.at(row)!
				ensure_u8_buf_cap(mut key_buf, 9)
				if !valid {
					if null_match == .sql_null_ne_null {
						matchable = false
					}
					key_buf << u8(0)
				} else {
					key_buf << u8(1)
					buf_push_u64_le(mut key_buf, u64(v))
				}
			}
			.u64_t {
				v, valid := batch.column_at[u64](col_idx)!.at(row)!
				ensure_u8_buf_cap(mut key_buf, 9)
				if !valid {
					if null_match == .sql_null_ne_null {
						matchable = false
					}
					key_buf << u8(0)
				} else {
					key_buf << u8(1)
					buf_push_u64_le(mut key_buf, v)
				}
			}
			.f32_t {
				v, valid := batch.column_at[f32](col_idx)!.at(row)!
				ensure_u8_buf_cap(mut key_buf, 9)
				if !valid {
					if null_match == .sql_null_ne_null {
						matchable = false
					}
					key_buf << u8(0)
				} else {
					if sem.nan_policy == .reject_nan && !is_finite_f32(v) {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f32 join key')
					}
					if sem.nan_policy == .ieee_754 && is_nan_f32(v) {
						matchable = false
					}
					key_buf << u8(1)
					buf_push_u64_le(mut key_buf, canon_f64_bits(f64(v)))
				}
			}
			.f64_t {
				v, valid := batch.column_at[f64](col_idx)!.at(row)!
				ensure_u8_buf_cap(mut key_buf, 9)
				if !valid {
					if null_match == .sql_null_ne_null {
						matchable = false
					}
					key_buf << u8(0)
				} else {
					if sem.nan_policy == .reject_nan && !is_finite_f64(v) {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f64 join key')
					}
					if sem.nan_policy == .ieee_754 && is_nan_f64(v) {
						matchable = false
					}
					key_buf << u8(1)
					buf_push_u64_le(mut key_buf, canon_f64_bits(v))
				}
			}
			.string_t {
				ts, valid := batch.string_column_at(col_idx)!.at(row)!
				if !valid {
					ensure_u8_buf_cap(mut key_buf, 1)
					if null_match == .sql_null_ne_null {
						matchable = false
					}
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
				return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported join key type')
			}
		}
	}
	return matchable
}

fn copy_string_col_row(src &columnar.Batch, ci int, src_row int, mut bb columnar.BatchBuilder, dst_ci int) ! {
	ts, valid := src.string_column_at(ci)!.at(src_row)!
	if !valid {
		bb.append_null(dst_ci)!
		return
	}
	s := ts.clone_string()!
	defer {
		if s.len > 0 {
			unsafe { s.free() }
		}
	}
	bb.append_string(dst_ci, s)!
}

fn copy_row_cols_into_builder(src &columnar.Batch, src_row int, mut bb columnar.BatchBuilder, dst_col_offset int, col_kinds []schema.FieldKind) ! {
	for ci in 0 .. col_kinds.len {
		dst_ci := dst_col_offset + ci
		if src_row < 0 {
			bb.append_null(dst_ci)!
			continue
		}
		match col_kinds[ci] {
			.bool_t {
				v, valid := src.bool_column_at(ci)!.at(src_row)!
				if !valid {
					bb.append_null(dst_ci)!
				} else {
					bb.append_bool(dst_ci, v)!
				}
			}
			.i8_t {
				v, valid := src.column_at[i8](ci)!.at(src_row)!
				if !valid {
					bb.append_null(dst_ci)!
				} else {
					bb.append_i8(dst_ci, v)!
				}
			}
			.i16_t {
				v, valid := src.column_at[i16](ci)!.at(src_row)!
				if !valid {
					bb.append_null(dst_ci)!
				} else {
					bb.append_i16(dst_ci, v)!
				}
			}
			.i32_t {
				v, valid := src.column_at[i32](ci)!.at(src_row)!
				if !valid {
					bb.append_null(dst_ci)!
				} else {
					bb.append_i32(dst_ci, v)!
				}
			}
			.i64_t {
				v, valid := src.column_at[i64](ci)!.at(src_row)!
				if !valid {
					bb.append_null(dst_ci)!
				} else {
					bb.append_i64(dst_ci, v)!
				}
			}
			.u8_t {
				v, valid := src.column_at[u8](ci)!.at(src_row)!
				if !valid {
					bb.append_null(dst_ci)!
				} else {
					bb.append_u8(dst_ci, v)!
				}
			}
			.u16_t {
				v, valid := src.column_at[u16](ci)!.at(src_row)!
				if !valid {
					bb.append_null(dst_ci)!
				} else {
					bb.append_u16(dst_ci, v)!
				}
			}
			.u32_t {
				v, valid := src.column_at[u32](ci)!.at(src_row)!
				if !valid {
					bb.append_null(dst_ci)!
				} else {
					bb.append_u32(dst_ci, v)!
				}
			}
			.u64_t {
				v, valid := src.column_at[u64](ci)!.at(src_row)!
				if !valid {
					bb.append_null(dst_ci)!
				} else {
					bb.append_u64(dst_ci, v)!
				}
			}
			.f32_t {
				v, valid := src.column_at[f32](ci)!.at(src_row)!
				if !valid {
					bb.append_null(dst_ci)!
				} else {
					bb.append_f32(dst_ci, v)!
				}
			}
			.f64_t {
				v, valid := src.column_at[f64](ci)!.at(src_row)!
				if !valid {
					bb.append_null(dst_ci)!
				} else {
					bb.append_f64(dst_ci, v)!
				}
			}
			.string_t {
				copy_string_col_row(src, ci, src_row, mut bb, dst_ci)!
			}
			.bytes_t {
				bv, valid := src.bytes_column_at(ci)!.at(src_row)!
				if !valid {
					bb.append_null(dst_ci)!
				} else {
					mut tmp := []u8{len: bv.len(), cap: bv.len()}
					for bi in 0 .. bv.len() {
						tmp[bi] = bv.at(bi) or {
							if tmp.cap > 0 {
								unsafe { tmp.free() }
							}
							return err
						}
					}
					bb.append_bytes(dst_ci, tmp) or {
						if tmp.cap > 0 {
							unsafe { tmp.free() }
						}
						return err
					}
					if tmp.cap > 0 {
						unsafe { tmp.free() }
					}
				}
			}
			else {
				return errors.new_literal(err_unsupported, .unsupported, 'unsupported column kind in join')
			}
		}
	}
}

fn concat_batches_with_schema(batches []columnar.Batch, s &schema.Schema, nan_pol columnar.NaNPolicy) !columnar.Batch {
	mut total_rows := 0
	for b in batches {
		total_rows += b.row_count()
	}
	cols := s.field_count()
	mut col_kinds := []schema.FieldKind{cap: cols}
	defer {
		if col_kinds.cap > 0 {
			unsafe { col_kinds.free() }
		}
	}
	for ci in 0 .. cols {
		col_kinds << s.field_at(ci)!.kind
	}
	mut sum_sbytes := u64(0)
	for ci in 0 .. cols {
		if col_kinds[ci] == .string_t {
			for bi in 0 .. batches.len {
				sv := batches[bi].string_column_at(ci)!
				rc := batches[bi].row_count()
				for r in 0 .. rc {
					ts, valid := sv.at(r)!
					if valid {
						sum_sbytes += u64(ts.len())
					}
				}
			}
		} else if col_kinds[ci] == .bytes_t {
			for bi in 0 .. batches.len {
				bv := batches[bi].bytes_column_at(ci)!
				rc := batches[bi].row_count()
				for r in 0 .. rc {
					v, valid := bv.at(r)!
					if valid {
						sum_sbytes += u64(v.len())
					}
				}
			}
		}
	}
	max_sbytes := if sum_sbytes == 0 {
		1
	} else if sum_sbytes > u64(max_i32) {
		max_i32
	} else {
		int(sum_sbytes)
	}
	max_rows_cfg := if total_rows > 0 { total_rows } else { 1 }
	mut bb := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb = columnar.new_batch_builder(s, columnar.BatchConfig{
			max_rows:         max_rows_cfg
			max_string_bytes: max_sbytes
			nan_policy:       nan_pol
		}) or {
			free_slot(bb)
			return err
		}
	}
	for bi in 0 .. batches.len {
		rc := batches[bi].row_count()
		for r in 0 .. rc {
			copy_row_cols_into_builder(&batches[bi], r, mut bb, 0, col_kinds) or {
				bb.destroy()
				free_slot(bb)
				return err
			}
		}
	}
	res := bb.finish() or {
		bb.destroy()
		free_slot(bb)
		return err
	}
	bb.destroy()
	free_slot(bb)
	return res
}

struct JoinPair {
	left_row  i32
	right_row i32
}

fn sum_var_bytes_for_rows(src &columnar.Batch, col_kinds []schema.FieldKind, pairs []JoinPair, offset int, take int, use_left bool) !u64 {
	mut total := u64(0)
	for ci in 0 .. col_kinds.len {
		if col_kinds[ci] == .string_t {
			sv := src.string_column_at(ci)!
			for i in 0 .. take {
				row := int(if use_left {
					pairs[offset + i].left_row
				} else {
					pairs[offset + i].right_row
				})
				if row >= 0 {
					ts, valid := sv.at(row)!
					if valid {
						total += u64(ts.len())
					}
				}
			}
		} else if col_kinds[ci] == .bytes_t {
			bv := src.bytes_column_at(ci)!
			for i in 0 .. take {
				row := int(if use_left {
					pairs[offset + i].left_row
				} else {
					pairs[offset + i].right_row
				})
				if row >= 0 {
					v, valid := bv.at(row)!
					if valid {
						total += u64(v.len())
					}
				}
			}
		}
	}
	return total
}

fn build_join_output_batch(left &columnar.Batch, right &columnar.Batch, pairs []JoinPair, offset int, take int, left_kinds []schema.FieldKind, right_kinds []schema.FieldKind, semi_or_anti bool, out_schema &schema.Schema, nan_pol columnar.NaNPolicy) !columnar.Batch {
	mut sum_sbytes := sum_var_bytes_for_rows(left, left_kinds, pairs, offset, take, true)!
	if !semi_or_anti {
		sum_sbytes += sum_var_bytes_for_rows(right, right_kinds, pairs, offset, take, false)!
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
			nan_policy:       nan_pol
		}) or {
			free_slot(bb)
			return err
		}
	}
	ln := left_kinds.len
	for i in 0 .. take {
		p := pairs[offset + i]
		copy_row_cols_into_builder(left, int(p.left_row), mut bb, 0, left_kinds) or {
			bb.destroy()
			free_slot(bb)
			return err
		}
		if !semi_or_anti {
			copy_row_cols_into_builder(right, int(p.right_row), mut bb, ln, right_kinds) or {
				bb.destroy()
				free_slot(bb)
				return err
			}
		}
	}
	res := bb.finish() or {
		bb.destroy()
		free_slot(bb)
		return err
	}
	bb.destroy()
	free_slot(bb)
	return res
}

fn join_single_partition(mut ctx bctx.Context, left &columnar.Batch, right &columnar.Batch, cfg JoinConfig, out_schema &schema.Schema, sem PlanSemantics, exec_cfg ExecConfig) !([]columnar.Batch, u64) {
	check_ctx_ready(&ctx)!
	mut ls := alloc_slot[schema.Schema]()!
	unsafe {
		*ls = left.clone_schema() or {
			free_slot(ls)
			return err
		}
	}
	mut rs := alloc_slot[schema.Schema]()!
	unsafe {
		*rs = right.clone_schema() or {
			ls.destroy()
			free_slot(ls)
			free_slot(rs)
			return err
		}
	}
	defer {
		ls.destroy()
		rs.destroy()
		free_slot(ls)
		free_slot(rs)
	}

	lrows := left.row_count()
	rrows := right.row_count()
	if lrows > max_i32 || rrows > max_i32 {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'join partition exceeds i32 row index')
	}

	// Account build-side memory against exec_cfg.memory_budget_bytes.
	build_mem := right.size_bytes() + u64(rrows) * 16 + 64
	if build_mem > exec_cfg.memory_budget_bytes {
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'join build side exceeds memory budget')
	}

	mut l_key_idx := []int{cap: cfg.on_left.len}
	mut r_key_idx := []int{cap: cfg.on_right.len}
	mut key_kinds := []schema.FieldKind{cap: cfg.on_left.len}
	mut left_kinds := []schema.FieldKind{cap: ls.field_count()}
	mut right_kinds := []schema.FieldKind{cap: rs.field_count()}
	defer {
		if l_key_idx.cap > 0 {
			unsafe { l_key_idx.free() }
		}
		if r_key_idx.cap > 0 {
			unsafe { r_key_idx.free() }
		}
		if key_kinds.cap > 0 {
			unsafe { key_kinds.free() }
		}
		if left_kinds.cap > 0 {
			unsafe { left_kinds.free() }
		}
		if right_kinds.cap > 0 {
			unsafe { right_kinds.free() }
		}
	}
	for i in 0 .. ls.field_count() {
		left_kinds << ls.field_at(i)!.kind
	}
	for i in 0 .. rs.field_count() {
		right_kinds << rs.field_at(i)!.kind
	}
	for i in 0 .. cfg.on_left.len {
		li, lk := find_schema_col_index(ls, cfg.on_left[i])!
		ri, rk := find_schema_col_index(rs, cfg.on_right[i])!
		if lk != rk {
			return errors.new_literal(err_type_mismatch, .invalid_input, 'join key types must match')
		}
		l_key_idx << li
		r_key_idx << ri
		key_kinds << lk
	}

	hb := hash.new_hash_builder(exec_cfg.hash_seed)
	mut map_buckets := hash.new_hash_map[u64, int](hash.HashMapConfig{
		initial_cap:  16
		max_cap:      1 << 24
		max_load_num: 3
		max_load_den: 4
		seed:         exec_cfg.hash_seed
	}, hash.hash_u64_key, hash.eq_u64) or {
		errors.destroy_error(err)
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'join hash map init failed')
	}
	defer {
		map_buckets.destroy()
	}

	mut r_next := []int{len: rrows, init: -1}
	defer {
		if r_next.cap > 0 {
			unsafe { r_next.free() }
		}
	}
	mut r_tail_map := hash.new_hash_map[u64, int](hash.HashMapConfig{
		initial_cap:  16
		max_cap:      1 << 24
		max_load_num: 3
		max_load_den: 4
		seed:         exec_cfg.hash_seed
	}, hash.hash_u64_key, hash.eq_u64) or {
		errors.destroy_error(err)
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'join tail map init failed')
	}
	mut r_keys := [][]u8{len: rrows}
	mut r_matchable := []bool{len: rrows, init: false}
	mut r_matched := []bool{len: rrows, init: false}
	defer {
		r_tail_map.destroy()
		for i in 0 .. r_keys.len {
			if r_keys[i].cap > 0 {
				unsafe { r_keys[i].free() }
			}
		}
		if r_keys.cap > 0 {
			unsafe { (&array(&r_keys)).free() }
		}
		if r_matchable.cap > 0 {
			unsafe { r_matchable.free() }
		}
		if r_matched.cap > 0 {
			unsafe { r_matched.free() }
		}
	}

	mut key_buf := []u8{cap: 64}
	defer {
		if key_buf.cap > 0 {
			unsafe { key_buf.free() }
		}
	}

	for rr in 0 .. rrows {
		mut m := false
		encode_join_key_into(right, r_key_idx, key_kinds, rr, sem, cfg.null_match,
			mut key_buf, mut &m)!
		r_matchable[rr] = m
		if !m {
			continue
		}
		mut kb := []u8{len: key_buf.len, cap: key_buf.len}
		for bi in 0 .. key_buf.len {
			kb[bi] = key_buf[bi]
		}
		r_keys[rr] = kb
		h := hb.hash_bytes(key_buf)
		if tail := r_tail_map.get(h) {
			r_next[tail] = rr
			r_tail_map.set(h, rr) or {
				errors.destroy_error(err)
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'join tail map full')
			}
		} else {
			map_buckets.set(h, rr) or {
				errors.destroy_error(err)
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'join hash map full')
			}
			r_tail_map.set(h, rr) or {
				errors.destroy_error(err)
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'join tail map full')
			}
		}
	}

	mut pairs := []JoinPair{cap: 16}
	defer {
		if pairs.cap > 0 {
			unsafe { pairs.free() }
		}
	}

	for lr in 0 .. lrows {
		if lr & 1023 == 0 {
			check_ctx_ready(&ctx)!
		}
		mut m := false
		encode_join_key_into(left, l_key_idx, key_kinds, lr, sem, cfg.null_match,
			mut key_buf, mut &m)!
		mut match_count := 0
		if m {
			h := hb.hash_bytes(key_buf)
			if head := map_buckets.get(h) {
				mut cur := head
				mut stop_probe := false
				for cur >= 0 && !stop_probe {
					if r_matchable[cur] && r_keys[cur] == key_buf {
						match_count++
						match cfg.kind {
							.inner, .left_outer {
								append_join_pair_budgeted(mut pairs, JoinPair{
									left_row:  i32(lr)
									right_row: i32(cur)
								}, build_mem, exec_cfg.memory_budget_bytes)!
							}
							.right_outer, .full_outer {
								r_matched[cur] = true
								append_join_pair_budgeted(mut pairs, JoinPair{
									left_row:  i32(lr)
									right_row: i32(cur)
								}, build_mem, exec_cfg.memory_budget_bytes)!
							}
							.left_semi {
								append_join_pair_budgeted(mut pairs, JoinPair{
									left_row:  i32(lr)
									right_row: i32(-1)
								}, build_mem, exec_cfg.memory_budget_bytes)!
								stop_probe = true
							}
							.left_anti {
								stop_probe = true
							}
							.unset {}
						}
					}
					cur = r_next[cur]
				}
			}
		}
		if match_count == 0 {
			if cfg.kind in [.left_outer, .full_outer, .left_anti] {
				append_join_pair_budgeted(mut pairs, JoinPair{
					left_row:  i32(lr)
					right_row: i32(-1)
				}, build_mem, exec_cfg.memory_budget_bytes)!
			}
		}
	}

	if cfg.kind in [.right_outer, .full_outer] {
		for rr in 0 .. rrows {
			if !r_matched[rr] {
				append_join_pair_budgeted(mut pairs, JoinPair{
					left_row:  i32(-1)
					right_row: i32(rr)
				}, build_mem, exec_cfg.memory_budget_bytes)!
			}
		}
	}

	semi_or_anti := cfg.kind == .left_semi || cfg.kind == .left_anti
	nan_col := make_col_nan_policy(sem.nan_policy)
	n_out := ceil_div_pos(pairs.len, exec_cfg.batch_size)
	mut out_batches := []columnar.Batch{cap: n_out}
	mut ok := false
	defer {
		if !ok {
			for i in 0 .. out_batches.len {
				out_batches[i].destroy()
			}
			if out_batches.cap > 0 {
				unsafe { out_batches.free() }
			}
		}
	}
	mut offset := 0
	for offset < pairs.len {
		check_ctx_ready(&ctx)!
		rem := pairs.len - offset
		take := if rem < exec_cfg.batch_size { rem } else { exec_cfg.batch_size }
		b := build_join_output_batch(left, right, pairs, offset, take, left_kinds, right_kinds,
			semi_or_anti, out_schema, nan_col)!
		out_batches << b
		offset += take
	}
	ok = true
	pairs_mem := u64(pairs.len) * u64(sizeof(JoinPair))
	return out_batches, build_mem + pairs_mem
}

fn build_partition_batch(src &columnar.Batch, rows []int, s &schema.Schema, nan_pol columnar.NaNPolicy) !columnar.Batch {
	cols := s.field_count()
	mut col_kinds := []schema.FieldKind{cap: cols}
	defer {
		if col_kinds.cap > 0 {
			unsafe { col_kinds.free() }
		}
	}
	for ci in 0 .. cols {
		col_kinds << s.field_at(ci)!.kind
	}
	mut sum_sbytes := u64(0)
	for ci in 0 .. cols {
		if col_kinds[ci] == .string_t {
			sv := src.string_column_at(ci)!
			for r in rows {
				ts, valid := sv.at(r)!
				if valid {
					sum_sbytes += u64(ts.len())
				}
			}
		} else if col_kinds[ci] == .bytes_t {
			bv := src.bytes_column_at(ci)!
			for r in rows {
				v, valid := bv.at(r)!
				if valid {
					sum_sbytes += u64(v.len())
				}
			}
		}
	}
	max_sbytes := if sum_sbytes == 0 {
		1
	} else if sum_sbytes > u64(max_i32) {
		max_i32
	} else {
		int(sum_sbytes)
	}
	max_r := if rows.len > 0 { rows.len } else { 1 }
	mut bb := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb = columnar.new_batch_builder(s, columnar.BatchConfig{
			max_rows:         max_r
			max_string_bytes: max_sbytes
			nan_policy:       nan_pol
		}) or {
			free_slot(bb)
			return err
		}
	}
	for r in rows {
		copy_row_cols_into_builder(src, r, mut bb, 0, col_kinds) or {
			bb.destroy()
			free_slot(bb)
			return err
		}
	}
	res := bb.finish() or {
		bb.destroy()
		free_slot(bb)
		return err
	}
	bb.destroy()
	free_slot(bb)
	return res
}

fn join_grace_spilled(mut ctx bctx.Context, left &columnar.Batch, right &columnar.Batch, cfg JoinConfig, out_schema &schema.Schema, sem PlanSemantics, exec_cfg ExecConfig) !([]columnar.Batch, u64, u64, u64) {
	mut spill := new_spill_store(exec_cfg.spill_policy, exec_cfg.spill_dir, exec_cfg.max_spill_bytes)!
	defer {
		spill.destroy()
	}
	mut ls := alloc_slot[schema.Schema]()!
	unsafe {
		*ls = left.clone_schema() or {
			free_slot(ls)
			return err
		}
	}
	mut rs := alloc_slot[schema.Schema]()!
	unsafe {
		*rs = right.clone_schema() or {
			ls.destroy()
			free_slot(ls)
			free_slot(rs)
			return err
		}
	}
	defer {
		ls.destroy()
		rs.destroy()
		free_slot(ls)
		free_slot(rs)
	}
	mut l_key_idx := []int{cap: cfg.on_left.len}
	mut r_key_idx := []int{cap: cfg.on_right.len}
	mut key_kinds := []schema.FieldKind{cap: cfg.on_left.len}
	defer {
		if l_key_idx.cap > 0 {
			unsafe { l_key_idx.free() }
		}
		if r_key_idx.cap > 0 {
			unsafe { r_key_idx.free() }
		}
		if key_kinds.cap > 0 {
			unsafe { key_kinds.free() }
		}
	}
	for i in 0 .. cfg.on_left.len {
		li, lk := find_schema_col_index(ls, cfg.on_left[i])!
		ri, rk := find_schema_col_index(rs, cfg.on_right[i])!
		if lk != rk {
			return errors.new_literal(err_type_mismatch, .invalid_input, 'join key types must match')
		}
		l_key_idx << li
		r_key_idx << ri
		key_kinds << lk
	}

	num_parts := 4
	hb := hash.new_hash_builder(exec_cfg.hash_seed)
	mut l_parts := [][]int{len: num_parts}
	mut r_parts := [][]int{len: num_parts}
	for p in 0 .. num_parts {
		l_parts[p] = []int{cap: left.row_count()}
		r_parts[p] = []int{cap: right.row_count()}
	}
	defer {
		for p in 0 .. num_parts {
			if l_parts[p].cap > 0 {
				unsafe { l_parts[p].free() }
			}
			if r_parts[p].cap > 0 {
				unsafe { r_parts[p].free() }
			}
		}
		unsafe {
			(&array(&l_parts)).free()
			(&array(&r_parts)).free()
		}
	}
	mut key_buf := []u8{cap: 64}
	defer {
		if key_buf.cap > 0 {
			unsafe { key_buf.free() }
		}
	}

	for lr in 0 .. left.row_count() {
		mut m := false
		encode_join_key_into(left, l_key_idx, key_kinds, lr, sem, cfg.null_match,
			mut key_buf, mut &m)!
		p := if m { int(hb.hash_bytes(key_buf) & u64(num_parts - 1)) } else { 0 }
		l_parts[p] << lr
	}
	for rr in 0 .. right.row_count() {
		mut m := false
		encode_join_key_into(right, r_key_idx, key_kinds, rr, sem, cfg.null_match,
			mut key_buf, mut &m)!
		p := if m { int(hb.hash_bytes(key_buf) & u64(num_parts - 1)) } else { 0 }
		r_parts[p] << rr
	}

	nan_col := make_col_nan_policy(sem.nan_policy)
	mut l_spill_ids := []int{len: num_parts, init: -1}
	mut r_spill_ids := []int{len: num_parts, init: -1}
	defer {
		if l_spill_ids.cap > 0 {
			unsafe { l_spill_ids.free() }
		}
		if r_spill_ids.cap > 0 {
			unsafe { r_spill_ids.free() }
		}
	}

	for p in 0 .. num_parts {
		mut lb := alloc_slot[columnar.Batch]()!
		unsafe {
			*lb = build_partition_batch(left, l_parts[p], ls, nan_col) or {
				free_slot(lb)
				return err
			}
		}
		lid := spill.spill_batch(lb) or {
			lb.destroy()
			free_slot(lb)
			return err
		}
		lb.destroy()
		free_slot(lb)
		l_spill_ids[p] = lid

		mut rb := alloc_slot[columnar.Batch]()!
		unsafe {
			*rb = build_partition_batch(right, r_parts[p], rs, nan_col) or {
				free_slot(rb)
				return err
			}
		}
		rid := spill.spill_batch(rb) or {
			rb.destroy()
			free_slot(rb)
			return err
		}
		rb.destroy()
		free_slot(rb)
		r_spill_ids[p] = rid
	}

	mut out_batches := []columnar.Batch{cap: 8}
	mut ok := false
	defer {
		if !ok {
			for i in 0 .. out_batches.len {
				out_batches[i].destroy()
			}
			if out_batches.cap > 0 {
				unsafe { (&array(&out_batches)).free() }
			}
		}
	}
	mut peak_mem := u64(0)
	for p in 0 .. num_parts {
		check_ctx_ready(&ctx)!
		mut lb := alloc_slot[columnar.Batch]()!
		unsafe {
			*lb = spill.read_batch(l_spill_ids[p], nan_col) or {
				free_slot(lb)
				return err
			}
		}
		mut rb := alloc_slot[columnar.Batch]() or {
			lb.destroy()
			free_slot(lb)
			return err
		}
		unsafe {
			*rb = spill.read_batch(r_spill_ids[p], nan_col) or {
				lb.destroy()
				free_slot(lb)
				free_slot(rb)
				return err
			}
		}
		part_batches, pmem := join_single_partition(mut ctx, lb, rb, cfg, out_schema,
			sem, exec_cfg) or {
			lb.destroy()
			rb.destroy()
			free_slot(lb)
			free_slot(rb)
			return err
		}
		lb.destroy()
		rb.destroy()
		free_slot(lb)
		free_slot(rb)
		if pmem > peak_mem {
			peak_mem = pmem
		}
		for pb in part_batches {
			append_batch_owned(mut out_batches, pb)
		}
		if part_batches.cap > 0 {
			unsafe { (&array(&part_batches)).free() }
		}
	}
	sb := spill.spilled_batches()
	sbytes := spill.spilled_bytes()
	spill.close()!
	ok = true
	return out_batches, peak_mem, sb, sbytes
}

fn exec_hash_join(mut ctx bctx.Context, left_batches []columnar.Batch, ls &schema.Schema, right_batches []columnar.Batch, rs &schema.Schema, cfg JoinConfig, out_schema &schema.Schema, sem PlanSemantics, exec_cfg ExecConfig) !([]columnar.Batch, ExecStats) {
	check_ctx_ready(&ctx)!
	mut actual_ls_slot := alloc_slot[schema.Schema]()!
	mut has_actual_ls := false
	mut actual_rs_slot := alloc_slot[schema.Schema]()!
	mut has_actual_rs := false
	defer {
		if has_actual_ls {
			actual_ls_slot.destroy()
		}
		free_slot(actual_ls_slot)
		if has_actual_rs {
			actual_rs_slot.destroy()
		}
		free_slot(actual_rs_slot)
	}
	if left_batches.len > 0 {
		unsafe {
			*actual_ls_slot = left_batches[0].clone_schema()!
		}
		has_actual_ls = true
	}
	if right_batches.len > 0 {
		unsafe {
			*actual_rs_slot = right_batches[0].clone_schema()!
		}
		has_actual_rs = true
	}
	nan_col := make_col_nan_policy(sem.nan_policy)
	mut left := alloc_slot[columnar.Batch]()!
	unsafe {
		*left = concat_batches_with_schema(left_batches, if has_actual_ls {
			actual_ls_slot
		} else {
			ls
		}, nan_col) or {
			free_slot(left)
			return err
		}
	}
	defer {
		left.destroy()
		free_slot(left)
	}
	mut right := alloc_slot[columnar.Batch]()!
	unsafe {
		*right = concat_batches_with_schema(right_batches, if has_actual_rs {
			actual_rs_slot
		} else {
			rs
		}, nan_col) or {
			free_slot(right)
			return err
		}
	}
	defer {
		right.destroy()
		free_slot(right)
	}
	rows_in := u64(left.row_count() + right.row_count())
	batches_in := u64(left_batches.len + right_batches.len)

	build_mem := right.size_bytes() + u64(right.row_count()) * 16 + 64
	if build_mem > exec_cfg.memory_budget_bytes {
		if exec_cfg.spill_policy == .forbid_spill {
			return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'join build side exceeds memory budget')
		}
		out_batches, pmem, sb, sbytes := join_grace_spilled(mut ctx, left, right, cfg,
			out_schema, sem, exec_cfg)!
		mut rows_out := u64(0)
		for b in out_batches {
			rows_out += u64(b.row_count())
		}
		return out_batches, ExecStats{
			batches_in:        batches_in
			batches_out:       u64(out_batches.len)
			rows_in:           rows_in
			rows_out:          rows_out
			peak_memory_bytes: pmem
			spilled_batches:   sb
			spilled_bytes:     sbytes
		}
	}

	out_batches, pmem := join_single_partition(mut ctx, left, right, cfg, out_schema,
		sem, exec_cfg) or {
		if exec_cfg.spill_policy != .forbid_spill
			&& errors.code_of(err) == err_memory_budget_exceeded {
			errors.destroy_error(err)
			spilled_batches, spmem, sb, sbytes := join_grace_spilled(mut ctx, left, right,
				cfg, out_schema, sem, exec_cfg)!
			mut rows_out := u64(0)
			for b in spilled_batches {
				rows_out += u64(b.row_count())
			}
			return spilled_batches, ExecStats{
				batches_in:        batches_in
				batches_out:       u64(spilled_batches.len)
				rows_in:           rows_in
				rows_out:          rows_out
				peak_memory_bytes: spmem
				spilled_batches:   sb
				spilled_bytes:     sbytes
			}
		}
		return err
	}
	mut rows_out := u64(0)
	for b in out_batches {
		rows_out += u64(b.row_count())
	}
	return out_batches, ExecStats{
		batches_in:        batches_in
		batches_out:       u64(out_batches.len)
		rows_in:           rows_in
		rows_out:          rows_out
		peak_memory_bytes: pmem
	}
}

// hash_join_batches executes a vectorized 6-kind hash join directly over two batches
// using explicit PlanSemantics and ExecConfig.
pub fn hash_join_batches(mut ctx bctx.Context, left &columnar.Batch, right &columnar.Batch, cfg JoinConfig, semantics PlanSemantics, exec_cfg ExecConfig) !columnar.Batch {
	cfg.validate()!
	semantics.validate()!
	exec_cfg.validate()!
	check_ctx_ready(&ctx)!
	if left == unsafe { nil } || !left.is_valid() || right == unsafe { nil } || !right.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized join batch')
	}
	mut ls := alloc_slot[schema.Schema]()!
	unsafe {
		*ls = left.clone_schema() or {
			free_slot(ls)
			return err
		}
	}
	mut rs := alloc_slot[schema.Schema]()!
	unsafe {
		*rs = right.clone_schema() or {
			ls.destroy()
			free_slot(ls)
			free_slot(rs)
			return err
		}
	}
	mut out_schema := alloc_slot[schema.Schema]()!
	unsafe {
		*out_schema = derive_join_output_schema(ls, rs, cfg) or {
			ls.destroy()
			rs.destroy()
			free_slot(ls)
			free_slot(rs)
			free_slot(out_schema)
			return err
		}
	}
	defer {
		ls.destroy()
		rs.destroy()
		out_schema.destroy()
		free_slot(ls)
		free_slot(rs)
		free_slot(out_schema)
	}
	nan_col := make_col_nan_policy(semantics.nan_policy)
	build_mem := right.size_bytes() + u64(right.row_count()) * 16 + 64
	if build_mem > exec_cfg.memory_budget_bytes {
		if exec_cfg.spill_policy == .forbid_spill {
			return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'join build side exceeds memory budget')
		}
		mut sp_batches, _, _, _ := join_grace_spilled(mut ctx, left, right, cfg, out_schema,
			semantics, exec_cfg)!
		defer {
			for i in 0 .. sp_batches.len {
				sp_batches[i].destroy()
			}
			if sp_batches.cap > 0 {
				unsafe { sp_batches.free() }
			}
		}
		return concat_batches_with_schema(sp_batches, out_schema, nan_col)
	}
	mut in_batches, _ := join_single_partition(mut ctx, left, right, cfg, out_schema,
		semantics, exec_cfg) or {
		if exec_cfg.spill_policy != .forbid_spill
			&& errors.code_of(err) == err_memory_budget_exceeded {
			errors.destroy_error(err)
			mut sp_batches, _, _, _ := join_grace_spilled(mut ctx, left, right, cfg, out_schema,
				semantics, exec_cfg)!
			defer {
				for i in 0 .. sp_batches.len {
					sp_batches[i].destroy()
				}
				if sp_batches.cap > 0 {
					unsafe { sp_batches.free() }
				}
			}
			return concat_batches_with_schema(sp_batches, out_schema, nan_col)
		}
		return err
	}
	defer {
		for i in 0 .. in_batches.len {
			in_batches[i].destroy()
		}
		if in_batches.cap > 0 {
			unsafe { in_batches.free() }
		}
	}
	return concat_batches_with_schema(in_batches, out_schema, nan_col)
}
