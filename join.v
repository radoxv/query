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

fn encode_join_key_views_row(key_views []AggColView, row int, sem PlanSemantics, null_match NullMatchPolicy, mut key_buf []u8) !bool {
	key_buf.clear()
	mut matchable := true
	for ki in 0 .. key_views.len {
		kv := &key_views[ki]
		match kv.kind {
			.bool_t {
				v, valid := kv.col_bool.at(row)!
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
				v, valid := kv.col_i32.at(row)!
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
				v, valid := kv.col_i64.at(row)!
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
				v, valid := kv.col_u64.at(row)!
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
				v, valid := kv.col_f32.at(row)!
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
				v, valid := kv.col_f64.at(row)!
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
				ts, valid := kv.col_str.at(row)!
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

fn encode_join_key_views_into(key_views []AggColView, row int, sem PlanSemantics, null_match NullMatchPolicy, mut key_buf []u8, mut out_matchable &bool) ! {
	m := encode_join_key_views_row(key_views, row, sem, null_match, mut key_buf)!
	unsafe {
		*out_matchable = m
	}
}

fn resolve_batch_out_views(src &columnar.Batch, col_kinds []schema.FieldKind) ![]TopNOutColView {
	mut views := []TopNOutColView{cap: col_kinds.len}
	mut ok := false
	defer {
		if !ok && views.cap > 0 {
			unsafe { views.free() }
		}
	}
	for ci in 0 .. col_kinds.len {
		views << resolve_topn_out_col_view(src, ci, col_kinds[ci])!
	}
	ok = true
	return views
}

fn copy_row_views_into_builder(views []TopNOutColView, src_row int, mut bb columnar.BatchBuilder, dst_col_offset int) ! {
	for ci in 0 .. views.len {
		dst_ci := dst_col_offset + ci
		if src_row < 0 {
			bb.append_null(dst_ci)!
			continue
		}
		append_topn_out_cell(&views[ci], src_row, dst_ci, mut bb)!
	}
}

// JoinBloomFilter is a cache-friendly 64-bit register-blocked Bloom filter (k=3 bits per 64-bit
// word, capped at 2^19 words) built over the 64-bit SipHash-2-4 key hashes computed during build.
struct JoinBloomFilter {
mut:
	words []u64
	mask  u64
	valid bool
}

fn join_bloom_word_count(expected_keys int) int {
	if expected_keys <= 0 {
		return 0
	}
	// ~10-16 bits/key (expected_keys / 6 u64 words) -> compact cache footprint with 1 u64 load per probe.
	need := expected_keys / 6
	mut w := 8
	for w < need && w < (1 << 19) {
		w <<= 1
	}
	return w
}

fn new_join_bloom_filter(num_words int) JoinBloomFilter {
	if num_words <= 0 {
		return JoinBloomFilter{}
	}
	return JoinBloomFilter{
		words: []u64{len: num_words, cap: num_words}
		mask:  u64(num_words - 1)
		valid: true
	}
}

fn join_bloom_word_idx(h u64, mask u64) int {
	// Derive word index from upper mixed bits so low bits fixed by radix partitioning
	// do not collapse Bloom buckets inside depth-0 spilled partitions.
	return int(((h >> 24) ^ (h >> 43)) & mask)
}

fn join_bloom_bit_mask(h u64) u64 {
	h2 := (h * u64(0x9e3779b97f4a7c15)) ^ (h >> 29)
	b0 := (h2 >> 46) & u64(63)
	b1 := (h2 >> 52) & u64(63)
	b2 := (h2 >> 58) & u64(63)
	return (u64(1) << b0) | (u64(1) << b1) | (u64(1) << b2)
}

fn (mut bf JoinBloomFilter) add(h u64) {
	if !bf.valid {
		return
	}
	bf.words[join_bloom_word_idx(h, bf.mask)] |= join_bloom_bit_mask(h)
}

fn (bf &JoinBloomFilter) might_contain(h u64) bool {
	if !bf.valid {
		return true
	}
	m := join_bloom_bit_mask(h)
	return (bf.words[join_bloom_word_idx(h, bf.mask)] & m) == m
}

fn (mut bf JoinBloomFilter) destroy() {
	if bf.words.cap > 0 {
		unsafe { bf.words.free() }
	}
	bf = JoinBloomFilter{}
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

fn concat_batches_with_schema(batches []columnar.Batch, s &schema.Schema, nan_pol columnar.NaNPolicy) !columnar.Batch {
	mut total_rows := 0
	for b in batches {
		rc := b.row_count()
		if total_rows > max_int - rc {
			return errors.new_literal(err_overflow, .invalid_input, 'concatenated row count overflow')
		}
		total_rows += rc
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
		if rc == 0 {
			continue
		}
		mut views := resolve_batch_out_views(&batches[bi], col_kinds) or {
			bb.destroy()
			free_slot(bb)
			return err
		}
		for r in 0 .. rc {
			copy_row_views_into_builder(views, r, mut bb, 0) or {
				if views.cap > 0 {
					unsafe { views.free() }
				}
				bb.destroy()
				free_slot(bb)
				return err
			}
		}
		if views.cap > 0 {
			unsafe { views.free() }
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

fn sum_var_bytes_for_views(views []TopNOutColView, pairs []JoinPair, offset int, take int, use_left bool) !u64 {
	mut total := u64(0)
	for ci in 0 .. views.len {
		if views[ci].kind == .string_t {
			for i in 0 .. take {
				row := int(if use_left {
					pairs[offset + i].left_row
				} else {
					pairs[offset + i].right_row
				})
				if row >= 0 {
					ts, valid := views[ci].col_str.at(row)!
					if valid {
						total += u64(ts.len())
					}
				}
			}
		} else if views[ci].kind == .bytes_t {
			for i in 0 .. take {
				row := int(if use_left {
					pairs[offset + i].left_row
				} else {
					pairs[offset + i].right_row
				})
				if row >= 0 {
					v, valid := views[ci].col_bytes.at(row)!
					if valid {
						total += u64(v.len())
					}
				}
			}
		}
	}
	return total
}

fn build_join_output_batch_views(l_views []TopNOutColView, r_views []TopNOutColView, pairs []JoinPair, offset int, take int, semi_or_anti bool, out_schema &schema.Schema, nan_pol columnar.NaNPolicy) !columnar.Batch {
	mut sum_sbytes := sum_var_bytes_for_views(l_views, pairs, offset, take, true)!
	if !semi_or_anti {
		sum_sbytes += sum_var_bytes_for_views(r_views, pairs, offset, take, false)!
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
	ln := l_views.len
	for i in 0 .. take {
		p := pairs[offset + i]
		copy_row_views_into_builder(l_views, int(p.left_row), mut bb, 0) or {
			bb.destroy()
			free_slot(bb)
			return err
		}
		if !semi_or_anti {
			copy_row_views_into_builder(r_views, int(p.right_row), mut bb, ln) or {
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

fn join_bucket_count(rows int, row_bytes u64) int {
	// Fit the flat heads inside the existing per-row build allowance.
	slots := (u64(rows) * (16 - row_bytes) + 64 - u64(sizeof(int))) / u64(sizeof(i32))
	mut cap := 1
	for cap < rows && cap < (1 << 24) && u64(cap) * 2 <= slots {
		cap <<= 1
	}
	return cap
}

fn join_build_base_bytes(right &columnar.Batch) u64 {
	return right.size_bytes() + u64(right.row_count()) * 16 + 64
}

fn append_join_key(mut arena []u8, key []u8, limit u64) ! {
	max_cap := int(if limit < u64(max_int) { limit } else { u64(max_int) })
	if key.len > max_cap - arena.len {
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'join key arena exceeds memory budget')
	}
	end := arena.len + key.len
	if end > arena.cap {
		doubled := if arena.cap <= max_cap / 2 { arena.cap * 2 } else { max_cap }
		cap := if end > doubled { end } else { doubled }
		mut grown := []u8{len: arena.len, cap: cap}
		if arena.len > 0 {
			unsafe {
				vmemcpy(grown.data, arena.data, arena.len)
				arena.free()
			}
		}
		unsafe { arena = grown }
	}
	if key.len > 0 {
		unsafe {
			vmemcpy(&u8(arena.data) + arena.len, key.data, key.len)
			arena.len = end
		}
	}
}

fn mark_join_built(build_ready &bool) {
	if build_ready != unsafe { nil } {
		mut ready := unsafe { build_ready }
		unsafe { *ready = true }
	}
}

fn join_single_partition_impl(mut ctx bctx.Context, left &columnar.Batch, right &columnar.Batch, cfg JoinConfig, out_schema &schema.Schema, sem PlanSemantics, exec_cfg ExecConfig, enable_bloom bool, ext_r_matched &bool, build_ready &bool) !([]columnar.Batch, u64) {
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
	if lrows > max_i32 || rrows > max_i32 || rrows == max_int {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'join partition exceeds i32 row index')
	}

	// Account build-side memory against exec_cfg.memory_budget_bytes.
	base_build_mem := join_build_base_bytes(right)
	if base_build_mem > exec_cfg.memory_budget_bytes {
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'join build side exceeds memory budget')
	}

	mut bloom_words := 0
	mut bloom_bytes := u64(0)
	if enable_bloom && rrows >= 64 && lrows >= 64 {
		cand_words := join_bloom_word_count(rrows)
		cand_bytes := u64(cand_words) * u64(sizeof(u64))
		rem_budget := exec_cfg.memory_budget_bytes - base_build_mem
		if cand_bytes <= rem_budget / 4 {
			bloom_words = cand_words
			bloom_bytes = cand_bytes
		}
	}
	mut build_mem := base_build_mem + bloom_bytes

	mut l_key_views := []AggColView{cap: cfg.on_left.len}
	mut r_key_views := []AggColView{cap: cfg.on_right.len}
	mut left_kinds := []schema.FieldKind{cap: ls.field_count()}
	mut right_kinds := []schema.FieldKind{cap: rs.field_count()}
	defer {
		if l_key_views.cap > 0 {
			unsafe { l_key_views.free() }
		}
		if r_key_views.cap > 0 {
			unsafe { r_key_views.free() }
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
		l_key_views << resolve_agg_col_view(left, li, lk)!
		r_key_views << resolve_agg_col_view(right, ri, rk)!
	}

	hb := hash.new_hash_builder(exec_cfg.hash_seed)
	single_int_key := cfg.on_left.len == 1 && l_key_views[0].kind in [.i32_t, .i64_t, .u64_t]
	track_right := cfg.kind in [.right_outer, .full_outer]
	payload_bytes := if single_int_key { sizeof(u64) + sizeof(bool) } else { sizeof(int) }
	match_bytes := if track_right { sizeof(bool) } else { 0 }
	mut buckets := []i32{len: join_bucket_count(rrows, u64(sizeof(i32) + payload_bytes + match_bytes)), init: -1}
	mask := u64(buckets.len - 1)
	defer {
		unsafe { buckets.free() }
	}

	mut bf := new_join_bloom_filter(bloom_words)
	defer {
		bf.destroy()
	}

	mut r_next := []i32{len: rrows, init: -1}
	mut r_matched := if track_right { []bool{len: rrows} } else { []bool{} }
	defer {
		if r_next.cap > 0 {
			unsafe { r_next.free() }
		}
		if r_matched.cap > 0 {
			unsafe { r_matched.free() }
		}
	}

	mut pairs := []JoinPair{cap: 16}
	defer {
		if pairs.cap > 0 {
			unsafe { pairs.free() }
		}
	}

	if single_int_key {
		ikind := l_key_views[0].kind
		mut r_ik := []u64{len: rrows, cap: rrows}
		mut r_is_null := []bool{len: rrows, cap: rrows}
		defer {
			if r_ik.cap > 0 {
				unsafe { r_ik.free() }
			}
			if r_is_null.cap > 0 {
				unsafe { r_is_null.free() }
			}
		}
		null_eq := cfg.null_match == .null_equals_null
		null_hash := hb.hash_u64(u64(0)) ^ u64(0x517cc1b727220a95)
		use_bloom_build := bf.valid
		// Prepending in reverse row order keeps matches in ascending build-side order.
		for rr := rrows - 1; rr >= 0; rr-- {
			mut valid := false
			mut kval := u64(0)
			if ikind == .i64_t {
				if v := r_key_views[0].col_i64.value(rr) {
					valid = true
					kval = u64(v)
				}
			} else if ikind == .i32_t {
				if v := r_key_views[0].col_i32.value(rr) {
					valid = true
					kval = u64(v)
				}
			} else {
				if v := r_key_views[0].col_u64.value(rr) {
					valid = true
					kval = v
				}
			}
			if !valid && !null_eq {
				continue
			}
			r_is_null[rr] = !valid
			r_ik[rr] = kval
			h := if valid { hb.hash_u64(kval) } else { null_hash }
			if use_bloom_build {
				bf.add(h)
			}
			slot := int(h & mask)
			r_next[rr] = buckets[slot]
			buckets[slot] = i32(rr)
		}
		mark_join_built(build_ready)

		mut active_bloom := bf.valid
		mut bloom_sampled := 0
		mut bloom_passed := 0
		for lr := 0; lr < lrows; lr++ {
			if lr & 1023 == 0 {
				check_ctx_ready(&ctx)!
			}
			mut valid := false
			mut kval := u64(0)
			if ikind == .i64_t {
				if v := l_key_views[0].col_i64.value(lr) {
					valid = true
					kval = u64(v)
				}
			} else if ikind == .i32_t {
				if v := l_key_views[0].col_i32.value(lr) {
					valid = true
					kval = u64(v)
				}
			} else {
				if v := l_key_views[0].col_u64.value(lr) {
					valid = true
					kval = v
				}
			}
			mut match_count := 0
			if valid || null_eq {
				h := if valid { hb.hash_u64(kval) } else { null_hash }
				mut probe_map := true
				if active_bloom {
					probe_map = bf.might_contain(h)
					if bloom_sampled < 2048 {
						bloom_sampled++
						if probe_map {
							bloom_passed++
						}
						if bloom_sampled == 2048 && bloom_passed > 921 {
							active_bloom = false
						}
					}
				}
				if probe_map {
					head := int(buckets[int(h & mask)])
					if head >= 0 {
						mut cur := head
						mut stop_probe := false
						for cur >= 0 && !stop_probe {
							if r_is_null[cur] == !valid && (!valid || r_ik[cur] == kval) {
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
							cur = int(r_next[cur])
						}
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
	} else {
		mut r_key_arena := []u8{}
		mut r_key_offs := []int{len: rrows + 1}
		mut key_buf := []u8{cap: 64}
		defer {
			if r_key_arena.cap > 0 {
				unsafe { r_key_arena.free() }
			}
			unsafe { r_key_offs.free() }
			if key_buf.cap > 0 {
				unsafe { key_buf.free() }
			}
		}

		use_bloom_build := bf.valid
		arena_limit := exec_cfg.memory_budget_bytes - build_mem
		for rr := rrows - 1; rr >= 0; rr-- {
			mut m := false
			encode_join_key_views_into(r_key_views, rr, sem, cfg.null_match, mut key_buf,
				mut &m)!
			if m {
				append_join_key(mut r_key_arena, key_buf, arena_limit)!
			}
			r_key_offs[rr] = r_key_arena.len
			if !m {
				continue
			}
			h := hb.hash_bytes(key_buf)
			if use_bloom_build {
				bf.add(h)
			}
			// Radix scatter consumes the low bits; use disjoint bits within a partition.
			slot := int((h >> 32) & mask)
			r_next[rr] = buckets[slot]
			buckets[slot] = i32(rr)
		}
		// Near the budget ceiling, return spare arena capacity to the pair allowance.
		if u64(r_key_arena.cap) > arena_limit / 2 && r_key_arena.cap > r_key_arena.len {
			mut packed := []u8{len: r_key_arena.len}
			unsafe {
				vmemcpy(packed.data, r_key_arena.data, packed.len)
				r_key_arena.free()
				r_key_arena = packed
			}
		}
		build_mem += u64(r_key_arena.cap)
		mark_join_built(build_ready)

		mut active_bloom := bf.valid
		mut bloom_sampled := 0
		mut bloom_passed := 0
		for lr := 0; lr < lrows; lr++ {
			if lr & 1023 == 0 {
				check_ctx_ready(&ctx)!
			}
			mut m := false
			encode_join_key_views_into(l_key_views, lr, sem, cfg.null_match, mut key_buf,
				mut &m)!
			mut match_count := 0
			if m {
				h := hb.hash_bytes(key_buf)
				mut probe_map := true
				if active_bloom {
					probe_map = bf.might_contain(h)
					if bloom_sampled < 2048 {
						bloom_sampled++
						if probe_map {
							bloom_passed++
						}
						if bloom_sampled == 2048 && bloom_passed > 921 {
							active_bloom = false
						}
					}
				}
				if probe_map {
					head := int(buckets[int((h >> 32) & mask)])
					if head >= 0 {
						mut cur := head
						mut stop_probe := false
						for cur >= 0 && !stop_probe {
							start := r_key_offs[cur + 1]
							if r_key_offs[cur] - start == key_buf.len
								&& unsafe { vmemcmp(&u8(r_key_arena.data) + start, key_buf.data, key_buf.len) == 0 } {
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
							cur = int(r_next[cur])
						}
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
	}

	if track_right {
		if ext_r_matched != unsafe { nil } {
			mut ep := unsafe { ext_r_matched }
			for rr in 0 .. rrows {
				if r_matched[rr] {
					unsafe {
						ep[rr] = true
					}
				}
			}
		} else {
			for rr in 0 .. rrows {
				if !r_matched[rr] {
					append_join_pair_budgeted(mut pairs, JoinPair{
						left_row:  i32(-1)
						right_row: i32(rr)
					}, build_mem, exec_cfg.memory_budget_bytes)!
				}
			}
		}
	}

	semi_or_anti := cfg.kind == .left_semi || cfg.kind == .left_anti
	nan_col := make_col_nan_policy(sem.nan_policy)
	mut l_views := resolve_batch_out_views(left, left_kinds)!
	mut r_views := if !semi_or_anti {
		resolve_batch_out_views(right, right_kinds) or {
			if l_views.cap > 0 {
				unsafe { l_views.free() }
			}
			return err
		}
	} else {
		[]TopNOutColView{}
	}
	defer {
		if l_views.cap > 0 {
			unsafe { l_views.free() }
		}
		if r_views.cap > 0 {
			unsafe { r_views.free() }
		}
	}

	n_out := ceil_div_pos(pairs.len, exec_cfg.batch_size)
	mut out_batches := []columnar.Batch{cap: n_out}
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
	mut offset := 0
	for offset < pairs.len {
		check_ctx_ready(&ctx)!
		rem := pairs.len - offset
		take := if rem < exec_cfg.batch_size { rem } else { exec_cfg.batch_size }
		b := build_join_output_batch_views(l_views, r_views, pairs, offset, take, semi_or_anti,
			out_schema, nan_col)!
		out_batches << b
		offset += take
	}
	ok = true
	pairs_mem := u64(pairs.len) * u64(sizeof(JoinPair))
	return out_batches, build_mem + pairs_mem
}

fn join_single_partition(mut ctx bctx.Context, left &columnar.Batch, right &columnar.Batch, cfg JoinConfig, out_schema &schema.Schema, sem PlanSemantics, exec_cfg ExecConfig, build_ready &bool) !([]columnar.Batch, u64) {
	return join_single_partition_impl(mut ctx, left, right, cfg, out_schema, sem, exec_cfg,
		true, unsafe { &bool(nil) }, build_ready) or {
		// If optional Bloom memory pushed a borderline join over memory_budget_bytes,
		// retry once without Bloom so Bloom never causes a previously valid join to fail or spill.
		if errors.code_of(err) == err_memory_budget_exceeded && right.row_count() >= 64
			&& left.row_count() >= 64 {
			base_build := join_build_base_bytes(right)
			if base_build <= exec_cfg.memory_budget_bytes {
				errors.destroy_error(err)
				return join_single_partition_impl(mut ctx, left, right, cfg, out_schema,
					sem, exec_cfg, false, unsafe { &bool(nil) }, build_ready)
			}
		}
		return err
	}
}

const radix_max_depth = 6
const radix_unmatched_tag = u8(255)

struct RadixPartTask {
	l_spill_id int
	r_spill_id int
	depth      int
}

struct RadixScatterResult {
mut:
	counts    []int
	offsets   []int
	scattered []int
	unmatched []int
}

fn destroy_radix_scatter(mut r RadixScatterResult) {
	if r.counts.cap > 0 {
		unsafe { r.counts.free() }
	}
	if r.offsets.cap > 0 {
		unsafe { r.offsets.free() }
	}
	if r.scattered.cap > 0 {
		unsafe { r.scattered.free() }
	}
	if r.unmatched.cap > 0 {
		unsafe { r.unmatched.free() }
	}
	r = RadixScatterResult{}
}

fn radix_depth_seed(base hash.HashSeed, depth int) hash.HashSeed {
	if depth == 0 {
		return base
	}
	d := u64(depth)
	return hash.HashSeed{
		k0: base.k0 ^ (d * u64(0x9e3779b97f4a7c15))
		k1: base.k1 ^ (d * u64(0xbf58476d1ce4e5b9))
	}
}

fn choose_radix_parts(r_build_mem u64, r_rows int, budget u64) int {
	target := if budget / 2 > 64 { budget / 2 } else { u64(64) }
	mut p := 4
	for p < 64 && u64(p) * target < r_build_mem && p * 2 <= r_rows {
		p <<= 1
	}
	return p
}

fn radix_scatter_side(src &columnar.Batch, key_idx []int, key_kinds []schema.FieldKind, num_parts int, hb hash.HashBuilder, sem PlanSemantics, null_match NullMatchPolicy) !RadixScatterResult {
	rc := src.row_count()
	mut key_views := []AggColView{cap: key_idx.len}
	mut key_buf := []u8{cap: 64}
	mut row_bucket := []u8{len: rc, cap: rc}
	mut counts := []int{len: num_parts, cap: num_parts}
	mut ok := false
	defer {
		if key_views.cap > 0 {
			unsafe { key_views.free() }
		}
		if key_buf.cap > 0 {
			unsafe { key_buf.free() }
		}
		if row_bucket.cap > 0 {
			unsafe { row_bucket.free() }
		}
		if !ok && counts.cap > 0 {
			unsafe { counts.free() }
		}
	}
	for i in 0 .. key_idx.len {
		key_views << resolve_agg_col_view(src, key_idx[i], key_kinds[i])!
	}
	mask := u64(num_parts - 1)
	mut matchable_cnt := 0
	mut unmatched_cnt := 0
	for r := 0; r < rc; r++ {
		mut m := false
		encode_join_key_views_into(key_views, r, sem, null_match, mut key_buf, mut &m)!
		if !m {
			row_bucket[r] = radix_unmatched_tag
			unmatched_cnt++
		} else {
			p := int(hb.hash_bytes(key_buf) & mask)
			row_bucket[r] = u8(p)
			counts[p]++
			matchable_cnt++
		}
	}
	mut offsets := []int{len: num_parts + 1, cap: num_parts + 1}
	mut cursor := []int{len: num_parts, cap: num_parts}
	defer {
		if cursor.cap > 0 {
			unsafe { cursor.free() }
		}
		if !ok && offsets.cap > 0 {
			unsafe { offsets.free() }
		}
	}
	mut run := 0
	for p := 0; p < num_parts; p++ {
		offsets[p] = run
		cursor[p] = run
		run += counts[p]
	}
	offsets[num_parts] = run

	mut scattered := []int{len: matchable_cnt, cap: matchable_cnt}
	mut unmatched := []int{len: unmatched_cnt, cap: unmatched_cnt}
	mut u_pos := 0
	for r := 0; r < rc; r++ {
		b := row_bucket[r]
		if b == radix_unmatched_tag {
			unmatched[u_pos] = r
			u_pos++
		} else {
			bi := int(b)
			scattered[cursor[bi]] = r
			cursor[bi]++
		}
	}
	ok = true
	return RadixScatterResult{
		counts:    counts
		offsets:   offsets
		scattered: scattered
		unmatched: unmatched
	}
}

fn build_partition_batch_views(views []TopNOutColView, rows []int, start int, count int, s &schema.Schema, nan_pol columnar.NaNPolicy) !columnar.Batch {
	mut sum_sbytes := u64(0)
	for ci in 0 .. views.len {
		if views[ci].kind == .string_t {
			for i := 0; i < count; i++ {
				ts, valid := views[ci].col_str.at(rows[start + i])!
				if valid {
					sum_sbytes += u64(ts.len())
				}
			}
		} else if views[ci].kind == .bytes_t {
			for i := 0; i < count; i++ {
				v, valid := views[ci].col_bytes.at(rows[start + i])!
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
	max_r := if count > 0 { count } else { 1 }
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
	for i := 0; i < count; i++ {
		copy_row_views_into_builder(views, rows[start + i], mut bb, 0) or {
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

fn all_matchable_keys_identical(src &columnar.Batch, key_idx []int, key_kinds []schema.FieldKind, sem PlanSemantics, null_match NullMatchPolicy) !int {
	rc := src.row_count()
	mut key_views := []AggColView{cap: key_idx.len}
	mut first_key := []u8{cap: 64}
	mut cur_key := []u8{cap: 64}
	defer {
		if key_views.cap > 0 {
			unsafe { key_views.free() }
		}
		if first_key.cap > 0 {
			unsafe { first_key.free() }
		}
		if cur_key.cap > 0 {
			unsafe { cur_key.free() }
		}
	}
	for i in 0 .. key_idx.len {
		key_views << resolve_agg_col_view(src, key_idx[i], key_kinds[i])!
	}
	mut has_first := false
	for r := 0; r < rc; r++ {
		mut m := false
		encode_join_key_views_into(key_views, r, sem, null_match, mut cur_key, mut &m)!
		if !m {
			continue
		}
		if !has_first {
			ensure_u8_buf_cap(mut first_key, cur_key.len)
			for b in cur_key {
				first_key << b
			}
			has_first = true
		} else if cur_key != first_key {
			return 0
		}
	}
	return 1
}

fn emit_unmatched_side_batches(mut ctx bctx.Context, l_views []TopNOutColView, r_views []TopNOutColView, rows []int, start int, count int, is_left bool, semi_or_anti bool, out_schema &schema.Schema, nan_pol columnar.NaNPolicy, batch_size int, budget_bytes u64, mut peak_mem &u64, mut out_batches []columnar.Batch) ! {
	if count <= 0 {
		return
	}
	pair_sz := u64(sizeof(JoinPair))
	if budget_bytes < pair_sz {
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'unmatched join pairs exceed memory_budget_bytes')
	}
	max_by_budget := budget_bytes / pair_sz
	mut eff_batch := batch_size
	if u64(eff_batch) > max_by_budget {
		eff_batch = int(max_by_budget)
	}
	if eff_batch < 1 {
		eff_batch = 1
	}
	chunk_cap := if count < eff_batch { count } else { eff_batch }
	chunk_mem := u64(chunk_cap) * pair_sz
	if chunk_mem > unsafe { *peak_mem } {
		unsafe {
			*peak_mem = chunk_mem
		}
	}
	mut chunk := []JoinPair{cap: chunk_cap}
	defer {
		if chunk.cap > 0 {
			unsafe { chunk.free() }
		}
	}
	mut off := 0
	for off < count {
		check_ctx_ready(&ctx)!
		rem := count - off
		take := if rem < eff_batch { rem } else { eff_batch }
		chunk.clear()
		for i := 0; i < take; i++ {
			r := rows[start + off + i]
			if is_left {
				chunk << JoinPair{
					left_row:  i32(r)
					right_row: i32(-1)
				}
			} else {
				chunk << JoinPair{
					left_row:  i32(-1)
					right_row: i32(r)
				}
			}
		}
		b := build_join_output_batch_views(l_views, r_views, chunk, 0, take, semi_or_anti,
			out_schema, nan_pol)!
		append_batch_owned(mut out_batches, b)
		off += take
	}
}

fn append_radix_task(mut tasks []RadixPartTask, t RadixPartTask) {
	if tasks.len >= tasks.cap {
		new_cap := if tasks.cap == 0 { 16 } else { tasks.cap * 2 }
		mut next := []RadixPartTask{cap: new_cap}
		for item in tasks {
			next << item
		}
		if tasks.cap > 0 {
			unsafe { tasks.free() }
		}
		unsafe {
			tasks = next
		}
	}
	tasks << t
}

fn radix_partition_and_enqueue(mut ctx bctx.Context, left &columnar.Batch, right &columnar.Batch, ls &schema.Schema, rs &schema.Schema, left_kinds []schema.FieldKind, right_kinds []schema.FieldKind, l_key_idx []int, r_key_idx []int, key_kinds []schema.FieldKind, cfg JoinConfig, out_schema &schema.Schema, sem PlanSemantics, exec_cfg ExecConfig, start_depth int, require_split bool, mut spill SpillStore, mut tasks []RadixPartTask, mut peak_mem &u64, mut out_batches []columnar.Batch) ! {
	r_build_mem := right.size_bytes() + u64(right.row_count()) * 16 + 64
	num_parts := choose_radix_parts(r_build_mem, right.row_count(), exec_cfg.memory_budget_bytes)
	mut eff_depth := start_depth
	mut hb := hash.new_hash_builder(radix_depth_seed(exec_cfg.hash_seed, eff_depth))
	mut r_sc := radix_scatter_side(right, r_key_idx, key_kinds, num_parts, hb, sem, cfg.null_match)!
	defer {
		destroy_radix_scatter(mut r_sc)
	}
	if require_split {
		for {
			mut non_empty_r := 0
			for p := 0; p < num_parts; p++ {
				if r_sc.counts[p] > 0 {
					non_empty_r++
				}
			}
			if r_sc.unmatched.len > 0 {
				non_empty_r++
			}
			if non_empty_r >= 2 {
				break
			}
			// Distinguish true identical heavy-hitter keys from an incidental hash collision:
			// identical keys cannot be split by any salt; distinct colliding keys retry with the next salt up to radix_max_depth.
			ident := all_matchable_keys_identical(right, r_key_idx, key_kinds, sem, cfg.null_match)!
			if ident != 0 || eff_depth >= radix_max_depth {
				return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'heavy-hitter join partition cannot be split further within memory budget')
			}
			eff_depth++
			hb = hash.new_hash_builder(radix_depth_seed(exec_cfg.hash_seed, eff_depth))
			destroy_radix_scatter(mut r_sc)
			r_sc = radix_scatter_side(right, r_key_idx, key_kinds, num_parts, hb, sem,
				cfg.null_match)!
		}
	}
	mut l_sc := radix_scatter_side(left, l_key_idx, key_kinds, num_parts, hb, sem, cfg.null_match)!
	defer {
		destroy_radix_scatter(mut l_sc)
	}

	semi_or_anti := cfg.kind == .left_semi || cfg.kind == .left_anti
	emit_unmatched_left := cfg.kind in [.left_outer, .full_outer, .left_anti]
	emit_unmatched_right := cfg.kind in [.right_outer, .full_outer]
	nan_col := make_col_nan_policy(sem.nan_policy)

	mut l_views := resolve_batch_out_views(left, left_kinds)!
	mut r_views := resolve_batch_out_views(right, right_kinds) or {
		if l_views.cap > 0 {
			unsafe { l_views.free() }
		}
		return err
	}
	defer {
		if l_views.cap > 0 {
			unsafe { l_views.free() }
		}
		if r_views.cap > 0 {
			unsafe { r_views.free() }
		}
	}

	if emit_unmatched_left && l_sc.unmatched.len > 0 {
		emit_unmatched_side_batches(mut ctx, l_views, r_views, l_sc.unmatched, 0, l_sc.unmatched.len,
			true, semi_or_anti, out_schema, nan_col, exec_cfg.batch_size, exec_cfg.memory_budget_bytes,
			mut peak_mem, mut out_batches)!
	}
	if emit_unmatched_right && r_sc.unmatched.len > 0 {
		emit_unmatched_side_batches(mut ctx, l_views, r_views, r_sc.unmatched, 0, r_sc.unmatched.len,
			false, semi_or_anti, out_schema, nan_col, exec_cfg.batch_size, exec_cfg.memory_budget_bytes,
			mut peak_mem, mut out_batches)!
	}

	for p := 0; p < num_parts; p++ {
		lc := l_sc.counts[p]
		rc := r_sc.counts[p]
		if lc == 0 && rc == 0 {
			continue
		}
		if rc == 0 {
			if emit_unmatched_left {
				emit_unmatched_side_batches(mut ctx, l_views, r_views, l_sc.scattered,
					l_sc.offsets[p], lc, true, semi_or_anti, out_schema, nan_col, exec_cfg.batch_size,
					exec_cfg.memory_budget_bytes, mut peak_mem, mut out_batches)!
			}
			continue
		}
		if lc == 0 {
			if emit_unmatched_right {
				emit_unmatched_side_batches(mut ctx, l_views, r_views, r_sc.scattered,
					r_sc.offsets[p], rc, false, semi_or_anti, out_schema, nan_col, exec_cfg.batch_size,
					exec_cfg.memory_budget_bytes, mut peak_mem, mut out_batches)!
			}
			continue
		}
		// Use .allow_nan for internal spill partition transport so non-key payload columns
		// unused by .left_semi/.left_anti preserve exact parity with the in-memory path;
		// key encoding and output materialization still enforce sem.nan_policy strictly.
		mut lb := alloc_slot[columnar.Batch]()!
		unsafe {
			*lb = build_partition_batch_views(l_views, l_sc.scattered, l_sc.offsets[p],
				lc, ls, .allow_nan) or {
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

		mut rb := alloc_slot[columnar.Batch]()!
		unsafe {
			*rb = build_partition_batch_views(r_views, r_sc.scattered, r_sc.offsets[p],
				rc, rs, .allow_nan) or {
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
		append_radix_task(mut tasks, RadixPartTask{
			l_spill_id: lid
			r_spill_id: rid
			depth:      eff_depth
		})
	}
}

fn probe_chunked_left_against_right(mut ctx bctx.Context, left &columnar.Batch, right &columnar.Batch, left_kinds []schema.FieldKind, right_kinds []schema.FieldKind, cfg JoinConfig, out_schema &schema.Schema, sem PlanSemantics, exec_cfg ExecConfig, mut out_batches []columnar.Batch) !u64 {
	lrows := left.row_count()
	rrows := right.row_count()
	track_right := cfg.kind in [.right_outer, .full_outer]
	mut r_matched_all := if track_right { []bool{len: rrows, cap: rrows} } else { []bool{} }
	defer {
		if r_matched_all.cap > 0 {
			unsafe { r_matched_all.free() }
		}
	}
	ext_ptr := if track_right && rrows > 0 {
		unsafe { &r_matched_all[0] }
	} else {
		unsafe { &bool(nil) }
	}
	mut chunk_len := if lrows / 2 > 0 { lrows / 2 } else { 1 }
	mut off := 0
	mut peak := u64(0)
	for off < lrows {
		check_ctx_ready(&ctx)!
		rem := lrows - off
		take := if rem < chunk_len { rem } else { chunk_len }
		mut l_slice := alloc_slot[columnar.Batch]()!
		unsafe {
			*l_slice = left.slice(off, take) or {
				free_slot(l_slice)
				return err
			}
		}
		part_batches, pmem := join_single_partition_impl(mut ctx, l_slice, right, cfg,
			out_schema, sem, exec_cfg, false, ext_ptr, unsafe { &bool(nil) }) or {
			l_slice.destroy()
			free_slot(l_slice)
			if errors.code_of(err) == err_memory_budget_exceeded && take > 1 {
				errors.destroy_error(err)
				chunk_len = take / 2
				continue
			}
			return err
		}
		l_slice.destroy()
		free_slot(l_slice)
		if pmem > peak {
			peak = pmem
		}
		for pb in part_batches {
			append_batch_owned(mut out_batches, pb)
		}
		if part_batches.cap > 0 {
			unsafe { (&array(&part_batches)).free() }
		}
		off += take
	}
	if track_right {
		mut unmatched_r := []int{cap: rrows}
		defer {
			if unmatched_r.cap > 0 {
				unsafe { unmatched_r.free() }
			}
		}
		for rr := 0; rr < rrows; rr++ {
			if !r_matched_all[rr] {
				unmatched_r << rr
			}
		}
		if unmatched_r.len > 0 {
			nan_col := make_col_nan_policy(sem.nan_policy)
			mut l_views := resolve_batch_out_views(left, left_kinds)!
			mut r_views := resolve_batch_out_views(right, right_kinds) or {
				if l_views.cap > 0 {
					unsafe { l_views.free() }
				}
				return err
			}
			defer {
				if l_views.cap > 0 {
					unsafe { l_views.free() }
				}
				if r_views.cap > 0 {
					unsafe { r_views.free() }
				}
			}
			emit_unmatched_side_batches(mut ctx, l_views, r_views, unmatched_r, 0, unmatched_r.len,
				false, false, out_schema, nan_col, exec_cfg.batch_size, exec_cfg.memory_budget_bytes,
				mut &peak, mut out_batches)!
		}
	}
	return peak
}

fn join_radix_spilled(mut ctx bctx.Context, left &columnar.Batch, right &columnar.Batch, cfg JoinConfig, out_schema &schema.Schema, sem PlanSemantics, exec_cfg ExecConfig) !([]columnar.Batch, u64, u64, u64) {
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
	defer {
		ls.destroy()
		free_slot(ls)
	}
	mut rs := alloc_slot[schema.Schema]()!
	unsafe {
		*rs = right.clone_schema() or {
			free_slot(rs)
			return err
		}
	}
	defer {
		rs.destroy()
		free_slot(rs)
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

	mut out_batches := []columnar.Batch{cap: 8}
	mut tasks := []RadixPartTask{cap: 32}
	mut ok := false
	defer {
		if tasks.cap > 0 {
			unsafe { tasks.free() }
		}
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
	radix_partition_and_enqueue(mut ctx, left, right, ls, rs, left_kinds, right_kinds,
		l_key_idx, r_key_idx, key_kinds, cfg, out_schema, sem, exec_cfg, 0, false, mut spill,
		mut tasks, mut &peak_mem, mut out_batches)!

	for tasks.len > 0 {
		check_ctx_ready(&ctx)!
		task := tasks[tasks.len - 1]
		tasks.trim(tasks.len - 1)
		mut lb := alloc_slot[columnar.Batch]()!
		unsafe {
			*lb = spill.read_batch(task.l_spill_id, .allow_nan) or {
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
			*rb = spill.read_batch(task.r_spill_id, .allow_nan) or {
				lb.destroy()
				free_slot(lb)
				free_slot(rb)
				return err
			}
		}
		mut handled := false
		mut build_ready := false
		if part_batches, pmem := join_single_partition(mut ctx, lb, rb, cfg, out_schema,
			sem, exec_cfg, &build_ready)
		{
			if pmem > peak_mem {
				peak_mem = pmem
			}
			for pb in part_batches {
				append_batch_owned(mut out_batches, pb)
			}
			if part_batches.cap > 0 {
				unsafe { (&array(&part_batches)).free() }
			}
			handled = true
		} else {
			if errors.code_of(err) != err_memory_budget_exceeded {
				lb.destroy()
				rb.destroy()
				free_slot(lb)
				free_slot(rb)
				return err
			}
			errors.destroy_error(err)
		}
		if !handled {
			// Probe chunking reduces pair storage, not the build-side table or arena.
			if build_ready && lb.row_count() > 1 {
				pmem := probe_chunked_left_against_right(mut ctx, lb, rb, left_kinds,
					right_kinds, cfg, out_schema, sem, exec_cfg, mut out_batches) or {
					lb.destroy()
					rb.destroy()
					free_slot(lb)
					free_slot(rb)
					return err
				}
				if pmem > peak_mem {
					peak_mem = pmem
				}
			} else {
				if task.depth >= radix_max_depth || rb.row_count() <= 1 {
					lb.destroy()
					rb.destroy()
					free_slot(lb)
					free_slot(rb)
					return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'radix join partition exceeded depth or memory budget')
				}
				radix_partition_and_enqueue(mut ctx, lb, rb, ls, rs, left_kinds, right_kinds,
					l_key_idx, r_key_idx, key_kinds, cfg, out_schema, sem, exec_cfg, task.depth + 1,
					true, mut spill, mut tasks, mut &peak_mem, mut out_batches) or {
					lb.destroy()
					rb.destroy()
					free_slot(lb)
					free_slot(rb)
					return err
				}
			}
		}
		lb.destroy()
		rb.destroy()
		free_slot(lb)
		free_slot(rb)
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

	build_mem := join_build_base_bytes(right)
	if build_mem > exec_cfg.memory_budget_bytes {
		if exec_cfg.spill_policy == .forbid_spill {
			return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'join build side exceeds memory budget')
		}
		out_batches, pmem, sb, sbytes := join_radix_spilled(mut ctx, left, right, cfg,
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
		sem, exec_cfg, unsafe { &bool(nil) }) or {
		if exec_cfg.spill_policy != .forbid_spill
			&& errors.code_of(err) == err_memory_budget_exceeded {
			errors.destroy_error(err)
			spilled_batches, spmem, sb, sbytes := join_radix_spilled(mut ctx, left, right,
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
	build_mem := join_build_base_bytes(right)
	if build_mem > exec_cfg.memory_budget_bytes {
		if exec_cfg.spill_policy == .forbid_spill {
			return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'join build side exceeds memory budget')
		}
		mut sp_batches, _, _, _ := join_radix_spilled(mut ctx, left, right, cfg, out_schema,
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
		semantics, exec_cfg, unsafe { &bool(nil) }) or {
		if exec_cfg.spill_policy != .forbid_spill
			&& errors.code_of(err) == err_memory_budget_exceeded {
			errors.destroy_error(err)
			mut sp_batches, _, _, _ := join_radix_spilled(mut ctx, left, right, cfg, out_schema,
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
