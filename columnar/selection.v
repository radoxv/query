module columnar

import base.errors
import collections.bitset
import memory

// Selection is a validated row-index vector supporting collections.bitset
// interop and order-preserving Batch compaction.
// Single owner; call destroy() idempotently under -gc none.
pub struct Selection {
mut:
	indices     memory.Buffer[i32]
	count       int
	source_rows int
	ordered     bool
	initialized bool
}

// new_selection validates indices in [0, source_rows) obeying OrderPolicy.
pub fn new_selection(indices []int, source_rows int, policy OrderPolicy) !Selection {
	if policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'order policy must not be unset')
	}
	if source_rows < 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'source_rows must be non-negative')
	}
	if indices.len == 0 {
		return Selection{
			indices:     memory.Buffer[i32]{}
			count:       0
			source_rows: source_rows
			ordered:     true
			initialized: true
		}
	}
	mut ordered := true
	mut prev := -1
	for i := 0; i < indices.len; i++ {
		idx := indices[i]
		if idx < 0 || idx >= source_rows {
			return errors.new_literal(err_out_of_bounds, .invalid_input, 'selection index out of bounds')
		}
		if i > 0 && idx <= prev {
			ordered = false
			if policy == .preserve_order {
				return errors.new_literal(err_invalid_selection, .invalid_input, 'selection indices must be strictly ascending under preserve_order')
			}
		}
		prev = idx
	}
	mut buf := memory.buffer[i32](indices.len) or { return map_mem_err(err) }
	for i := 0; i < indices.len; i++ {
		buf.set(i, i32(indices[i])) or {
			buf.destroy()
			return map_mem_err(err)
		}
	}
	return Selection{
		indices:     buf
		count:       indices.len
		source_rows: source_rows
		ordered:     ordered
		initialized: true
	}
}

// selection_from_bitset constructs a strictly ascending Selection from set bits of bs.
pub fn selection_from_bitset(bs &bitset.BitSet) !Selection {
	if bs == unsafe { nil } || !bs.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bitset')
	}
	cnt := bs.count()
	univ := bs.universe()
	if cnt == 0 {
		return Selection{
			indices:     memory.Buffer[i32]{}
			count:       0
			source_rows: univ
			ordered:     true
			initialized: true
		}
	}
	mut buf := memory.buffer[i32](cnt) or { return map_mem_err(err) }
	mut it := bs.iter()
	mut pos := 0
	for {
		val := it.next() or { break }
		buf.set(pos, i32(val)) or {
			buf.destroy()
			return map_mem_err(err)
		}
		pos++
	}
	return Selection{
		indices:     buf
		count:       pos
		source_rows: univ
		ordered:     true
		initialized: true
	}
}

// len returns the number of selected rows (0 if uninitialized).
pub fn (s &Selection) len() int {
	return if s.initialized { s.count } else { 0 }
}

// source_row_count returns the source batch row count that s was validated against.
pub fn (s &Selection) source_row_count() int {
	return if s.initialized { s.source_rows } else { 0 }
}

// is_ordered reports whether s's indices are strictly ascending.
pub fn (s &Selection) is_ordered() bool {
	return s.initialized && s.ordered
}

// is_valid reports whether s is initialized and not destroyed.
pub fn (s &Selection) is_valid() bool {
	return s.initialized
}

// at returns the source row index at position pos.
pub fn (s &Selection) at(pos int) !int {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized selection')
	}
	if pos < 0 || pos >= s.count {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'selection position out of bounds')
	}
	v := s.indices.at(pos) or { return map_mem_err(err) }
	return int(v)
}

// to_bitset converts s into an owned collections.bitset.BitSet of universe source_row_count().
pub fn (s &Selection) to_bitset() !bitset.BitSet {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized selection')
	}
	if s.source_rows <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'cannot build bitset for 0 source rows')
	}
	mut bs_ptr := unsafe { &bitset.BitSet(vcalloc(int(sizeof(bitset.BitSet)))) }
	if bs_ptr == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'bitset wrapper allocation failed')
	}
	bs_val := bitset.new_bit_set(s.source_rows) or {
		unsafe { free(bs_ptr) }
		errors.destroy_error(err)
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'bitset allocation failed')
	}
	unsafe {
		*bs_ptr = bs_val
	}
	for i := 0; i < s.count; i++ {
		idx := s.indices.at(i) or {
			bs_ptr.destroy()
			unsafe { free(bs_ptr) }
			return map_mem_err(err)
		}
		bs_ptr.set(int(idx)) or {
			errors.destroy_error(err)
			bs_ptr.destroy()
			unsafe { free(bs_ptr) }
			return errors.new_literal(err_out_of_bounds, .invalid_input, 'bitset index out of bounds')
		}
	}
	res := *bs_ptr
	unsafe { free(bs_ptr) }
	return res
}

// intersect returns a new Selection containing indices present in both s and other.
pub fn (s &Selection) intersect(other &Selection) !Selection {
	if !s.initialized || other == unsafe { nil } || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized selection')
	}
	if s.source_rows != other.source_rows {
		return errors.new_literal(err_length_mismatch, .invalid_input, 'selection source_row_count mismatch')
	}
	if s.count == 0 || other.count == 0 {
		return Selection{
			indices:     memory.Buffer[i32]{}
			count:       0
			source_rows: s.source_rows
			ordered:     true
			initialized: true
		}
	}
	if s.ordered && other.ordered {
		max_cap := if s.count < other.count { s.count } else { other.count }
		mut tmp := []int{cap: max_cap}
		defer {
			unsafe { tmp.free() }
		}
		mut i := 0
		mut j := 0
		for i < s.count && j < other.count {
			a := s.indices.at(i) or { return map_mem_err(err) }
			b := other.indices.at(j) or { return map_mem_err(err) }
			if a == b {
				tmp << int(a)
				i++
				j++
			} else if a < b {
				i++
			} else {
				j++
			}
		}
		return new_selection(tmp, s.source_rows, .preserve_order)
	}
	mut other_bs := other.to_bitset()!
	mut tmp := []int{cap: s.count}
	for i := 0; i < s.count; i++ {
		idx := int(s.indices.at(i) or {
			unsafe { tmp.free() }
			other_bs.destroy()
			return map_mem_err(err)
		})
		has := other_bs.test(idx) or {
			errors.destroy_error(err)
			false
		}
		if has {
			tmp << idx
		}
	}
	other_bs.destroy()
	policy := if s.ordered { OrderPolicy.preserve_order } else { OrderPolicy.allow_reorder }
	res := new_selection(tmp, s.source_rows, policy) or {
		unsafe { tmp.free() }
		return err
	}
	unsafe { tmp.free() }
	return res
}

// compact materializes a new independent Batch containing selected rows.
// Under .preserve_order, requires s.is_ordered() and preserves relative order.
pub fn (s &Selection) compact(batch &Batch, policy OrderPolicy) !Batch {
	if policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'order policy must not be unset')
	}
	if !s.initialized || batch == unsafe { nil } || !batch.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized selection or batch')
	}
	if s.source_rows != batch.row_count() {
		return errors.new_literal(err_length_mismatch, .invalid_input, 'selection source_row_count does not match batch row_count')
	}
	if policy == .preserve_order && !s.ordered {
		return errors.new_literal(err_invalid_selection, .invalid_input, 'selection must be ordered under OrderPolicy.preserve_order')
	}

	mut sch_copy := clone_schema_internal(&batch.sch)!
	mut ok := false
	defer {
		if !ok {
			sch_copy.destroy()
		}
	}
	n := batch.cols.len
	mut new_cols := []&ColBlock{len: n, cap: n, init: unsafe { nil }}
	defer {
		if !ok {
			for i := 0; i < n; i++ {
				if new_cols[i] != unsafe { nil } {
					release_col_block(new_cols[i])
				}
			}
			unsafe { new_cols.free() }
		}
	}
	alloc_rows := if s.count > 0 { s.count } else { 1 }
	mut total_bytes := u64(0)

	for c := 0; c < n; c++ {
		src_blk := batch.cols[c]
		src_off := src_blk.base_bit_offset + batch.row_offset
		mut max_str_bytes := 1
		if (src_blk.kind == .string_t || src_blk.kind == .bytes_t) && s.count > 0 {
			mut sum_bytes := u64(0)
			for k := 0; k < s.count; k++ {
				r := int(s.indices.at(k) or { return map_mem_err(err) })
				if bitmap_is_valid(src_blk.valid_ptr, src_off + r) {
					start := unsafe { src_blk.offsets_ptr[src_off + r] }
					end := unsafe { src_blk.offsets_ptr[src_off + r + 1] }
					sum_bytes += u64(end - start)
				}
			}
			if sum_bytes > u64(max_i32) {
				return errors.new_literal(err_overflow, .invalid_input, 'compacted string/bytes size overflow')
			}
			if sum_bytes > 0 {
				max_str_bytes = int(sum_bytes)
			}
		}

		mut dst_blk := alloc_native_col_block_unbudgeted(src_blk.kind, alloc_rows, max_str_bytes)!
		new_cols[c] = dst_blk

		if s.count > 0 {
			for k := 0; k < s.count; k++ {
				r := int(s.indices.at(k) or { return map_mem_err(err) })
				s_idx := src_off + r
				if !bitmap_is_valid(src_blk.valid_ptr, s_idx) {
					bitmap_clear_valid(dst_blk.valid_ptr, k)
					dst_blk.nulls_total++
					if dst_blk.kind == .string_t || dst_blk.kind == .bytes_t {
						unsafe {
							dst_blk.offsets_ptr[k + 1] = i32(dst_blk.data_len)
						}
					} else if dst_blk.kind == .bool_t {
						bitmap_clear_valid(unsafe { &u8(dst_blk.data_ptr) }, k)
					}
					continue
				}
				bitmap_set_valid(dst_blk.valid_ptr, k)
				if dst_blk.kind == .bool_t {
					if bitmap_is_valid(unsafe { &u8(src_blk.data_ptr) }, s_idx) {
						bitmap_set_valid(unsafe { &u8(dst_blk.data_ptr) }, k)
					} else {
						bitmap_clear_valid(unsafe { &u8(dst_blk.data_ptr) }, k)
					}
				} else if dst_blk.kind == .string_t || dst_blk.kind == .bytes_t {
					start := unsafe { src_blk.offsets_ptr[s_idx] }
					end := unsafe { src_blk.offsets_ptr[s_idx + 1] }
					slen := int(end - start)
					if slen > 0 {
						unsafe {
							vmemcpy(voidptr(u64(dst_blk.data_ptr) + u64(dst_blk.data_len)),
								voidptr(u64(src_blk.data_ptr) + u64(start)), slen)
						}
					}
					dst_blk.data_len += slen
					unsafe {
						dst_blk.offsets_ptr[k + 1] = i32(dst_blk.data_len)
					}
				} else {
					es := dst_blk.elem_size
					unsafe {
						vmemcpy(voidptr(u64(dst_blk.data_ptr) + u64(k * es)),
							voidptr(u64(src_blk.data_ptr) + u64(s_idx * es)), es)
					}
				}
			}
		}
		dst_blk.total_rows = s.count
		dst_blk.logical_bytes = compute_block_logical_bytes(dst_blk, s.count)
		total_bytes += dst_blk.logical_bytes
	}
	ok = true
	return Batch{
		sch:         sch_copy
		cols:        new_cols
		row_offset:  0
		rows:        s.count
		bytes_total: total_bytes
		initialized: true
	}
}

// destroy releases Selection backing memory idempotently under -gc none.
pub fn (mut s Selection) destroy() {
	s.indices.destroy()
	s.count = 0
	s.source_rows = 0
	s.ordered = false
	s.initialized = false
}
