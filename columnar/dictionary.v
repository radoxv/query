module columnar

import base.errors
import collections.bitset
import collections.hash
import memory

// StringDictionary stores dictionary-encoded UTF-8 strings with explicit validity bitmap
// and guaranteed code bounds 0 <= code < dict_len() for every valid row.
// Single owner; call destroy() idempotently under -gc none.
pub struct StringDictionary {
mut:
	dict        StringColumn
	codes       memory.AlignedBuffer[i32]
	validity    memory.AlignedBuffer[u8]
	len_val     int
	nulls       int
	initialized bool
}

// IntDictionary stores dictionary-encoded i64 values with explicit validity bitmap
// and guaranteed code bounds 0 <= code < dict_len() for every valid row.
// Single owner; call destroy() idempotently under -gc none.
pub struct IntDictionary {
mut:
	dict        Column[i64]
	codes       memory.AlignedBuffer[i32]
	validity    memory.AlignedBuffer[u8]
	len_val     int
	nulls       int
	initialized bool
}

fn next_pow2_at_least(n int) int {
	mut p := 8
	for p < n && p < (1 << 29) {
		p <<= 1
	}
	return p
}

fn (mut c StringColumn) append_raw_trusted_utf8(ptr &u8, byte_len int) ! {
	if c.len_val >= c.cap_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'string dictionary entry capacity exceeded')
	}
	if byte_len > c.data_cap - c.data_len {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'string dictionary byte capacity exceeded')
	}
	if byte_len > 0 {
		daddr := c.data.address() or { return map_mem_err(err) }
		unsafe {
			vmemcpy(voidptr(daddr + u64(c.data_len)), ptr, byte_len)
		}
	}
	new_end := c.data_len + byte_len
	c.offsets.set(c.len_val + 1, i32(new_end)) or { return map_mem_err(err) }
	vaddr := c.validity.address() or { return map_mem_err(err) }
	bitmap_set_valid(unsafe { &u8(voidptr(vaddr)) }, c.len_val)
	c.data_len = new_end
	c.len_val++
}

fn encode_string_loop(col StringColumnView, cfg DictConfig, mut dict StringColumn, mut codes memory.AlignedBuffer[i32], mut validity memory.AlignedBuffer[u8], mut buckets memory.Buffer[i32]) !(int, int) {
	n := col.len()
	cap_pow2 := buckets.len()
	buckets.fill(-1) or { return map_mem_err(err) }

	hb := hash.new_hash_builder(cfg.seed)
	vaddr := validity.address() or { return map_mem_err(err) }
	vptr := unsafe { &u8(voidptr(vaddr)) }
	mask := u64(cap_pow2 - 1)
	mut nulls := 0

	for r := 0; r < n; r++ {
		ts, valid_row := col.at(r)!
		if !valid_row {
			bitmap_clear_valid(vptr, r)
			nulls++
			continue
		}
		h := if ts.byte_len > 0 {
			view := unsafe { ts.ptr.vbytes(ts.byte_len) }
			hb.hash_bytes(view)
		} else {
			hb.hash_u64(0)
		}
		mut slot := int(h & mask)
		mut code := i32(-1)
		for _ in 0 .. cap_pow2 {
			cand := buckets.at(slot) or { return map_mem_err(err) }
			if cand < 0 {
				dict.append_raw_trusted_utf8(ts.ptr, ts.byte_len)!
				code = i32(dict.len() - 1)
				buckets.set(slot, code) or { return map_mem_err(err) }
				break
			}
			existing, _ := dict.at(int(cand))!
			if existing.equals(ts) {
				code = cand
				break
			}
			slot = int(u64(slot + 1) & mask)
		}
		if code < 0 {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'dictionary hash table full')
		}
		codes.set(r, code) or { return map_mem_err(err) }
		bitmap_set_valid(vptr, r)
	}
	return n, nulls
}

// encode_string_column dictionary-encodes col using cfg.seed (SipHash-2-4).
pub fn encode_string_column(col StringColumnView, cfg DictConfig) !StringDictionary {
	cfg.validate_string_dict()!
	if !col.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string column view')
	}
	n := col.len()
	if n > cfg.max_rows {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'row count exceeds DictConfig.max_rows')
	}

	mut dict := new_string_column(ColumnConfig{
		max_rows:       cfg.max_entries
		max_data_bytes: cfg.max_dict_bytes
		nan_policy:     .allow_nan
		nullable:       false
	})!

	code_cap := if n > 0 { n } else { 1 }
	mut codes := memory.aligned[i32](code_cap, arrow_alignment) or {
		dict.destroy()
		return map_mem_err(err)
	}
	vbytes := bitmap_byte_len(n)
	mut validity := memory.aligned[u8](vbytes, arrow_alignment) or {
		codes.destroy()
		dict.destroy()
		return map_mem_err(err)
	}
	cap_pow2 := next_pow2_at_least(cfg.max_entries * 2)
	mut buckets := memory.buffer[i32](cap_pow2) or {
		validity.destroy()
		codes.destroy()
		dict.destroy()
		return map_mem_err(err)
	}

	row_cnt, nulls := encode_string_loop(col, cfg, mut dict, mut codes, mut validity, mut buckets) or {
		buckets.destroy()
		validity.destroy()
		codes.destroy()
		dict.destroy()
		return err
	}
	buckets.destroy()

	return StringDictionary{
		dict:        dict
		codes:       codes
		validity:    validity
		len_val:     row_cnt
		nulls:       nulls
		initialized: true
	}
}

fn fill_string_dict_parts(codes []i32, dict_len int, valid_mask &bitset.BitSet, mut code_buf memory.AlignedBuffer[i32], mut validity memory.AlignedBuffer[u8]) !int {
	n := codes.len
	vaddr := validity.address() or { return map_mem_err(err) }
	vptr := unsafe { &u8(voidptr(vaddr)) }
	mut nulls := 0
	for r := 0; r < n; r++ {
		mut is_val := true
		if valid_mask != unsafe { nil } {
			is_val = valid_mask.test(r) or {
				errors.destroy_error(err)
				return errors.new_literal(err_out_of_bounds, .invalid_input, 'validity bitset index out of bounds')
			}
		}
		if !is_val {
			bitmap_clear_valid(vptr, r)
			nulls++
			continue
		}
		c := codes[r]
		if c < 0 || int(c) >= dict_len {
			return errors.new_literal(err_invalid_dictionary, .invalid_input, 'dictionary code out of bounds')
		}
		code_buf.set(r, c) or { return map_mem_err(err) }
		bitmap_set_valid(vptr, r)
	}
	return nulls
}

// string_dict_from_parts validates UTF-8 and 0 <= code < dict_values.len for every valid row.
pub fn string_dict_from_parts(dict_values []string, codes []i32, valid_mask &bitset.BitSet, cfg DictConfig) !StringDictionary {
	cfg.validate_string_dict()!
	if dict_values.len <= 0 {
		return errors.new_literal(err_invalid_dictionary, .invalid_input, 'dictionary values must be non-empty')
	}
	if dict_values.len > cfg.max_entries {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'dictionary entries exceed max_entries')
	}
	if codes.len > cfg.max_rows {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'codes length exceeds max_rows')
	}
	if valid_mask != unsafe { nil } {
		if !valid_mask.is_valid() {
			return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized validity bitset')
		}
		if valid_mask.universe() != codes.len {
			return errors.new_literal(err_length_mismatch, .invalid_input, 'validity bitset universe does not match codes length')
		}
	}

	mut dict := new_string_column(ColumnConfig{
		max_rows:       dict_values.len
		max_data_bytes: cfg.max_dict_bytes
		nan_policy:     .allow_nan
		nullable:       false
	})!
	for v in dict_values {
		dict.append(v) or {
			dict.destroy()
			return err
		}
	}

	n := codes.len
	code_cap := if n > 0 { n } else { 1 }
	mut code_buf := memory.aligned[i32](code_cap, arrow_alignment) or {
		dict.destroy()
		return map_mem_err(err)
	}
	vbytes := bitmap_byte_len(n)
	mut validity := memory.aligned[u8](vbytes, arrow_alignment) or {
		code_buf.destroy()
		dict.destroy()
		return map_mem_err(err)
	}

	nulls := fill_string_dict_parts(codes, dict_values.len, valid_mask, mut code_buf, mut validity) or {
		validity.destroy()
		code_buf.destroy()
		dict.destroy()
		return err
	}

	return StringDictionary{
		dict:        dict
		codes:       code_buf
		validity:    validity
		len_val:     n
		nulls:       nulls
		initialized: true
	}
}

// decode expands d back into an independent owned StringColumn.
pub fn (d &StringDictionary) decode() !StringColumn {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string dictionary')
	}
	mut sum_bytes := u64(0)
	vaddr := d.validity.address() or { return map_mem_err(err) }
	vptr := unsafe { &u8(voidptr(vaddr)) }
	for r := 0; r < d.len_val; r++ {
		if bitmap_is_valid(vptr, r) {
			code := d.codes.at(r) or { return map_mem_err(err) }
			ts, _ := d.dict.at(int(code))!
			sum_bytes += u64(ts.byte_len)
		}
	}
	if sum_bytes > u64(max_i32) {
		return errors.new_literal(err_overflow, .invalid_input, 'decoded string column exceeds max_i32 bytes')
	}
	max_rows := if d.len_val > 0 { d.len_val } else { 1 }
	data_cap := if sum_bytes > 0 { int(sum_bytes) } else { 1 }
	mut col := unsafe { &StringColumn(vcalloc(int(sizeof(StringColumn)))) }
	if col == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'string column allocation failed')
	}
	col_val := new_string_column(ColumnConfig{
		max_rows:       max_rows
		max_data_bytes: u64(data_cap)
		nan_policy:     .allow_nan
		nullable:       true
	}) or {
		unsafe { free(col) }
		return err
	}
	unsafe {
		*col = col_val
	}
	for r := 0; r < d.len_val; r++ {
		if !bitmap_is_valid(vptr, r) {
			col.append_null() or {
				col.destroy()
				unsafe { free(col) }
				return err
			}
		} else {
			code := d.codes.at(r) or {
				col.destroy()
				unsafe { free(col) }
				return map_mem_err(err)
			}
			ts, _ := d.dict.at(int(code)) or {
				col.destroy()
				unsafe { free(col) }
				return err
			}
			col.append_raw_trusted_utf8(ts.ptr, ts.byte_len) or {
				col.destroy()
				unsafe { free(col) }
				return err
			}
		}
	}
	res := *col
	unsafe { free(col) }
	return res
}

// len returns the logical row count of d.
pub fn (d &StringDictionary) len() int {
	return if d.initialized { d.len_val } else { 0 }
}

// dict_len returns the number of unique dictionary entries in d.
pub fn (d &StringDictionary) dict_len() int {
	return if d.initialized { d.dict.len() } else { 0 }
}

// null_count returns the number of NULL rows in d.
pub fn (d &StringDictionary) null_count() int {
	return if d.initialized { d.nulls } else { 0 }
}

// is_valid reports whether d is initialized and not destroyed.
pub fn (d &StringDictionary) is_valid() bool {
	return d.initialized
}

// code_at returns (code, true) for a valid row or (0, false) for NULL.
pub fn (d &StringDictionary) code_at(row int) !(i32, bool) {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string dictionary')
	}
	if row < 0 || row >= d.len_val {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'dictionary row out of bounds')
	}
	vaddr := d.validity.address() or { return map_mem_err(err) }
	if !bitmap_is_valid(unsafe { &u8(voidptr(vaddr)) }, row) {
		return i32(0), false
	}
	code := d.codes.at(row) or { return map_mem_err(err) }
	return code, true
}

// dict_value returns a read-only TextSlice for dictionary entry code.
pub fn (d &StringDictionary) dict_value(code i32) !TextSlice {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string dictionary')
	}
	if code < 0 || int(code) >= d.dict.len() {
		return errors.new_literal(err_invalid_dictionary, .invalid_input, 'dictionary code out of bounds')
	}
	ts, _ := d.dict.at(int(code))!
	return ts
}

// value_at returns a read-only TextSlice and valid flag for row.
pub fn (d &StringDictionary) value_at(row int) !(TextSlice, bool) {
	code, valid_row := d.code_at(row)!
	if !valid_row {
		return TextSlice{}, false
	}
	ts := d.dict_value(code)!
	return ts, true
}

// destroy releases all owned buffers idempotently under -gc none.
pub fn (mut d StringDictionary) destroy() {
	d.dict.destroy()
	d.codes.destroy()
	d.validity.destroy()
	d.len_val = 0
	d.nulls = 0
	d.initialized = false
}

fn encode_i64_loop(col ColumnView[i64], cfg DictConfig, mut dict Column[i64], mut codes memory.AlignedBuffer[i32], mut validity memory.AlignedBuffer[u8], mut buckets memory.Buffer[i32]) !(int, int) {
	n := col.len()
	cap_pow2 := buckets.len()
	buckets.fill(-1) or { return map_mem_err(err) }

	hb := hash.new_hash_builder(cfg.seed)
	vaddr := validity.address() or { return map_mem_err(err) }
	vptr := unsafe { &u8(voidptr(vaddr)) }
	mask := u64(cap_pow2 - 1)
	mut nulls := 0

	for r := 0; r < n; r++ {
		val, valid_row := col.at(r)!
		if !valid_row {
			bitmap_clear_valid(vptr, r)
			nulls++
			continue
		}
		h := hb.hash_i64(val)
		mut slot := int(h & mask)
		mut code := i32(-1)
		for _ in 0 .. cap_pow2 {
			cand := buckets.at(slot) or { return map_mem_err(err) }
			if cand < 0 {
				dict.append(val)!
				code = i32(dict.len() - 1)
				buckets.set(slot, code) or { return map_mem_err(err) }
				break
			}
			existing, _ := dict.at(int(cand))!
			if existing == val {
				code = cand
				break
			}
			slot = int(u64(slot + 1) & mask)
		}
		if code < 0 {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'dictionary hash table full')
		}
		codes.set(r, code) or { return map_mem_err(err) }
		bitmap_set_valid(vptr, r)
	}
	return n, nulls
}

// encode_i64_column dictionary-encodes col using cfg.seed (SipHash-2-4).
pub fn encode_i64_column(col ColumnView[i64], cfg DictConfig) !IntDictionary {
	cfg.validate()!
	if !col.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized i64 column view')
	}
	n := col.len()
	if n > cfg.max_rows {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'row count exceeds DictConfig.max_rows')
	}

	mut dict := new_column[i64](ColumnConfig{
		max_rows:   cfg.max_entries
		nan_policy: .allow_nan
		nullable:   false
	})!

	code_cap := if n > 0 { n } else { 1 }
	mut codes := memory.aligned[i32](code_cap, arrow_alignment) or {
		dict.destroy()
		return map_mem_err(err)
	}
	vbytes := bitmap_byte_len(n)
	mut validity := memory.aligned[u8](vbytes, arrow_alignment) or {
		codes.destroy()
		dict.destroy()
		return map_mem_err(err)
	}
	cap_pow2 := next_pow2_at_least(cfg.max_entries * 2)
	mut buckets := memory.buffer[i32](cap_pow2) or {
		validity.destroy()
		codes.destroy()
		dict.destroy()
		return map_mem_err(err)
	}

	row_cnt, nulls := encode_i64_loop(col, cfg, mut dict, mut codes, mut validity, mut buckets) or {
		buckets.destroy()
		validity.destroy()
		codes.destroy()
		dict.destroy()
		return err
	}
	buckets.destroy()

	return IntDictionary{
		dict:        dict
		codes:       codes
		validity:    validity
		len_val:     row_cnt
		nulls:       nulls
		initialized: true
	}
}

// i64_dict_from_parts validates 0 <= code < dict_values.len for every valid row.
pub fn i64_dict_from_parts(dict_values []i64, codes []i32, valid_mask &bitset.BitSet, cfg DictConfig) !IntDictionary {
	cfg.validate()!
	if dict_values.len <= 0 {
		return errors.new_literal(err_invalid_dictionary, .invalid_input, 'dictionary values must be non-empty')
	}
	if dict_values.len > cfg.max_entries {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'dictionary entries exceed max_entries')
	}
	if codes.len > cfg.max_rows {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'codes length exceeds max_rows')
	}
	if valid_mask != unsafe { nil } {
		if !valid_mask.is_valid() {
			return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized validity bitset')
		}
		if valid_mask.universe() != codes.len {
			return errors.new_literal(err_length_mismatch, .invalid_input, 'validity bitset universe does not match codes length')
		}
	}

	mut dict := new_column[i64](ColumnConfig{
		max_rows:   dict_values.len
		nan_policy: .allow_nan
		nullable:   false
	})!
	for v in dict_values {
		dict.append(v) or {
			dict.destroy()
			return err
		}
	}

	n := codes.len
	code_cap := if n > 0 { n } else { 1 }
	mut code_buf := memory.aligned[i32](code_cap, arrow_alignment) or {
		dict.destroy()
		return map_mem_err(err)
	}
	vbytes := bitmap_byte_len(n)
	mut validity := memory.aligned[u8](vbytes, arrow_alignment) or {
		code_buf.destroy()
		dict.destroy()
		return map_mem_err(err)
	}

	nulls := fill_string_dict_parts(codes, dict_values.len, valid_mask, mut code_buf, mut validity) or {
		validity.destroy()
		code_buf.destroy()
		dict.destroy()
		return err
	}

	return IntDictionary{
		dict:        dict
		codes:       code_buf
		validity:    validity
		len_val:     n
		nulls:       nulls
		initialized: true
	}
}

// decode expands d back into an independent owned Column[i64].
pub fn (d &IntDictionary) decode() !Column[i64] {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized int dictionary')
	}
	max_rows := if d.len_val > 0 { d.len_val } else { 1 }
	mut col := unsafe { &Column[i64](voidptr(vcalloc(int(sizeof(Column[i64]))))) }
	if col == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'i64 column allocation failed')
	}
	col_val := new_column[i64](ColumnConfig{
		max_rows:   max_rows
		nan_policy: .allow_nan
		nullable:   true
	}) or {
		unsafe { free(col) }
		return err
	}
	unsafe {
		*col = col_val
	}
	vaddr := d.validity.address() or {
		col.destroy()
		unsafe { free(col) }
		return map_mem_err(err)
	}
	vptr := unsafe { &u8(voidptr(vaddr)) }
	for r := 0; r < d.len_val; r++ {
		if !bitmap_is_valid(vptr, r) {
			col.append_null() or {
				col.destroy()
				unsafe { free(col) }
				return err
			}
		} else {
			code := d.codes.at(r) or {
				col.destroy()
				unsafe { free(col) }
				return map_mem_err(err)
			}
			val, _ := d.dict.at(int(code)) or {
				col.destroy()
				unsafe { free(col) }
				return err
			}
			col.append(val) or {
				col.destroy()
				unsafe { free(col) }
				return err
			}
		}
	}
	res := *col
	unsafe { free(col) }
	return res
}

// len returns the logical row count of d.
pub fn (d &IntDictionary) len() int {
	return if d.initialized { d.len_val } else { 0 }
}

// dict_len returns the number of unique dictionary entries in d.
pub fn (d &IntDictionary) dict_len() int {
	return if d.initialized { d.dict.len() } else { 0 }
}

// null_count returns the number of NULL rows in d.
pub fn (d &IntDictionary) null_count() int {
	return if d.initialized { d.nulls } else { 0 }
}

// is_valid reports whether d is initialized and not destroyed.
pub fn (d &IntDictionary) is_valid() bool {
	return d.initialized
}

// code_at returns (code, true) for a valid row or (0, false) for NULL.
pub fn (d &IntDictionary) code_at(row int) !(i32, bool) {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized int dictionary')
	}
	if row < 0 || row >= d.len_val {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'dictionary row out of bounds')
	}
	vaddr := d.validity.address() or { return map_mem_err(err) }
	if !bitmap_is_valid(unsafe { &u8(voidptr(vaddr)) }, row) {
		return i32(0), false
	}
	code := d.codes.at(row) or { return map_mem_err(err) }
	return code, true
}

// dict_value returns the i64 entry at code.
pub fn (d &IntDictionary) dict_value(code i32) !i64 {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized int dictionary')
	}
	if code < 0 || int(code) >= d.dict.len() {
		return errors.new_literal(err_invalid_dictionary, .invalid_input, 'dictionary code out of bounds')
	}
	val, _ := d.dict.at(int(code))!
	return val
}

// value_at returns (value, true) for a valid row or (0, false) for NULL.
pub fn (d &IntDictionary) value_at(row int) !(i64, bool) {
	code, valid_row := d.code_at(row)!
	if !valid_row {
		return i64(0), false
	}
	val := d.dict_value(code)!
	return val, true
}

// destroy releases all owned buffers idempotently under -gc none.
pub fn (mut d IntDictionary) destroy() {
	d.dict.destroy()
	d.codes.destroy()
	d.validity.destroy()
	d.len_val = 0
	d.nulls = 0
	d.initialized = false
}
