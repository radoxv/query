module columnar

import base.errors
import collections.bitset
import collections.hash
import kernels.bytes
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

enum DictVocabKind {
	unset
	vocab_string
	vocab_i64
}

// DictRemap maps source dictionary codes [0..len()) to target dictionary codes (>= 0)
// or absent (-1 internally), bound to the exact source/target vocabulary type and content
// fingerprints so apply_remap fails closed on mismatched vocabularies.
// Single owner; call destroy() idempotently under -gc none.
pub struct DictRemap {
mut:
	mapping     memory.Buffer[i32]
	len_val     int
	dst_len     int
	vocab_kind  DictVocabKind
	src_fp      u64
	dst_fp      u64
	initialized bool
}

fn string_vocab_fingerprint(col &StringColumn) u64 {
	hb := hash.new_hash_builder(hash.HashSeed{
		k0: u64(0x6a09e667f3bcc908)
		k1: u64(0xbb67ae8584caa73b)
	})
	mut acc := hb.hash_u64(u64(col.len()))
	oaddr := col.offsets.address() or {
		errors.destroy_error(err)
		return acc
	}
	daddr := col.data.address() or {
		errors.destroy_error(err)
		return acc
	}
	optr := unsafe { &i32(voidptr(oaddr)) }
	dptr := unsafe { &u8(voidptr(daddr)) }
	for i := 0; i < col.len(); i++ {
		o0 := int(unsafe { optr[i] })
		o1 := int(unsafe { optr[i + 1] })
		slen := o1 - o0
		eh := if slen > 0 {
			view := unsafe { (dptr + o0).vbytes(slen) }
			hb.hash_bytes(view)
		} else {
			hb.hash_u64(u64(0x9e3779b97f4a7c15))
		}
		acc = hb.hash_u64(acc ^ eh ^ (u64(i) * u64(0xbf58476d1ce4e5b9)))
	}
	return acc
}

fn i64_vocab_fingerprint(col &Column[i64]) u64 {
	hb := hash.new_hash_builder(hash.HashSeed{
		k0: u64(0x3c6ef372fe94f82b)
		k1: u64(0xa54ff53a5f1d36f1)
	})
	mut acc := hb.hash_u64(u64(col.len()))
	daddr := col.data.address() or {
		errors.destroy_error(err)
		return acc
	}
	dptr := unsafe { &i64(voidptr(daddr)) }
	for i := 0; i < col.len(); i++ {
		eh := hb.hash_i64(unsafe { dptr[i] })
		acc = hb.hash_u64(acc ^ eh ^ (u64(i) * u64(0x94d049bb133111eb)))
	}
	return acc
}

// len returns the number of source dictionary codes mapped by r (0 if uninitialized).
pub fn (r &DictRemap) len() int {
	return if r.initialized { r.len_val } else { 0 }
}

// is_valid reports whether r is initialized and not destroyed.
pub fn (r &DictRemap) is_valid() bool {
	return r.initialized
}

// map_code returns (dst_code, true) if old_code exists in the target dictionary,
// or (0, false) if absent.
pub fn (r &DictRemap) map_code(old_code i32) !(i32, bool) {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized dictionary remap')
	}
	if old_code < 0 || int(old_code) >= r.len_val {
		return errors.new_literal(err_invalid_dictionary, .invalid_input, 'source dictionary code out of bounds')
	}
	maddr := r.mapping.address() or { return map_mem_err(err) }
	v := unsafe { (&i32(voidptr(maddr)))[int(old_code)] }
	if v < 0 {
		return i32(0), false
	}
	return v, true
}

// destroy releases r's mapping buffer idempotently under -gc none.
pub fn (mut r DictRemap) destroy() {
	r.mapping.destroy()
	r.len_val = 0
	r.dst_len = 0
	r.vocab_kind = .unset
	r.src_fp = 0
	r.dst_fp = 0
	r.initialized = false
}

fn validate_dict_cmp_op(op DictCmpOp) ! {
	if op == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'dictionary comparison op must not be unset')
	}
}

fn validate_dict_utf8(s string) ! {
	if s != '' {
		view := unsafe { s.str.vbytes(s.len) }
		bytes.validate_utf8(view) or {
			errors.destroy_error(err)
			return errors.new_literal(err_invalid_utf8, .invalid_input, 'invalid UTF-8 in dictionary predicate')
		}
	}
}

fn eval_cmp_result(cmp int, op DictCmpOp) bool {
	return match op {
		.eq { cmp == 0 }
		.ne { cmp != 0 }
		.lt { cmp < 0 }
		.le { cmp <= 0 }
		.gt { cmp > 0 }
		.ge { cmp >= 0 }
		.unset { false }
	}
}

fn dict_select_single_code(codes &memory.AlignedBuffer[i32], validity &memory.AlignedBuffer[u8], row_count int, null_count int, target_code i32) !Selection {
	caddr := codes.address() or { return map_mem_err(err) }
	cptr := unsafe { &i32(voidptr(caddr)) }
	vaddr := validity.address() or { return map_mem_err(err) }
	vptr := unsafe { &u8(voidptr(vaddr)) }

	mut selected := 0
	if null_count == 0 {
		for r := 0; r < row_count; r++ {
			if unsafe { cptr[r] } == target_code {
				selected++
			}
		}
	} else {
		for r := 0; r < row_count; r++ {
			if bitmap_is_valid(vptr, r) && unsafe { cptr[r] } == target_code {
				selected++
			}
		}
	}
	if selected == 0 {
		return Selection{
			indices:     memory.Buffer[i32]{}
			count:       0
			source_rows: row_count
			ordered:     true
			initialized: true
		}
	}
	mut buf := memory.buffer[i32](selected) or { return map_mem_err(err) }
	baddr := buf.address() or {
		buf.destroy()
		return map_mem_err(err)
	}
	mut bptr := unsafe { &i32(voidptr(baddr)) }
	mut pos := 0
	if null_count == 0 {
		for r := 0; r < row_count; r++ {
			if unsafe { cptr[r] } == target_code {
				unsafe {
					bptr[pos] = i32(r)
				}
				pos++
			}
		}
	} else {
		for r := 0; r < row_count; r++ {
			if bitmap_is_valid(vptr, r) && unsafe { cptr[r] } == target_code {
				unsafe {
					bptr[pos] = i32(r)
				}
				pos++
			}
		}
	}
	return Selection{
		indices:     buf
		count:       pos
		source_rows: row_count
		ordered:     true
		initialized: true
	}
}

fn dict_select_from_code_mask(codes &memory.AlignedBuffer[i32], validity &memory.AlignedBuffer[u8], row_count int, null_count int, dict_len int, match_bits []u64, match_cnt int, single_code i32) !Selection {
	if row_count == 0 || match_cnt == 0 {
		return Selection{
			indices:     memory.Buffer[i32]{}
			count:       0
			source_rows: row_count
			ordered:     true
			initialized: true
		}
	}
	if match_cnt == 1 && single_code >= 0 {
		return dict_select_single_code(codes, validity, row_count, null_count, single_code)
	}
	if match_cnt == dict_len && null_count == 0 {
		mut buf := memory.buffer[i32](row_count) or { return map_mem_err(err) }
		baddr := buf.address() or {
			buf.destroy()
			return map_mem_err(err)
		}
		mut bptr := unsafe { &i32(voidptr(baddr)) }
		for r := 0; r < row_count; r++ {
			unsafe {
				bptr[r] = i32(r)
			}
		}
		return Selection{
			indices:     buf
			count:       row_count
			source_rows: row_count
			ordered:     true
			initialized: true
		}
	}
	caddr := codes.address() or { return map_mem_err(err) }
	cptr := unsafe { &i32(voidptr(caddr)) }
	vaddr := validity.address() or { return map_mem_err(err) }
	vptr := unsafe { &u8(voidptr(vaddr)) }

	mut selected := 0
	if null_count == 0 {
		for r := 0; r < row_count; r++ {
			c := int(unsafe { cptr[r] })
			if c >= 0 && c < dict_len && ((match_bits[c >> 6] >> u64(c & 63)) & u64(1)) != 0 {
				selected++
			}
		}
	} else {
		for r := 0; r < row_count; r++ {
			if !bitmap_is_valid(vptr, r) {
				continue
			}
			c := int(unsafe { cptr[r] })
			if c >= 0 && c < dict_len && ((match_bits[c >> 6] >> u64(c & 63)) & u64(1)) != 0 {
				selected++
			}
		}
	}
	if selected == 0 {
		return Selection{
			indices:     memory.Buffer[i32]{}
			count:       0
			source_rows: row_count
			ordered:     true
			initialized: true
		}
	}
	mut buf := memory.buffer[i32](selected) or { return map_mem_err(err) }
	baddr := buf.address() or {
		buf.destroy()
		return map_mem_err(err)
	}
	mut bptr := unsafe { &i32(voidptr(baddr)) }
	mut pos := 0
	if null_count == 0 {
		for r := 0; r < row_count; r++ {
			c := int(unsafe { cptr[r] })
			if c >= 0 && c < dict_len && ((match_bits[c >> 6] >> u64(c & 63)) & u64(1)) != 0 {
				unsafe {
					bptr[pos] = i32(r)
				}
				pos++
			}
		}
	} else {
		for r := 0; r < row_count; r++ {
			if !bitmap_is_valid(vptr, r) {
				continue
			}
			c := int(unsafe { cptr[r] })
			if c >= 0 && c < dict_len && ((match_bits[c >> 6] >> u64(c & 63)) & u64(1)) != 0 {
				unsafe {
					bptr[pos] = i32(r)
				}
				pos++
			}
		}
	}
	return Selection{
		indices:     buf
		count:       pos
		source_rows: row_count
		ordered:     true
		initialized: true
	}
}

fn raw_bytes_compare_str(ptr &u8, byte_len int, s string) int {
	min_len := if byte_len < s.len { byte_len } else { s.len }
	if min_len > 0 {
		c := unsafe { vmemcmp(ptr, s.str, min_len) }
		if c != 0 {
			return if c < 0 { -1 } else { 1 }
		}
	}
	if byte_len < s.len {
		return -1
	}
	if byte_len > s.len {
		return 1
	}
	return 0
}

fn raw_bytes_equals_str(ptr &u8, byte_len int, s string) bool {
	if byte_len != s.len {
		return false
	}
	for i := 0; i < byte_len; i++ {
		if unsafe { ptr[i] } != s[i] {
			return false
		}
	}
	return true
}

// filter_cmp evaluates op against target directly on dictionary codes without decoding rows.
// NULL rows never match (including for .ne), matching SQL / Kleene 3-valued filter semantics.
pub fn (d &StringDictionary) filter_cmp(op DictCmpOp, target string) !Selection {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string dictionary')
	}
	validate_dict_cmp_op(op)!
	validate_dict_utf8(target)!
	d_len := d.dict.len()
	if d.len_val == 0 || d_len == 0 {
		return Selection{
			indices:     memory.Buffer[i32]{}
			count:       0
			source_rows: d.len_val
			ordered:     true
			initialized: true
		}
	}
	oaddr := d.dict.offsets.address() or { return map_mem_err(err) }
	daddr := d.dict.data.address() or { return map_mem_err(err) }
	optr := unsafe { &i32(voidptr(oaddr)) }
	dptr := unsafe { &u8(voidptr(daddr)) }

	n_words := (d_len + 63) / 64
	mut match_bits := []u64{len: n_words, cap: n_words}
	defer {
		if match_bits.cap > 0 {
			unsafe { match_bits.free() }
		}
	}
	mut match_cnt := 0
	mut single_code := i32(-1)
	if op == .eq {
		for c := 0; c < d_len; c++ {
			o0 := int(unsafe { optr[c] })
			o1 := int(unsafe { optr[c + 1] })
			slen := o1 - o0
			if raw_bytes_equals_str(unsafe { dptr + o0 }, slen, target) {
				match_bits[c >> 6] |= u64(1) << u64(c & 63)
				match_cnt++
				single_code = i32(c)
			}
		}
	} else {
		for c := 0; c < d_len; c++ {
			o0 := int(unsafe { optr[c] })
			o1 := int(unsafe { optr[c + 1] })
			slen := o1 - o0
			cmp := raw_bytes_compare_str(unsafe { dptr + o0 }, slen, target)
			if eval_cmp_result(cmp, op) {
				match_bits[c >> 6] |= u64(1) << u64(c & 63)
				match_cnt++
				single_code = i32(c)
			}
		}
	}
	return dict_select_from_code_mask(&d.codes, &d.validity, d.len_val, d.nulls, d_len,
		match_bits, match_cnt, single_code)
}

// filter_range evaluates a byte-lexicographic range [lo, hi] (with configurable endpoints)
// directly on dictionary codes without decoding rows. NULL rows never match.
pub fn (d &StringDictionary) filter_range(lo string, hi string, lo_inclusive bool, hi_inclusive bool) !Selection {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string dictionary')
	}
	validate_dict_utf8(lo)!
	validate_dict_utf8(hi)!
	d_len := d.dict.len()
	if d.len_val == 0 || d_len == 0 {
		return Selection{
			indices:     memory.Buffer[i32]{}
			count:       0
			source_rows: d.len_val
			ordered:     true
			initialized: true
		}
	}
	oaddr := d.dict.offsets.address() or { return map_mem_err(err) }
	daddr := d.dict.data.address() or { return map_mem_err(err) }
	optr := unsafe { &i32(voidptr(oaddr)) }
	dptr := unsafe { &u8(voidptr(daddr)) }

	n_words := (d_len + 63) / 64
	mut match_bits := []u64{len: n_words, cap: n_words}
	defer {
		if match_bits.cap > 0 {
			unsafe { match_bits.free() }
		}
	}
	mut match_cnt := 0
	mut single_code := i32(-1)
	for c := 0; c < d_len; c++ {
		o0 := int(unsafe { optr[c] })
		o1 := int(unsafe { optr[c + 1] })
		slen := o1 - o0
		ptr := unsafe { dptr + o0 }
		cmp_lo := raw_bytes_compare_str(ptr, slen, lo)
		lo_ok := if lo_inclusive { cmp_lo >= 0 } else { cmp_lo > 0 }
		if !lo_ok {
			continue
		}
		cmp_hi := raw_bytes_compare_str(ptr, slen, hi)
		hi_ok := if hi_inclusive { cmp_hi <= 0 } else { cmp_hi < 0 }
		if hi_ok {
			match_bits[c >> 6] |= u64(1) << u64(c & 63)
			match_cnt++
			single_code = i32(c)
		}
	}
	return dict_select_from_code_mask(&d.codes, &d.validity, d.len_val, d.nulls, d_len,
		match_bits, match_cnt, single_code)
}

// filter_in evaluates set membership against targets directly on dictionary codes
// without decoding rows. NULL rows never match.
pub fn (d &StringDictionary) filter_in(targets []string) !Selection {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string dictionary')
	}
	for t in targets {
		validate_dict_utf8(t)!
	}
	d_len := d.dict.len()
	if d.len_val == 0 || d_len == 0 || targets.len == 0 {
		return Selection{
			indices:     memory.Buffer[i32]{}
			count:       0
			source_rows: d.len_val
			ordered:     true
			initialized: true
		}
	}
	oaddr := d.dict.offsets.address() or { return map_mem_err(err) }
	daddr := d.dict.data.address() or { return map_mem_err(err) }
	optr := unsafe { &i32(voidptr(oaddr)) }
	dptr := unsafe { &u8(voidptr(daddr)) }

	n_words := (d_len + 63) / 64
	mut match_bits := []u64{len: n_words, cap: n_words}
	defer {
		if match_bits.cap > 0 {
			unsafe { match_bits.free() }
		}
	}
	mut match_cnt := 0
	mut single_code := i32(-1)
	if targets.len <= 8 {
		for c := 0; c < d_len; c++ {
			o0 := int(unsafe { optr[c] })
			o1 := int(unsafe { optr[c + 1] })
			slen := o1 - o0
			ptr := unsafe { dptr + o0 }
			for ti := 0; ti < targets.len; ti++ {
				if raw_bytes_equals_str(ptr, slen, targets[ti]) {
					match_bits[c >> 6] |= u64(1) << u64(c & 63)
					match_cnt++
					single_code = i32(c)
					break
				}
			}
		}
	} else {
		if targets.len > (1 << 28) {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'filter_in targets exceed max hash set size')
		}
		hb := hash.new_hash_builder(hash.HashSeed{
			k0: u64(0x243f6a8885a308d3)
			k1: u64(0x13198a2e03707344)
		})
		cap_pow2 := next_pow2_at_least(targets.len * 2)
		mut buckets := memory.buffer[i32](cap_pow2) or { return map_mem_err(err) }
		buckets.fill(-1) or {
			buckets.destroy()
			return map_mem_err(err)
		}
		baddr := buckets.address() or {
			buckets.destroy()
			return map_mem_err(err)
		}
		mut bptr := unsafe { &i32(voidptr(baddr)) }
		mask := u64(cap_pow2 - 1)
		for ti := 0; ti < targets.len; ti++ {
			t := targets[ti]
			h := if t.len > 0 {
				view := unsafe { t.str.vbytes(t.len) }
				hb.hash_bytes(view)
			} else {
				hb.hash_u64(0)
			}
			mut slot := int(h & mask)
			mut inserted := false
			for _ in 0 .. cap_pow2 {
				cand := unsafe { bptr[slot] }
				if cand < 0 {
					unsafe {
						bptr[slot] = i32(ti)
					}
					inserted = true
					break
				}
				if targets[int(cand)] == t {
					inserted = true
					break
				}
				slot = int(u64(slot + 1) & mask)
			}
			if !inserted {
				buckets.destroy()
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'filter_in hash set full')
			}
		}
		for c := 0; c < d_len; c++ {
			o0 := int(unsafe { optr[c] })
			o1 := int(unsafe { optr[c + 1] })
			slen := o1 - o0
			ptr := unsafe { dptr + o0 }
			h := if slen > 0 {
				view := unsafe { ptr.vbytes(slen) }
				hb.hash_bytes(view)
			} else {
				hb.hash_u64(0)
			}
			mut slot := int(h & mask)
			for _ in 0 .. cap_pow2 {
				cand := unsafe { bptr[slot] }
				if cand < 0 {
					break
				}
				if raw_bytes_equals_str(ptr, slen, targets[int(cand)]) {
					match_bits[c >> 6] |= u64(1) << u64(c & 63)
					match_cnt++
					single_code = i32(c)
					break
				}
				slot = int(u64(slot + 1) & mask)
			}
		}
		buckets.destroy()
	}
	return dict_select_from_code_mask(&d.codes, &d.validity, d.len_val, d.nulls, d_len,
		match_bits, match_cnt, single_code)
}

fn clone_string_column_exact(src &StringColumn) !StringColumn {
	d_len := src.len()
	max_r := if d_len > 0 { d_len } else { 1 }
	max_b := if src.data_bytes() > 0 { u64(src.data_bytes()) } else { u64(1) }
	mut out := unsafe { &StringColumn(vcalloc(int(sizeof(StringColumn)))) }
	if out == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'string dictionary clone allocation failed')
	}
	col_val := new_string_column(ColumnConfig{
		max_rows:       max_r
		max_data_bytes: max_b
		nan_policy:     .allow_nan
		nullable:       false
	}) or {
		unsafe { free(out) }
		return err
	}
	unsafe {
		*out = col_val
	}
	for i := 0; i < d_len; i++ {
		ts, _ := src.at(i) or {
			out.destroy()
			unsafe { free(out) }
			return err
		}
		out.append_raw_trusted_utf8(ts.ptr, ts.byte_len) or {
			out.destroy()
			unsafe { free(out) }
			return err
		}
	}
	res := *out
	unsafe { free(out) }
	return res
}

fn clone_i64_column_exact(src &Column[i64]) !Column[i64] {
	d_len := src.len()
	max_r := if d_len > 0 { d_len } else { 1 }
	mut out := unsafe { &Column[i64](voidptr(vcalloc(int(sizeof(Column[i64]))))) }
	if out == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'i64 dictionary clone allocation failed')
	}
	col_val := new_column[i64](ColumnConfig{
		max_rows:   max_r
		nan_policy: .allow_nan
		nullable:   false
	}) or {
		unsafe { free(out) }
		return err
	}
	unsafe {
		*out = col_val
	}
	for i := 0; i < d_len; i++ {
		v, _ := src.at(i) or {
			out.destroy()
			unsafe { free(out) }
			return err
		}
		out.append(v) or {
			out.destroy()
			unsafe { free(out) }
			return err
		}
	}
	res := *out
	unsafe { free(out) }
	return res
}

// compact_codes compacts d according to sel directly on dictionary codes without decoding strings.
pub fn (d &StringDictionary) compact_codes(sel &Selection) !StringDictionary {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string dictionary')
	}
	if sel == unsafe { nil } || !sel.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized selection')
	}
	if sel.source_row_count() != d.len_val {
		return errors.new_literal(err_length_mismatch, .invalid_input, 'selection source_row_count does not match dictionary length')
	}
	out_n := sel.len()
	mut dict_copy := clone_string_column_exact(&d.dict)!
	code_cap := if out_n > 0 { out_n } else { 1 }
	mut out_codes := memory.aligned[i32](code_cap, arrow_alignment) or {
		dict_copy.destroy()
		return map_mem_err(err)
	}
	vbytes := bitmap_byte_len(out_n)
	mut out_validity := memory.aligned[u8](vbytes, arrow_alignment) or {
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	src_caddr := d.codes.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	src_vaddr := d.validity.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	dst_caddr := out_codes.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	dst_vaddr := out_validity.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	src_cptr := unsafe { &i32(voidptr(src_caddr)) }
	src_vptr := unsafe { &u8(voidptr(src_vaddr)) }
	mut dst_cptr := unsafe { &i32(voidptr(dst_caddr)) }
	dst_vptr := unsafe { &u8(voidptr(dst_vaddr)) }
	mut nulls := 0
	for i := 0; i < out_n; i++ {
		r := sel.at(i) or {
			out_validity.destroy()
			out_codes.destroy()
			dict_copy.destroy()
			return err
		}
		if !bitmap_is_valid(src_vptr, r) {
			bitmap_clear_valid(dst_vptr, i)
			nulls++
		} else {
			unsafe {
				dst_cptr[i] = src_cptr[r]
			}
			bitmap_set_valid(dst_vptr, i)
		}
	}
	return StringDictionary{
		dict:        dict_copy
		codes:       out_codes
		validity:    out_validity
		len_val:     out_n
		nulls:       nulls
		initialized: true
	}
}

// build_string_dict_remap builds a code translation table from src's dictionary to dst's dictionary
// in O(src.dict_len() + dst.dict_len()) without touching row codes. Unmatched entries map to -1.
pub fn build_string_dict_remap(src &StringDictionary, dst &StringDictionary, seed hash.HashSeed) !DictRemap {
	if src == unsafe { nil } || !src.initialized || dst == unsafe { nil } || !dst.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string dictionary')
	}
	src_d := src.dict.len()
	dst_d := dst.dict.len()
	src_fp := string_vocab_fingerprint(&src.dict)
	dst_fp := string_vocab_fingerprint(&dst.dict)
	if src_d == 0 {
		return DictRemap{
			mapping:     memory.Buffer[i32]{}
			len_val:     0
			dst_len:     dst_d
			vocab_kind:  .vocab_string
			src_fp:      src_fp
			dst_fp:      dst_fp
			initialized: true
		}
	}
	mut mapping := memory.buffer[i32](src_d) or { return map_mem_err(err) }
	mapping.fill(-1) or {
		mapping.destroy()
		return map_mem_err(err)
	}
	if dst_d == 0 {
		return DictRemap{
			mapping:     mapping
			len_val:     src_d
			dst_len:     0
			vocab_kind:  .vocab_string
			src_fp:      src_fp
			dst_fp:      dst_fp
			initialized: true
		}
	}
	hb := hash.new_hash_builder(seed)
	cap_pow2 := next_pow2_at_least(dst_d * 2)
	mut buckets := memory.buffer[i32](cap_pow2) or {
		mapping.destroy()
		return map_mem_err(err)
	}
	buckets.fill(-1) or {
		buckets.destroy()
		mapping.destroy()
		return map_mem_err(err)
	}
	baddr := buckets.address() or {
		buckets.destroy()
		mapping.destroy()
		return map_mem_err(err)
	}
	maddr := mapping.address() or {
		buckets.destroy()
		mapping.destroy()
		return map_mem_err(err)
	}
	mut bptr := unsafe { &i32(voidptr(baddr)) }
	mut mptr := unsafe { &i32(voidptr(maddr)) }
	mask := u64(cap_pow2 - 1)
	for dc := 0; dc < dst_d; dc++ {
		ts, _ := dst.dict.at(dc) or {
			buckets.destroy()
			mapping.destroy()
			return err
		}
		h := if ts.byte_len > 0 {
			view := unsafe { ts.ptr.vbytes(ts.byte_len) }
			hb.hash_bytes(view)
		} else {
			hb.hash_u64(0)
		}
		mut slot := int(h & mask)
		for _ in 0 .. cap_pow2 {
			cand := unsafe { bptr[slot] }
			if cand < 0 {
				unsafe {
					bptr[slot] = i32(dc)
				}
				break
			}
			ex, _ := dst.dict.at(int(cand)) or {
				buckets.destroy()
				mapping.destroy()
				return err
			}
			if ex.equals(ts) {
				break
			}
			slot = int(u64(slot + 1) & mask)
		}
	}
	for sc := 0; sc < src_d; sc++ {
		ts, _ := src.dict.at(sc) or {
			buckets.destroy()
			mapping.destroy()
			return err
		}
		h := if ts.byte_len > 0 {
			view := unsafe { ts.ptr.vbytes(ts.byte_len) }
			hb.hash_bytes(view)
		} else {
			hb.hash_u64(0)
		}
		mut slot := int(h & mask)
		for _ in 0 .. cap_pow2 {
			cand := unsafe { bptr[slot] }
			if cand < 0 {
				break
			}
			ex, _ := dst.dict.at(int(cand)) or {
				buckets.destroy()
				mapping.destroy()
				return err
			}
			if ex.equals(ts) {
				unsafe {
					mptr[sc] = cand
				}
				break
			}
			slot = int(u64(slot + 1) & mask)
		}
	}
	buckets.destroy()
	return DictRemap{
		mapping:     mapping
		len_val:     src_d
		dst_len:     dst_d
		vocab_kind:  .vocab_string
		src_fp:      src_fp
		dst_fp:      dst_fp
		initialized: true
	}
}

// apply_remap rewrites d's codes to target_dict's vocabulary using remap without decoding strings.
// Fails closed with err_invalid_dictionary if remap does not match d/target_dict vocabularies
// or if any valid row maps to an absent or out-of-range code.
pub fn (d &StringDictionary) apply_remap(target_dict &StringDictionary, remap &DictRemap) !StringDictionary {
	if !d.initialized || target_dict == unsafe { nil } || !target_dict.initialized
		|| remap == unsafe { nil } || !remap.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized dictionary or remap')
	}
	if remap.vocab_kind != .vocab_string {
		return errors.new_literal(err_invalid_dictionary, .invalid_input, 'remap vocabulary kind mismatch')
	}
	if remap.len_val != d.dict.len() {
		return errors.new_literal(err_length_mismatch, .invalid_input, 'remap length does not match source dictionary size')
	}
	if remap.dst_len != target_dict.dict.len()
		|| remap.src_fp != string_vocab_fingerprint(&d.dict)
		|| remap.dst_fp != string_vocab_fingerprint(&target_dict.dict) {
		return errors.new_literal(err_invalid_dictionary, .invalid_input, 'remap does not match source or target dictionary vocabulary')
	}
	n := d.len_val
	dst_d := target_dict.dict.len()
	mut dict_copy := clone_string_column_exact(&target_dict.dict)!
	code_cap := if n > 0 { n } else { 1 }
	mut out_codes := memory.aligned[i32](code_cap, arrow_alignment) or {
		dict_copy.destroy()
		return map_mem_err(err)
	}
	vbytes := bitmap_byte_len(n)
	mut out_validity := memory.aligned[u8](vbytes, arrow_alignment) or {
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	src_caddr := d.codes.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	src_vaddr := d.validity.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	dst_caddr := out_codes.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	dst_vaddr := out_validity.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	src_cptr := unsafe { &i32(voidptr(src_caddr)) }
	src_vptr := unsafe { &u8(voidptr(src_vaddr)) }
	mut dst_cptr := unsafe { &i32(voidptr(dst_caddr)) }
	dst_vptr := unsafe { &u8(voidptr(dst_vaddr)) }
	if vbytes > 0 {
		unsafe {
			vmemcpy(dst_vptr, src_vptr, vbytes)
		}
	}
	if n > 0 && d.nulls < n {
		raddr := remap.mapping.address() or {
			out_validity.destroy()
			out_codes.destroy()
			dict_copy.destroy()
			return map_mem_err(err)
		}
		rptr := unsafe { &i32(voidptr(raddr)) }
		for r := 0; r < n; r++ {
			if !bitmap_is_valid(src_vptr, r) {
				continue
			}
			oc := int(unsafe { src_cptr[r] })
			if oc < 0 || oc >= remap.len_val {
				out_validity.destroy()
				out_codes.destroy()
				dict_copy.destroy()
				return errors.new_literal(err_invalid_dictionary, .invalid_input, 'source code out of bounds')
			}
			nc := unsafe { rptr[oc] }
			if nc < 0 || int(nc) >= dst_d {
				out_validity.destroy()
				out_codes.destroy()
				dict_copy.destroy()
				return errors.new_literal(err_invalid_dictionary, .invalid_input, 'unmapped or out-of-bounds target code')
			}
			unsafe {
				dst_cptr[r] = nc
			}
		}
	}
	return StringDictionary{
		dict:        dict_copy
		codes:       out_codes
		validity:    out_validity
		len_val:     n
		nulls:       d.nulls
		initialized: true
	}
}

fn insert_string_dict_into_unified(src &StringColumn, hb hash.HashBuilder, mut unified StringColumn, mut buckets memory.Buffer[i32], mut remap []i32) !int {
	cap_pow2 := buckets.len()
	baddr := buckets.address() or { return map_mem_err(err) }
	mut bptr := unsafe { &i32(voidptr(baddr)) }
	mask := u64(cap_pow2 - 1)
	mut is_identity := 1
	for sc := 0; sc < src.len(); sc++ {
		ts, _ := src.at(sc)!
		h := if ts.byte_len > 0 {
			view := unsafe { ts.ptr.vbytes(ts.byte_len) }
			hb.hash_bytes(view)
		} else {
			hb.hash_u64(0)
		}
		mut slot := int(h & mask)
		mut new_code := i32(-1)
		for _ in 0 .. cap_pow2 {
			cand := unsafe { bptr[slot] }
			if cand < 0 {
				unified.append_raw_trusted_utf8(ts.ptr, ts.byte_len)!
				new_code = i32(unified.len() - 1)
				unsafe {
					bptr[slot] = new_code
				}
				break
			}
			ex, _ := unified.at(int(cand))!
			if ex.equals(ts) {
				new_code = cand
				break
			}
			slot = int(u64(slot + 1) & mask)
		}
		if new_code < 0 {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'unified dictionary hash table full')
		}
		remap[sc] = new_code
		if int(new_code) != sc {
			is_identity = 0
		}
	}
	return is_identity
}

// merge_string_dictionaries concatenates a and b by unifying their dictionaries in
// O(a.dict_len() + b.dict_len()) and remapping codes without decoding every row.
pub fn merge_string_dictionaries(a &StringDictionary, b &StringDictionary, cfg DictConfig) !StringDictionary {
	cfg.validate_string_dict()!
	if a == unsafe { nil } || !a.initialized || b == unsafe { nil } || !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string dictionary')
	}
	if a.len_val > max_int - b.len_val {
		return errors.new_literal(err_overflow, .invalid_input, 'merged dictionary row count overflow')
	}
	total_rows := a.len_val + b.len_val
	if total_rows > cfg.max_rows {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged rows exceed DictConfig.max_rows')
	}

	mut unified := new_string_column(ColumnConfig{
		max_rows:       cfg.max_entries
		max_data_bytes: cfg.max_dict_bytes
		nan_policy:     .allow_nan
		nullable:       false
	})!
	cap_pow2 := next_pow2_at_least(cfg.max_entries * 2)
	mut buckets := memory.buffer[i32](cap_pow2) or {
		unified.destroy()
		return map_mem_err(err)
	}
	buckets.fill(-1) or {
		buckets.destroy()
		unified.destroy()
		return map_mem_err(err)
	}
	a_d := a.dict.len()
	b_d := b.dict.len()
	mut a_remap := []i32{len: a_d, cap: a_d}
	mut b_remap := []i32{len: b_d, cap: b_d}

	hb := hash.new_hash_builder(cfg.seed)
	a_ident := insert_string_dict_into_unified(&a.dict, hb, mut unified, mut buckets,
		mut a_remap) or {
		buckets.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return err
	}
	_ = insert_string_dict_into_unified(&b.dict, hb, mut unified, mut buckets, mut b_remap) or {
		buckets.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return err
	}
	buckets.destroy()

	code_cap := if total_rows > 0 { total_rows } else { 1 }
	mut out_codes := memory.aligned[i32](code_cap, arrow_alignment) or {
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}
	vbytes := bitmap_byte_len(total_rows)
	mut out_validity := memory.aligned[u8](vbytes, arrow_alignment) or {
		out_codes.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}

	a_caddr := a.codes.address() or {
		out_validity.destroy()
		out_codes.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}
	a_vaddr := a.validity.address() or {
		out_validity.destroy()
		out_codes.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}
	b_caddr := b.codes.address() or {
		out_validity.destroy()
		out_codes.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}
	b_vaddr := b.validity.address() or {
		out_validity.destroy()
		out_codes.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}
	dst_caddr := out_codes.address() or {
		out_validity.destroy()
		out_codes.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}
	dst_vaddr := out_validity.address() or {
		out_validity.destroy()
		out_codes.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}

	a_cptr := unsafe { &i32(voidptr(a_caddr)) }
	a_vptr := unsafe { &u8(voidptr(a_vaddr)) }
	b_cptr := unsafe { &i32(voidptr(b_caddr)) }
	b_vptr := unsafe { &u8(voidptr(b_vaddr)) }
	mut dst_cptr := unsafe { &i32(voidptr(dst_caddr)) }
	dst_vptr := unsafe { &u8(voidptr(dst_vaddr)) }

	if a.len_val > 0 {
		a_vbytes := bitmap_byte_len(a.len_val)
		if a_vbytes > 0 {
			unsafe {
				vmemcpy(dst_vptr, a_vptr, a_vbytes)
			}
		}
		if a_ident != 0 {
			unsafe {
				vmemcpy(dst_cptr, a_cptr, a.len_val * int(sizeof(i32)))
			}
		} else {
			for r := 0; r < a.len_val; r++ {
				if bitmap_is_valid(a_vptr, r) {
					unsafe {
						dst_cptr[r] = a_remap[int(a_cptr[r])]
					}
				}
			}
		}
	}
	base := a.len_val
	if b.nulls == 0 {
		for r := 0; r < b.len_val; r++ {
			unsafe {
				dst_cptr[base + r] = b_remap[int(b_cptr[r])]
			}
			bitmap_set_valid(dst_vptr, base + r)
		}
	} else {
		for r := 0; r < b.len_val; r++ {
			if !bitmap_is_valid(b_vptr, r) {
				bitmap_clear_valid(dst_vptr, base + r)
			} else {
				unsafe {
					dst_cptr[base + r] = b_remap[int(b_cptr[r])]
				}
				bitmap_set_valid(dst_vptr, base + r)
			}
		}
	}
	if a_remap.cap > 0 {
		unsafe { a_remap.free() }
	}
	if b_remap.cap > 0 {
		unsafe { b_remap.free() }
	}

	return StringDictionary{
		dict:        unified
		codes:       out_codes
		validity:    out_validity
		len_val:     total_rows
		nulls:       a.nulls + b.nulls
		initialized: true
	}
}

// filter_cmp evaluates op against target directly on IntDictionary codes without decoding rows.
// NULL rows never match (including for .ne).
pub fn (d &IntDictionary) filter_cmp(op DictCmpOp, target i64) !Selection {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized int dictionary')
	}
	validate_dict_cmp_op(op)!
	d_len := d.dict.len()
	if d.len_val == 0 || d_len == 0 {
		return Selection{
			indices:     memory.Buffer[i32]{}
			count:       0
			source_rows: d.len_val
			ordered:     true
			initialized: true
		}
	}
	dv_addr := d.dict.data.address() or { return map_mem_err(err) }
	dv_ptr := unsafe { &i64(voidptr(dv_addr)) }
	n_words := (d_len + 63) / 64
	mut match_bits := []u64{len: n_words, cap: n_words}
	defer {
		if match_bits.cap > 0 {
			unsafe { match_bits.free() }
		}
	}
	mut match_cnt := 0
	mut single_code := i32(-1)
	for c := 0; c < d_len; c++ {
		v := unsafe { dv_ptr[c] }
		cmp := if v < target {
			-1
		} else if v > target {
			1
		} else {
			0
		}
		if eval_cmp_result(cmp, op) {
			match_bits[c >> 6] |= u64(1) << u64(c & 63)
			match_cnt++
			single_code = i32(c)
		}
	}
	return dict_select_from_code_mask(&d.codes, &d.validity, d.len_val, d.nulls, d_len,
		match_bits, match_cnt, single_code)
}

// filter_range evaluates a numeric range [lo, hi] (with configurable endpoints)
// directly on IntDictionary codes without decoding rows. NULL rows never match.
pub fn (d &IntDictionary) filter_range(lo i64, hi i64, lo_inclusive bool, hi_inclusive bool) !Selection {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized int dictionary')
	}
	d_len := d.dict.len()
	if d.len_val == 0 || d_len == 0 {
		return Selection{
			indices:     memory.Buffer[i32]{}
			count:       0
			source_rows: d.len_val
			ordered:     true
			initialized: true
		}
	}
	dv_addr := d.dict.data.address() or { return map_mem_err(err) }
	dv_ptr := unsafe { &i64(voidptr(dv_addr)) }
	n_words := (d_len + 63) / 64
	mut match_bits := []u64{len: n_words, cap: n_words}
	defer {
		if match_bits.cap > 0 {
			unsafe { match_bits.free() }
		}
	}
	mut match_cnt := 0
	mut single_code := i32(-1)
	for c := 0; c < d_len; c++ {
		v := unsafe { dv_ptr[c] }
		lo_ok := if lo_inclusive { v >= lo } else { v > lo }
		if !lo_ok {
			continue
		}
		hi_ok := if hi_inclusive { v <= hi } else { v < hi }
		if hi_ok {
			match_bits[c >> 6] |= u64(1) << u64(c & 63)
			match_cnt++
			single_code = i32(c)
		}
	}
	return dict_select_from_code_mask(&d.codes, &d.validity, d.len_val, d.nulls, d_len,
		match_bits, match_cnt, single_code)
}

// filter_in evaluates set membership against targets directly on IntDictionary codes
// without decoding rows. NULL rows never match.
pub fn (d &IntDictionary) filter_in(targets []i64) !Selection {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized int dictionary')
	}
	d_len := d.dict.len()
	if d.len_val == 0 || d_len == 0 || targets.len == 0 {
		return Selection{
			indices:     memory.Buffer[i32]{}
			count:       0
			source_rows: d.len_val
			ordered:     true
			initialized: true
		}
	}
	dv_addr := d.dict.data.address() or { return map_mem_err(err) }
	dv_ptr := unsafe { &i64(voidptr(dv_addr)) }
	n_words := (d_len + 63) / 64
	mut match_bits := []u64{len: n_words, cap: n_words}
	defer {
		if match_bits.cap > 0 {
			unsafe { match_bits.free() }
		}
	}
	mut match_cnt := 0
	mut single_code := i32(-1)
	if targets.len <= 8 {
		for c := 0; c < d_len; c++ {
			v := unsafe { dv_ptr[c] }
			for ti := 0; ti < targets.len; ti++ {
				if v == targets[ti] {
					match_bits[c >> 6] |= u64(1) << u64(c & 63)
					match_cnt++
					single_code = i32(c)
					break
				}
			}
		}
	} else {
		if targets.len > (1 << 28) {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'filter_in targets exceed max hash set size')
		}
		hb := hash.new_hash_builder(hash.HashSeed{
			k0: u64(0x243f6a8885a308d3)
			k1: u64(0x13198a2e03707344)
		})
		cap_pow2 := next_pow2_at_least(targets.len * 2)
		mut buckets := memory.buffer[i32](cap_pow2) or { return map_mem_err(err) }
		buckets.fill(-1) or {
			buckets.destroy()
			return map_mem_err(err)
		}
		baddr := buckets.address() or {
			buckets.destroy()
			return map_mem_err(err)
		}
		mut bptr := unsafe { &i32(voidptr(baddr)) }
		mask := u64(cap_pow2 - 1)
		for ti := 0; ti < targets.len; ti++ {
			t := targets[ti]
			h := hb.hash_i64(t)
			mut slot := int(h & mask)
			mut inserted := false
			for _ in 0 .. cap_pow2 {
				cand := unsafe { bptr[slot] }
				if cand < 0 {
					unsafe {
						bptr[slot] = i32(ti)
					}
					inserted = true
					break
				}
				if targets[int(cand)] == t {
					inserted = true
					break
				}
				slot = int(u64(slot + 1) & mask)
			}
			if !inserted {
				buckets.destroy()
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'filter_in hash set full')
			}
		}
		for c := 0; c < d_len; c++ {
			v := unsafe { dv_ptr[c] }
			h := hb.hash_i64(v)
			mut slot := int(h & mask)
			for _ in 0 .. cap_pow2 {
				cand := unsafe { bptr[slot] }
				if cand < 0 {
					break
				}
				if targets[int(cand)] == v {
					match_bits[c >> 6] |= u64(1) << u64(c & 63)
					match_cnt++
					single_code = i32(c)
					break
				}
				slot = int(u64(slot + 1) & mask)
			}
		}
		buckets.destroy()
	}
	return dict_select_from_code_mask(&d.codes, &d.validity, d.len_val, d.nulls, d_len,
		match_bits, match_cnt, single_code)
}

// compact_codes compacts d according to sel directly on dictionary codes without decoding.
pub fn (d &IntDictionary) compact_codes(sel &Selection) !IntDictionary {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized int dictionary')
	}
	if sel == unsafe { nil } || !sel.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized selection')
	}
	if sel.source_row_count() != d.len_val {
		return errors.new_literal(err_length_mismatch, .invalid_input, 'selection source_row_count does not match dictionary length')
	}
	out_n := sel.len()
	mut dict_copy := clone_i64_column_exact(&d.dict)!
	code_cap := if out_n > 0 { out_n } else { 1 }
	mut out_codes := memory.aligned[i32](code_cap, arrow_alignment) or {
		dict_copy.destroy()
		return map_mem_err(err)
	}
	vbytes := bitmap_byte_len(out_n)
	mut out_validity := memory.aligned[u8](vbytes, arrow_alignment) or {
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	src_caddr := d.codes.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	src_vaddr := d.validity.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	dst_caddr := out_codes.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	dst_vaddr := out_validity.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	src_cptr := unsafe { &i32(voidptr(src_caddr)) }
	src_vptr := unsafe { &u8(voidptr(src_vaddr)) }
	mut dst_cptr := unsafe { &i32(voidptr(dst_caddr)) }
	dst_vptr := unsafe { &u8(voidptr(dst_vaddr)) }
	mut nulls := 0
	for i := 0; i < out_n; i++ {
		r := sel.at(i) or {
			out_validity.destroy()
			out_codes.destroy()
			dict_copy.destroy()
			return err
		}
		if !bitmap_is_valid(src_vptr, r) {
			bitmap_clear_valid(dst_vptr, i)
			nulls++
		} else {
			unsafe {
				dst_cptr[i] = src_cptr[r]
			}
			bitmap_set_valid(dst_vptr, i)
		}
	}
	return IntDictionary{
		dict:        dict_copy
		codes:       out_codes
		validity:    out_validity
		len_val:     out_n
		nulls:       nulls
		initialized: true
	}
}

// build_i64_dict_remap builds a code translation table from src's dictionary to dst's dictionary
// in O(src.dict_len() + dst.dict_len()) without touching row codes. Unmatched entries map to -1.
pub fn build_i64_dict_remap(src &IntDictionary, dst &IntDictionary, seed hash.HashSeed) !DictRemap {
	if src == unsafe { nil } || !src.initialized || dst == unsafe { nil } || !dst.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized int dictionary')
	}
	src_d := src.dict.len()
	dst_d := dst.dict.len()
	src_fp := i64_vocab_fingerprint(&src.dict)
	dst_fp := i64_vocab_fingerprint(&dst.dict)
	if src_d == 0 {
		return DictRemap{
			mapping:     memory.Buffer[i32]{}
			len_val:     0
			dst_len:     dst_d
			vocab_kind:  .vocab_i64
			src_fp:      src_fp
			dst_fp:      dst_fp
			initialized: true
		}
	}
	mut mapping := memory.buffer[i32](src_d) or { return map_mem_err(err) }
	mapping.fill(-1) or {
		mapping.destroy()
		return map_mem_err(err)
	}
	if dst_d == 0 {
		return DictRemap{
			mapping:     mapping
			len_val:     src_d
			dst_len:     0
			vocab_kind:  .vocab_i64
			src_fp:      src_fp
			dst_fp:      dst_fp
			initialized: true
		}
	}
	hb := hash.new_hash_builder(seed)
	cap_pow2 := next_pow2_at_least(dst_d * 2)
	mut buckets := memory.buffer[i32](cap_pow2) or {
		mapping.destroy()
		return map_mem_err(err)
	}
	buckets.fill(-1) or {
		buckets.destroy()
		mapping.destroy()
		return map_mem_err(err)
	}
	baddr := buckets.address() or {
		buckets.destroy()
		mapping.destroy()
		return map_mem_err(err)
	}
	maddr := mapping.address() or {
		buckets.destroy()
		mapping.destroy()
		return map_mem_err(err)
	}
	mut bptr := unsafe { &i32(voidptr(baddr)) }
	mut mptr := unsafe { &i32(voidptr(maddr)) }
	mask := u64(cap_pow2 - 1)
	for dc := 0; dc < dst_d; dc++ {
		v, _ := dst.dict.at(dc) or {
			buckets.destroy()
			mapping.destroy()
			return err
		}
		h := hb.hash_i64(v)
		mut slot := int(h & mask)
		for _ in 0 .. cap_pow2 {
			cand := unsafe { bptr[slot] }
			if cand < 0 {
				unsafe {
					bptr[slot] = i32(dc)
				}
				break
			}
			ex, _ := dst.dict.at(int(cand)) or {
				buckets.destroy()
				mapping.destroy()
				return err
			}
			if ex == v {
				break
			}
			slot = int(u64(slot + 1) & mask)
		}
	}
	for sc := 0; sc < src_d; sc++ {
		v, _ := src.dict.at(sc) or {
			buckets.destroy()
			mapping.destroy()
			return err
		}
		h := hb.hash_i64(v)
		mut slot := int(h & mask)
		for _ in 0 .. cap_pow2 {
			cand := unsafe { bptr[slot] }
			if cand < 0 {
				break
			}
			ex, _ := dst.dict.at(int(cand)) or {
				buckets.destroy()
				mapping.destroy()
				return err
			}
			if ex == v {
				unsafe {
					mptr[sc] = cand
				}
				break
			}
			slot = int(u64(slot + 1) & mask)
		}
	}
	buckets.destroy()
	return DictRemap{
		mapping:     mapping
		len_val:     src_d
		dst_len:     dst_d
		vocab_kind:  .vocab_i64
		src_fp:      src_fp
		dst_fp:      dst_fp
		initialized: true
	}
}

// apply_remap rewrites d's codes to target_dict's vocabulary using remap without decoding.
// Fails closed with err_invalid_dictionary if remap does not match d/target_dict vocabularies
// or if any valid row maps to an absent or out-of-range code.
pub fn (d &IntDictionary) apply_remap(target_dict &IntDictionary, remap &DictRemap) !IntDictionary {
	if !d.initialized || target_dict == unsafe { nil } || !target_dict.initialized
		|| remap == unsafe { nil } || !remap.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized dictionary or remap')
	}
	if remap.vocab_kind != .vocab_i64 {
		return errors.new_literal(err_invalid_dictionary, .invalid_input, 'remap vocabulary kind mismatch')
	}
	if remap.len_val != d.dict.len() {
		return errors.new_literal(err_length_mismatch, .invalid_input, 'remap length does not match source dictionary size')
	}
	if remap.dst_len != target_dict.dict.len()
		|| remap.src_fp != i64_vocab_fingerprint(&d.dict)
		|| remap.dst_fp != i64_vocab_fingerprint(&target_dict.dict) {
		return errors.new_literal(err_invalid_dictionary, .invalid_input, 'remap does not match source or target dictionary vocabulary')
	}
	n := d.len_val
	dst_d := target_dict.dict.len()
	mut dict_copy := clone_i64_column_exact(&target_dict.dict)!
	code_cap := if n > 0 { n } else { 1 }
	mut out_codes := memory.aligned[i32](code_cap, arrow_alignment) or {
		dict_copy.destroy()
		return map_mem_err(err)
	}
	vbytes := bitmap_byte_len(n)
	mut out_validity := memory.aligned[u8](vbytes, arrow_alignment) or {
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	src_caddr := d.codes.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	src_vaddr := d.validity.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	dst_caddr := out_codes.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	dst_vaddr := out_validity.address() or {
		out_validity.destroy()
		out_codes.destroy()
		dict_copy.destroy()
		return map_mem_err(err)
	}
	src_cptr := unsafe { &i32(voidptr(src_caddr)) }
	src_vptr := unsafe { &u8(voidptr(src_vaddr)) }
	mut dst_cptr := unsafe { &i32(voidptr(dst_caddr)) }
	dst_vptr := unsafe { &u8(voidptr(dst_vaddr)) }
	if vbytes > 0 {
		unsafe {
			vmemcpy(dst_vptr, src_vptr, vbytes)
		}
	}
	if n > 0 && d.nulls < n {
		raddr := remap.mapping.address() or {
			out_validity.destroy()
			out_codes.destroy()
			dict_copy.destroy()
			return map_mem_err(err)
		}
		rptr := unsafe { &i32(voidptr(raddr)) }
		for r := 0; r < n; r++ {
			if !bitmap_is_valid(src_vptr, r) {
				continue
			}
			oc := int(unsafe { src_cptr[r] })
			if oc < 0 || oc >= remap.len_val {
				out_validity.destroy()
				out_codes.destroy()
				dict_copy.destroy()
				return errors.new_literal(err_invalid_dictionary, .invalid_input, 'source code out of bounds')
			}
			nc := unsafe { rptr[oc] }
			if nc < 0 || int(nc) >= dst_d {
				out_validity.destroy()
				out_codes.destroy()
				dict_copy.destroy()
				return errors.new_literal(err_invalid_dictionary, .invalid_input, 'unmapped or out-of-bounds target code')
			}
			unsafe {
				dst_cptr[r] = nc
			}
		}
	}
	return IntDictionary{
		dict:        dict_copy
		codes:       out_codes
		validity:    out_validity
		len_val:     n
		nulls:       d.nulls
		initialized: true
	}
}

fn insert_i64_dict_into_unified(src &Column[i64], hb hash.HashBuilder, mut unified Column[i64], mut buckets memory.Buffer[i32], mut remap []i32) !int {
	cap_pow2 := buckets.len()
	baddr := buckets.address() or { return map_mem_err(err) }
	mut bptr := unsafe { &i32(voidptr(baddr)) }
	mask := u64(cap_pow2 - 1)
	mut is_identity := 1
	for sc := 0; sc < src.len(); sc++ {
		v, _ := src.at(sc)!
		h := hb.hash_i64(v)
		mut slot := int(h & mask)
		mut new_code := i32(-1)
		for _ in 0 .. cap_pow2 {
			cand := unsafe { bptr[slot] }
			if cand < 0 {
				unified.append(v)!
				new_code = i32(unified.len() - 1)
				unsafe {
					bptr[slot] = new_code
				}
				break
			}
			ex, _ := unified.at(int(cand))!
			if ex == v {
				new_code = cand
				break
			}
			slot = int(u64(slot + 1) & mask)
		}
		if new_code < 0 {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'unified dictionary hash table full')
		}
		remap[sc] = new_code
		if int(new_code) != sc {
			is_identity = 0
		}
	}
	return is_identity
}

// merge_i64_dictionaries concatenates a and b by unifying their dictionaries in
// O(a.dict_len() + b.dict_len()) and remapping codes without decoding every row.
pub fn merge_i64_dictionaries(a &IntDictionary, b &IntDictionary, cfg DictConfig) !IntDictionary {
	cfg.validate()!
	if a == unsafe { nil } || !a.initialized || b == unsafe { nil } || !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized int dictionary')
	}
	if a.len_val > max_int - b.len_val {
		return errors.new_literal(err_overflow, .invalid_input, 'merged dictionary row count overflow')
	}
	total_rows := a.len_val + b.len_val
	if total_rows > cfg.max_rows {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged rows exceed DictConfig.max_rows')
	}

	mut unified := new_column[i64](ColumnConfig{
		max_rows:   cfg.max_entries
		nan_policy: .allow_nan
		nullable:   false
	})!
	cap_pow2 := next_pow2_at_least(cfg.max_entries * 2)
	mut buckets := memory.buffer[i32](cap_pow2) or {
		unified.destroy()
		return map_mem_err(err)
	}
	buckets.fill(-1) or {
		buckets.destroy()
		unified.destroy()
		return map_mem_err(err)
	}
	a_d := a.dict.len()
	b_d := b.dict.len()
	mut a_remap := []i32{len: a_d, cap: a_d}
	mut b_remap := []i32{len: b_d, cap: b_d}

	hb := hash.new_hash_builder(cfg.seed)
	a_ident := insert_i64_dict_into_unified(&a.dict, hb, mut unified, mut buckets, mut
		a_remap) or {
		buckets.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return err
	}
	_ = insert_i64_dict_into_unified(&b.dict, hb, mut unified, mut buckets, mut b_remap) or {
		buckets.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return err
	}
	buckets.destroy()

	code_cap := if total_rows > 0 { total_rows } else { 1 }
	mut out_codes := memory.aligned[i32](code_cap, arrow_alignment) or {
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}
	vbytes := bitmap_byte_len(total_rows)
	mut out_validity := memory.aligned[u8](vbytes, arrow_alignment) or {
		out_codes.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}

	a_caddr := a.codes.address() or {
		out_validity.destroy()
		out_codes.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}
	a_vaddr := a.validity.address() or {
		out_validity.destroy()
		out_codes.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}
	b_caddr := b.codes.address() or {
		out_validity.destroy()
		out_codes.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}
	b_vaddr := b.validity.address() or {
		out_validity.destroy()
		out_codes.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}
	dst_caddr := out_codes.address() or {
		out_validity.destroy()
		out_codes.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}
	dst_vaddr := out_validity.address() or {
		out_validity.destroy()
		out_codes.destroy()
		if a_remap.cap > 0 {
			unsafe { a_remap.free() }
		}
		if b_remap.cap > 0 {
			unsafe { b_remap.free() }
		}
		unified.destroy()
		return map_mem_err(err)
	}

	a_cptr := unsafe { &i32(voidptr(a_caddr)) }
	a_vptr := unsafe { &u8(voidptr(a_vaddr)) }
	b_cptr := unsafe { &i32(voidptr(b_caddr)) }
	b_vptr := unsafe { &u8(voidptr(b_vaddr)) }
	mut dst_cptr := unsafe { &i32(voidptr(dst_caddr)) }
	dst_vptr := unsafe { &u8(voidptr(dst_vaddr)) }

	if a.len_val > 0 {
		a_vbytes := bitmap_byte_len(a.len_val)
		if a_vbytes > 0 {
			unsafe {
				vmemcpy(dst_vptr, a_vptr, a_vbytes)
			}
		}
		if a_ident != 0 {
			unsafe {
				vmemcpy(dst_cptr, a_cptr, a.len_val * int(sizeof(i32)))
			}
		} else {
			for r := 0; r < a.len_val; r++ {
				if bitmap_is_valid(a_vptr, r) {
					unsafe {
						dst_cptr[r] = a_remap[int(a_cptr[r])]
					}
				}
			}
		}
	}
	base := a.len_val
	if b.nulls == 0 {
		for r := 0; r < b.len_val; r++ {
			unsafe {
				dst_cptr[base + r] = b_remap[int(b_cptr[r])]
			}
			bitmap_set_valid(dst_vptr, base + r)
		}
	} else {
		for r := 0; r < b.len_val; r++ {
			if !bitmap_is_valid(b_vptr, r) {
				bitmap_clear_valid(dst_vptr, base + r)
			} else {
				unsafe {
					dst_cptr[base + r] = b_remap[int(b_cptr[r])]
				}
				bitmap_set_valid(dst_vptr, base + r)
			}
		}
	}
	if a_remap.cap > 0 {
		unsafe { a_remap.free() }
	}
	if b_remap.cap > 0 {
		unsafe { b_remap.free() }
	}

	return IntDictionary{
		dict:        unified
		codes:       out_codes
		validity:    out_validity
		len_val:     total_rows
		nulls:       a.nulls + b.nulls
		initialized: true
	}
}
