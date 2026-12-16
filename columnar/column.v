module columnar

import base.errors
import base.resources
import codec.schema
import collections.bitset
import kernels.bytes
import math
import memory

// Column[T] is a single-owner 64-byte-aligned numeric column with an Arrow LSB validity bitmap.
// Supported T: i8, i16, i32, i64, u8, u16, u32, u64, f32, f64.
// Call destroy() idempotently under -gc none.
pub struct Column[T] {
mut:
	data        memory.AlignedBuffer[T]
	validity    memory.AlignedBuffer[u8]
	len_val     int
	cap_val     int
	nulls       int
	nan_policy  NaNPolicy
	nullable    bool
	initialized bool
	has_lease   bool
	lease       resources.Lease
}

// ColumnView[T] is a non-owning read-only typed view over a numeric column.
// Valid only while its owning Column[T] or Batch lives; has no destroy() method.
pub struct ColumnView[T] {
	data_ptr   &T  = unsafe { nil }
	valid_ptr  &u8 = unsafe { nil }
	row_offset int
	row_count  int
	nulls      int
	align_val  u64
	valid      bool
}

fn field_kind_for[T]() !schema.FieldKind {
	$if T is i8 {
		return .i8_t
	} $else $if T is i16 {
		return .i16_t
	} $else $if T is i32 {
		return .i32_t
	} $else $if T is i64 {
		return .i64_t
	} $else $if T is u8 {
		return .u8_t
	} $else $if T is u16 {
		return .u16_t
	} $else $if T is u32 {
		return .u32_t
	} $else $if T is u64 {
		return .u64_t
	} $else $if T is f32 {
		return .f32_t
	} $else $if T is f64 {
		return .f64_t
	} $else {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported column element type')
	}
}

fn is_valid_float_for_policy[T](val T, policy NaNPolicy) bool {
	if policy == .allow_nan {
		return true
	}
	$if T is f32 {
		return math.is_finite(f64(val))
	} $else $if T is f64 {
		return math.is_finite(val)
	} $else {
		return true
	}
}

@[inline]
fn bitmap_byte_len(rows int) int {
	if rows <= 0 {
		return 1
	}
	return (rows - 1) / 8 + 1
}

@[inline]
fn bitmap_is_valid(valid_ptr &u8, bit_index int) bool {
	if valid_ptr == unsafe { nil } {
		return true
	}
	b := unsafe { valid_ptr[bit_index >> 3] }
	return ((b >> u8(bit_index & 7)) & 1) != 0
}

@[inline]
fn bitmap_set_valid(valid_ptr &u8, bit_index int) {
	if valid_ptr != unsafe { nil } {
		unsafe {
			valid_ptr[bit_index >> 3] |= u8(1) << u8(bit_index & 7)
		}
	}
}

@[inline]
fn bitmap_clear_valid(valid_ptr &u8, bit_index int) {
	if valid_ptr != unsafe { nil } {
		unsafe {
			valid_ptr[bit_index >> 3] &= ~(u8(1) << u8(bit_index & 7))
		}
	}
}

fn read_bitmap_word_u64(ptr &u8, bit_offset int, total_bits int, word_idx int) u64 {
	if word_idx < 0 {
		return u64(0)
	}
	start := word_idx * 64
	if start >= total_bits {
		return u64(0)
	}
	rem := total_bits - start
	count := if rem < 64 { rem } else { 64 }
	tail_mask := if count == 64 { max_u64 } else { (u64(1) << u64(count)) - u64(1) }
	if ptr == unsafe { nil } {
		return tail_mask
	}
	abs_bit := bit_offset + start
	byte_idx := abs_bit >> 3
	bit_shift := abs_bit & 7
	nbytes := (bit_shift + count + 7) >> 3
	$if little_endian {
		if bit_shift == 0 && nbytes == 8 {
			mut w := u64(0)
			unsafe {
				vmemcpy(&w, voidptr(u64(ptr) + u64(byte_idx)), 8)
			}
			return w & tail_mask
		}
	}
	mut lo := u64(0)
	lo_bytes := if nbytes < 8 { nbytes } else { 8 }
	for i := 0; i < lo_bytes; i++ {
		lo |= u64(unsafe { ptr[byte_idx + i] }) << u64(i * 8)
	}
	mut res := lo >> u64(bit_shift)
	if nbytes == 9 {
		hi := u64(unsafe { ptr[byte_idx + 8] })
		res |= hi << u64(64 - bit_shift)
	}
	return res & tail_mask
}

fn count_nulls_in_range(valid_ptr &u8, bit_offset int, count int) int {
	if valid_ptr == unsafe { nil } || count <= 0 {
		return 0
	}
	mut nulls := 0
	for i := 0; i < count; i++ {
		if !bitmap_is_valid(valid_ptr, bit_offset + i) {
			nulls++
		}
	}
	return nulls
}

fn build_validity_bitset(valid_ptr &u8, bit_offset int, count int) !bitset.BitSet {
	if count <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'cannot build bitset for empty column')
	}
	mut bs := bitset.new_bit_set(count) or {
		errors.destroy_error(err)
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'bitset allocation failed')
	}
	mut ok := false
	defer {
		if !ok {
			bs.destroy()
		}
	}
	for i := 0; i < count; i++ {
		if bitmap_is_valid(valid_ptr, bit_offset + i) {
			bs.set(i) or {
				errors.destroy_error(err)
				return errors.new_literal(err_out_of_bounds, .invalid_input, 'bitset index out of bounds')
			}
		}
	}
	ok = true
	return bs
}

fn compute_gcd_u64(a u64, b u64) u64 {
	mut x := a
	mut y := b
	for y != 0 {
		r := x % y
		x = y
		y = r
	}
	return x
}

fn shifted_alignment_for(base_align u64, byte_offset u64, min_align u64) u64 {
	if byte_offset == 0 {
		return base_align
	}
	g := compute_gcd_u64(base_align, byte_offset)
	return if g < min_align { min_align } else { g }
}

fn map_mem_err(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	if code == resources.err_limit_exceeded || code == resources.err_closed || code == memory.err_allocation_failed {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'memory or budget limit exceeded')
	}
	if code == memory.err_overflow {
		return errors.new_literal(err_overflow, .invalid_input, 'allocation size overflow')
	}
	return errors.new_literal(err_invalid_config, .invalid_input, 'buffer allocation failed')
}

// new_column constructs an empty Column[T] with explicit bounds and NaNPolicy.
pub fn new_column[T](cfg ColumnConfig) !Column[T] {
	cfg.validate()!
	_ = field_kind_for[T]()!
	mut data := memory.aligned[T](cfg.max_rows, arrow_alignment) or { return map_mem_err(err) }
	mut ok := false
	defer {
		if !ok {
			data.destroy()
		}
	}
	vbytes := bitmap_byte_len(cfg.max_rows)
	mut validity := memory.aligned[u8](vbytes, arrow_alignment) or { return map_mem_err(err) }
	ok = true
	return Column[T]{
		data:        data
		validity:    validity
		len_val:     0
		cap_val:     cfg.max_rows
		nulls:       0
		nan_policy:  cfg.nan_policy
		nullable:    cfg.nullable
		initialized: true
	}
}

// new_column_with_budget constructs a Column[T] reserving its buffers from budget.
pub fn new_column_with_budget[T](cfg ColumnConfig, mut budget resources.Budget) !Column[T] {
	cfg.validate()!
	_ = field_kind_for[T]()!
	data_payload := memory.checked_mul_u64(u64(cfg.max_rows), u64(sizeof(T))) or {
		return map_mem_err(err)
	}
	data_alloc := memory.checked_add_u64(data_payload, arrow_alignment - 1) or {
		return map_mem_err(err)
	}
	vbytes := bitmap_byte_len(cfg.max_rows)
	valid_alloc := memory.checked_add_u64(u64(vbytes), arrow_alignment - 1) or {
		return map_mem_err(err)
	}
	total_bytes := memory.checked_add_u64(data_alloc, valid_alloc) or {
		return map_mem_err(err)
	}
	mut lease := budget.acquire(total_bytes) or { return map_mem_err(err) }
	mut ok := false
	defer {
		if !ok {
			lease.close()
		}
	}
	mut data := memory.aligned[T](cfg.max_rows, arrow_alignment) or { return map_mem_err(err) }
	defer {
		if !ok {
			data.destroy()
		}
	}
	mut validity := memory.aligned[u8](vbytes, arrow_alignment) or { return map_mem_err(err) }
	ok = true
	return Column[T]{
		data:        data
		validity:    validity
		len_val:     0
		cap_val:     cfg.max_rows
		nulls:       0
		nan_policy:  cfg.nan_policy
		nullable:    cfg.nullable
		initialized: true
		has_lease:   true
		lease:       lease
	}
}

// column_from_slice builds an all-valid Column[T] copied from values.
pub fn column_from_slice[T](values []T, nan_policy NaNPolicy) !Column[T] {
	if nan_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'nan_policy must not be unset')
	}
	_ = field_kind_for[T]()!
	if values.len == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'column_from_slice requires non-empty slice')
	}
	for v in values {
		if !is_valid_float_for_policy(v, nan_policy) {
			return errors.new_literal(err_non_finite, .invalid_input, 'non-finite float rejected by NaNPolicy.reject_nan')
		}
	}
	mut col := new_column[T](ColumnConfig{
		max_rows:   values.len
		nan_policy: nan_policy
		nullable:   false
	})!
	mut ok := false
	defer {
		if !ok {
			col.destroy()
		}
	}
	for v in values {
		col.append(v)!
	}
	ok = true
	return col
}

// append appends a valid value to c (error-atomic on full or rejected NaN/Inf).
pub fn (mut c Column[T]) append(val T) ! {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized column')
	}
	if !is_valid_float_for_policy(val, c.nan_policy) {
		return errors.new_literal(err_non_finite, .invalid_input, 'non-finite float rejected by NaNPolicy.reject_nan')
	}
	if c.len_val >= c.cap_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'column capacity exceeded')
	}
	c.data.set(c.len_val, val) or { return map_mem_err(err) }
	vaddr := c.validity.address() or { return map_mem_err(err) }
	bitmap_set_valid(unsafe { &u8(voidptr(vaddr)) }, c.len_val)
	c.len_val++
}

// append_null appends a NULL entry to c (fails with err_null_disallowed if !nullable).
pub fn (mut c Column[T]) append_null() ! {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized column')
	}
	if !c.nullable {
		return errors.new_literal(err_null_disallowed, .invalid_input, 'null value disallowed for non-nullable column')
	}
	if c.len_val >= c.cap_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'column capacity exceeded')
	}
	vaddr := c.validity.address() or { return map_mem_err(err) }
	bitmap_clear_valid(unsafe { &u8(voidptr(vaddr)) }, c.len_val)
	c.len_val++
	c.nulls++
}

// len returns the row count (0 if uninitialized).
pub fn (c &Column[T]) len() int {
	return if c.initialized { c.len_val } else { 0 }
}

// cap returns the maximum row capacity (0 if uninitialized).
pub fn (c &Column[T]) cap() int {
	return if c.initialized { c.cap_val } else { 0 }
}

// null_count returns the exact number of NULL rows.
pub fn (c &Column[T]) null_count() int {
	return if c.initialized { c.nulls } else { 0 }
}

// is_valid reports whether c is initialized and not destroyed.
pub fn (c &Column[T]) is_valid() bool {
	return c.initialized
}

// field_kind returns the codec.schema.FieldKind matching T.
pub fn (c &Column[T]) field_kind() schema.FieldKind {
	return field_kind_for[T]() or {
		errors.destroy_error(err)
		return .unset
	}
}

// is_null reports whether row index is NULL (checked bounds).
pub fn (c &Column[T]) is_null(index int) !bool {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized column')
	}
	if index < 0 || index >= c.len_val {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'column index out of bounds')
	}
	vaddr := c.validity.address() or { return map_mem_err(err) }
	return !bitmap_is_valid(unsafe { &u8(voidptr(vaddr)) }, index)
}

// at returns (value, true) if row index is valid (including valid NaN), or (T{}, false) if NULL.
pub fn (c &Column[T]) at(index int) !(T, bool) {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized column')
	}
	if index < 0 || index >= c.len_val {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'column index out of bounds')
	}
	vaddr := c.validity.address() or { return map_mem_err(err) }
	if !bitmap_is_valid(unsafe { &u8(voidptr(vaddr)) }, index) {
		return T(0), false
	}
	val := c.data.at(index) or { return map_mem_err(err) }
	return val, true
}

// value returns some(val) if row index is in bounds and valid (including valid NaN), else none.
pub fn (c &Column[T]) value(index int) ?T {
	if !c.initialized || index < 0 || index >= c.len_val {
		return none
	}
	vaddr := c.validity.address() or {
		errors.destroy_error(err)
		return none
	}
	if !bitmap_is_valid(unsafe { &u8(voidptr(vaddr)) }, index) {
		return none
	}
	val := c.data.at(index) or {
		errors.destroy_error(err)
		return none
	}
	return val
}

// as_view returns a non-owning ColumnView[T] over active rows [0..len).
pub fn (c &Column[T]) as_view() !ColumnView[T] {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized column')
	}
	daddr := c.data.address() or { return map_mem_err(err) }
	vaddr := c.validity.address() or { return map_mem_err(err) }
	return ColumnView[T]{
		data_ptr:   if c.len_val > 0 { unsafe { &T(voidptr(daddr)) } } else { unsafe { nil } }
		valid_ptr:  unsafe { &u8(voidptr(vaddr)) }
		row_offset: 0
		row_count:  c.len_val
		nulls:      c.nulls
		align_val:  arrow_alignment
		valid:      true
	}
}

// validity_bitset returns an owned collections.bitset.BitSet of valid row bits.
pub fn (c &Column[T]) validity_bitset() !bitset.BitSet {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized column')
	}
	vaddr := c.validity.address() or { return map_mem_err(err) }
	return build_validity_bitset(unsafe { &u8(voidptr(vaddr)) }, 0, c.len_val)
}

// clone creates an independent owned copy of c.
pub fn (c &Column[T]) clone() !Column[T] {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized column')
	}
	mut out := new_column[T](ColumnConfig{
		max_rows:   c.cap_val
		nan_policy: c.nan_policy
		nullable:   c.nullable
	})!
	mut ok := false
	defer {
		if !ok {
			out.destroy()
		}
	}
	if c.len_val > 0 {
		src_d := c.data.address() or { return map_mem_err(err) }
		dst_d := out.data.address() or { return map_mem_err(err) }
		src_v := c.validity.address() or { return map_mem_err(err) }
		dst_v := out.validity.address() or { return map_mem_err(err) }
		unsafe {
			vmemcpy(voidptr(dst_d), voidptr(src_d), c.len_val * int(sizeof(T)))
			vmemcpy(voidptr(dst_v), voidptr(src_v), bitmap_byte_len(c.len_val))
		}
	}
	out.len_val = c.len_val
	out.nulls = c.nulls
	ok = true
	return out
}

// destroy releases all backing buffers idempotently under -gc none.
pub fn (mut c Column[T]) destroy() {
	c.data.destroy()
	c.validity.destroy()
	if c.has_lease {
		c.lease.close()
		c.has_lease = false
	}
	c.len_val = 0
	c.cap_val = 0
	c.nulls = 0
	c.initialized = false
}

// len returns the row count of v (0 if invalid).
pub fn (v ColumnView[T]) len() int {
	return if v.valid { v.row_count } else { 0 }
}

// null_count returns the exact NULL count in v.
pub fn (v ColumnView[T]) null_count() int {
	return if v.valid { v.nulls } else { 0 }
}

// is_valid reports whether v was constructed from a valid column.
// Does not dynamically track owner teardown; caller must ensure owner outlives v.
pub fn (v ColumnView[T]) is_valid() bool {
	return v.valid
}

// alignment returns the guaranteed base alignment in bytes.
pub fn (v ColumnView[T]) alignment() u64 {
	return if v.valid { v.align_val } else { 0 }
}

// is_null reports whether row index is NULL (checked bounds).
pub fn (v ColumnView[T]) is_null(index int) !bool {
	if !v.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized column view')
	}
	if index < 0 || index >= v.row_count {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'column view index out of bounds')
	}
	return !bitmap_is_valid(v.valid_ptr, v.row_offset + index)
}

// at returns (value, true) if row index is valid (including valid NaN), or (T{}, false) if NULL.
pub fn (v ColumnView[T]) at(index int) !(T, bool) {
	if !v.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized column view')
	}
	if index < 0 || index >= v.row_count {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'column view index out of bounds')
	}
	if !bitmap_is_valid(v.valid_ptr, v.row_offset + index) {
		return T(0), false
	}
	return unsafe { v.data_ptr[index] }, true
}

// value returns some(val) if row index is in bounds and valid, else none.
pub fn (v ColumnView[T]) value(index int) ?T {
	if !v.valid || index < 0 || index >= v.row_count {
		return none
	}
	if !bitmap_is_valid(v.valid_ptr, v.row_offset + index) {
		return none
	}
	return unsafe { v.data_ptr[index] }
}

// values_view returns a non-owning memory.View[T] over raw values.
pub fn (v ColumnView[T]) values_view() !memory.View[T] {
	if !v.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized column view')
	}
	return unsafe {
		memory.unsafe_view_from_ptr[T](voidptr(v.data_ptr), v.row_count, v.align_val) or {
			return map_mem_err(err)
		}
	}
}

// validity_bitset returns an owned collections.bitset.BitSet of valid row bits.
pub fn (v ColumnView[T]) validity_bitset() !bitset.BitSet {
	if !v.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized column view')
	}
	return build_validity_bitset(v.valid_ptr, v.row_offset, v.row_count)
}

// validity_word returns 64 LSB-first validity bits starting at row word_idx * 64
// (0-padded past row_count, 0 heap allocations).
pub fn (v ColumnView[T]) validity_word(word_idx int) u64 {
	if !v.valid {
		return u64(0)
	}
	return read_bitmap_word_u64(v.valid_ptr, v.row_offset, v.row_count, word_idx)
}

// BoolColumn is a 64-byte-aligned bit-packed Arrow "b" boolean column.
// Single owner; call destroy() idempotently under -gc none.
pub struct BoolColumn {
mut:
	bits        memory.AlignedBuffer[u8]
	validity    memory.AlignedBuffer[u8]
	len_val     int
	cap_val     int
	nulls       int
	nullable    bool
	initialized bool
}

// BoolColumnView is a non-owning read-only view over a bit-packed boolean column.
pub struct BoolColumnView {
	bits_ptr   &u8 = unsafe { nil }
	valid_ptr  &u8 = unsafe { nil }
	row_offset int
	row_count  int
	nulls      int
	valid      bool
}

// new_bool_column constructs an empty BoolColumn.
pub fn new_bool_column(cfg ColumnConfig) !BoolColumn {
	cfg.validate()!
	bbytes := bitmap_byte_len(cfg.max_rows)
	mut bits := memory.aligned[u8](bbytes, arrow_alignment) or { return map_mem_err(err) }
	mut ok := false
	defer {
		if !ok {
			bits.destroy()
		}
	}
	mut validity := memory.aligned[u8](bbytes, arrow_alignment) or { return map_mem_err(err) }
	ok = true
	return BoolColumn{
		bits:        bits
		validity:    validity
		len_val:     0
		cap_val:     cfg.max_rows
		nulls:       0
		nullable:    cfg.nullable
		initialized: true
	}
}

// append appends a boolean value to c (error-atomic on full).
pub fn (mut c BoolColumn) append(val bool) ! {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bool column')
	}
	if c.len_val >= c.cap_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'bool column capacity exceeded')
	}
	baddr := c.bits.address() or { return map_mem_err(err) }
	vaddr := c.validity.address() or { return map_mem_err(err) }
	if val {
		bitmap_set_valid(unsafe { &u8(voidptr(baddr)) }, c.len_val)
	} else {
		bitmap_clear_valid(unsafe { &u8(voidptr(baddr)) }, c.len_val)
	}
	bitmap_set_valid(unsafe { &u8(voidptr(vaddr)) }, c.len_val)
	c.len_val++
}

// append_null appends a NULL entry to c (fails with err_null_disallowed if !nullable).
pub fn (mut c BoolColumn) append_null() ! {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bool column')
	}
	if !c.nullable {
		return errors.new_literal(err_null_disallowed, .invalid_input, 'null value disallowed for non-nullable bool column')
	}
	if c.len_val >= c.cap_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'bool column capacity exceeded')
	}
	baddr := c.bits.address() or { return map_mem_err(err) }
	vaddr := c.validity.address() or { return map_mem_err(err) }
	bitmap_clear_valid(unsafe { &u8(voidptr(baddr)) }, c.len_val)
	bitmap_clear_valid(unsafe { &u8(voidptr(vaddr)) }, c.len_val)
	c.len_val++
	c.nulls++
}

// len returns the row count of c (0 if uninitialized).
pub fn (c &BoolColumn) len() int {
	return if c.initialized { c.len_val } else { 0 }
}

// cap returns the maximum row capacity of c (0 if uninitialized).
pub fn (c &BoolColumn) cap() int {
	return if c.initialized { c.cap_val } else { 0 }
}

// null_count returns the exact NULL count in c.
pub fn (c &BoolColumn) null_count() int {
	return if c.initialized { c.nulls } else { 0 }
}

// is_valid reports whether c is initialized and not destroyed.
pub fn (c &BoolColumn) is_valid() bool {
	return c.initialized
}

// is_null reports whether row index is NULL (checked bounds).
pub fn (c &BoolColumn) is_null(index int) !bool {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bool column')
	}
	if index < 0 || index >= c.len_val {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'bool column index out of bounds')
	}
	vaddr := c.validity.address() or { return map_mem_err(err) }
	return !bitmap_is_valid(unsafe { &u8(voidptr(vaddr)) }, index)
}

// at returns (value, true) if row index is valid, or (false, false) if NULL.
pub fn (c &BoolColumn) at(index int) !(bool, bool) {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bool column')
	}
	if index < 0 || index >= c.len_val {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'bool column index out of bounds')
	}
	vaddr := c.validity.address() or { return map_mem_err(err) }
	if !bitmap_is_valid(unsafe { &u8(voidptr(vaddr)) }, index) {
		return false, false
	}
	baddr := c.bits.address() or { return map_mem_err(err) }
	return bitmap_is_valid(unsafe { &u8(voidptr(baddr)) }, index), true
}

// value returns some(val) if row index is in bounds and valid, else none.
pub fn (c &BoolColumn) value(index int) ?bool {
	if !c.initialized || index < 0 || index >= c.len_val {
		return none
	}
	vaddr := c.validity.address() or {
		errors.destroy_error(err)
		return none
	}
	if !bitmap_is_valid(unsafe { &u8(voidptr(vaddr)) }, index) {
		return none
	}
	baddr := c.bits.address() or {
		errors.destroy_error(err)
		return none
	}
	return bitmap_is_valid(unsafe { &u8(voidptr(baddr)) }, index)
}

// as_view returns a non-owning BoolColumnView over active rows.
pub fn (c &BoolColumn) as_view() !BoolColumnView {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bool column')
	}
	baddr := c.bits.address() or { return map_mem_err(err) }
	vaddr := c.validity.address() or { return map_mem_err(err) }
	return BoolColumnView{
		bits_ptr:   unsafe { &u8(voidptr(baddr)) }
		valid_ptr:  unsafe { &u8(voidptr(vaddr)) }
		row_offset: 0
		row_count:  c.len_val
		nulls:      c.nulls
		valid:      true
	}
}

// validity_bitset returns an owned collections.bitset.BitSet of valid row bits.
pub fn (c &BoolColumn) validity_bitset() !bitset.BitSet {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bool column')
	}
	vaddr := c.validity.address() or { return map_mem_err(err) }
	return build_validity_bitset(unsafe { &u8(voidptr(vaddr)) }, 0, c.len_val)
}

// clone creates an independent owned copy of c.
pub fn (c &BoolColumn) clone() !BoolColumn {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bool column')
	}
	mut out := new_bool_column(ColumnConfig{
		max_rows:   c.cap_val
		nan_policy: .allow_nan
		nullable:   c.nullable
	})!
	mut ok := false
	defer {
		if !ok {
			out.destroy()
		}
	}
	if c.len_val > 0 {
		src_b := c.bits.address() or { return map_mem_err(err) }
		dst_b := out.bits.address() or { return map_mem_err(err) }
		src_v := c.validity.address() or { return map_mem_err(err) }
		dst_v := out.validity.address() or { return map_mem_err(err) }
		nbytes := bitmap_byte_len(c.len_val)
		unsafe {
			vmemcpy(voidptr(dst_b), voidptr(src_b), nbytes)
			vmemcpy(voidptr(dst_v), voidptr(src_v), nbytes)
		}
	}
	out.len_val = c.len_val
	out.nulls = c.nulls
	ok = true
	return out
}

// destroy releases all backing buffers idempotently under -gc none.
pub fn (mut c BoolColumn) destroy() {
	c.bits.destroy()
	c.validity.destroy()
	c.len_val = 0
	c.cap_val = 0
	c.nulls = 0
	c.initialized = false
}

// len returns the row count of v (0 if invalid).
pub fn (v BoolColumnView) len() int {
	return if v.valid { v.row_count } else { 0 }
}

// null_count returns the exact NULL count in v.
pub fn (v BoolColumnView) null_count() int {
	return if v.valid { v.nulls } else { 0 }
}

// is_valid reports whether v was constructed from a valid column.
pub fn (v BoolColumnView) is_valid() bool {
	return v.valid
}

// is_null reports whether row index is NULL (checked bounds).
pub fn (v BoolColumnView) is_null(index int) !bool {
	if !v.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bool column view')
	}
	if index < 0 || index >= v.row_count {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'bool column view index out of bounds')
	}
	return !bitmap_is_valid(v.valid_ptr, v.row_offset + index)
}

// at returns (value, true) if row index is valid, or (false, false) if NULL.
pub fn (v BoolColumnView) at(index int) !(bool, bool) {
	if !v.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bool column view')
	}
	if index < 0 || index >= v.row_count {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'bool column view index out of bounds')
	}
	if !bitmap_is_valid(v.valid_ptr, v.row_offset + index) {
		return false, false
	}
	return bitmap_is_valid(v.bits_ptr, v.row_offset + index), true
}

// value returns some(val) if row index is in bounds and valid, else none.
pub fn (v BoolColumnView) value(index int) ?bool {
	if !v.valid || index < 0 || index >= v.row_count {
		return none
	}
	if !bitmap_is_valid(v.valid_ptr, v.row_offset + index) {
		return none
	}
	return bitmap_is_valid(v.bits_ptr, v.row_offset + index)
}

// validity_bitset returns an owned collections.bitset.BitSet of valid row bits.
pub fn (v BoolColumnView) validity_bitset() !bitset.BitSet {
	if !v.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bool column view')
	}
	return build_validity_bitset(v.valid_ptr, v.row_offset, v.row_count)
}

// validity_word returns 64 LSB-first validity bits starting at row word_idx * 64.
pub fn (v BoolColumnView) validity_word(word_idx int) u64 {
	if !v.valid {
		return u64(0)
	}
	return read_bitmap_word_u64(v.valid_ptr, v.row_offset, v.row_count, word_idx)
}

// bits_word returns 64 LSB-first boolean value bits starting at row word_idx * 64.
pub fn (v BoolColumnView) bits_word(word_idx int) u64 {
	if !v.valid {
		return u64(0)
	}
	return read_bitmap_word_u64(v.bits_ptr, v.row_offset, v.row_count, word_idx)
}

// StringColumn is a 64-byte-aligned Arrow "u" UTF-8 string column strictly
// distinguishing NULL from empty string "". Call destroy() idempotently.
pub struct StringColumn {
mut:
	offsets     memory.AlignedBuffer[i32]
	data        memory.AlignedBuffer[u8]
	validity    memory.AlignedBuffer[u8]
	len_val     int
	cap_val     int
	data_len    int
	data_cap    int
	nulls       int
	nullable    bool
	initialized bool
}

// StringColumnView is a non-owning read-only view over a UTF-8 string column.
// Strings returned by at() and value() borrow backing memory (0 allocations).
pub struct StringColumnView {
	offsets_ptr &i32 = unsafe { nil }
	data_ptr    &u8  = unsafe { nil }
	valid_ptr   &u8  = unsafe { nil }
	row_offset  int
	row_count   int
	nulls       int
	valid       bool
}

// new_string_column constructs an empty StringColumn obeying cfg.validate_varwidth().
pub fn new_string_column(cfg ColumnConfig) !StringColumn {
	cfg.validate_varwidth()!
	if cfg.max_rows > max_i32 - 1 {
		return errors.new_literal(err_overflow, .invalid_input, 'string column max_rows overflow')
	}
	mut offsets := memory.aligned[i32](cfg.max_rows + 1, arrow_alignment) or {
		return map_mem_err(err)
	}
	mut ok := false
	defer {
		if !ok {
			offsets.destroy()
		}
	}
	mut data := memory.aligned[u8](int(cfg.max_data_bytes), arrow_alignment) or {
		return map_mem_err(err)
	}
	defer {
		if !ok {
			data.destroy()
		}
	}
	vbytes := bitmap_byte_len(cfg.max_rows)
	mut validity := memory.aligned[u8](vbytes, arrow_alignment) or { return map_mem_err(err) }
	ok = true
	return StringColumn{
		offsets:     offsets
		data:        data
		validity:    validity
		len_val:     0
		cap_val:     cfg.max_rows
		data_len:    0
		data_cap:    int(cfg.max_data_bytes)
		nulls:       0
		nullable:    cfg.nullable
		initialized: true
	}
}

// append appends a validated UTF-8 string to c (error-atomic on invalid UTF-8 or full).
pub fn (mut c StringColumn) append(val string) ! {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string column')
	}
	if val != '' {
		view := unsafe { val.str.vbytes(val.len) }
		bytes.validate_utf8(view) or {
			errors.destroy_error(err)
			return errors.new_literal(err_invalid_utf8, .invalid_input, 'invalid UTF-8 in string column')
		}
	}
	if c.len_val >= c.cap_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'string column row capacity exceeded')
	}
	if val.len > c.data_cap - c.data_len {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'string column data capacity exceeded')
	}
	if val != '' {
		daddr := c.data.address() or { return map_mem_err(err) }
		unsafe {
			vmemcpy(voidptr(daddr + u64(c.data_len)), val.str, val.len)
		}
	}
	new_end := c.data_len + val.len
	c.offsets.set(c.len_val + 1, i32(new_end)) or { return map_mem_err(err) }
	vaddr := c.validity.address() or { return map_mem_err(err) }
	bitmap_set_valid(unsafe { &u8(voidptr(vaddr)) }, c.len_val)
	c.data_len = new_end
	c.len_val++
}

// append_null appends a NULL entry to c (fails with err_null_disallowed if !nullable).
pub fn (mut c StringColumn) append_null() ! {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string column')
	}
	if !c.nullable {
		return errors.new_literal(err_null_disallowed, .invalid_input, 'null value disallowed for non-nullable string column')
	}
	if c.len_val >= c.cap_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'string column row capacity exceeded')
	}
	c.offsets.set(c.len_val + 1, i32(c.data_len)) or { return map_mem_err(err) }
	vaddr := c.validity.address() or { return map_mem_err(err) }
	bitmap_clear_valid(unsafe { &u8(voidptr(vaddr)) }, c.len_val)
	c.len_val++
	c.nulls++
}

// len returns the row count of c (0 if uninitialized).
pub fn (c &StringColumn) len() int {
	return if c.initialized { c.len_val } else { 0 }
}

// null_count returns the exact NULL count in c.
pub fn (c &StringColumn) null_count() int {
	return if c.initialized { c.nulls } else { 0 }
}

// data_bytes returns the total UTF-8 payload byte length stored in c.
pub fn (c &StringColumn) data_bytes() int {
	return if c.initialized { c.data_len } else { 0 }
}

// is_valid reports whether c is initialized and not destroyed.
pub fn (c &StringColumn) is_valid() bool {
	return c.initialized
}

// is_null reports whether row index is NULL (checked bounds).
pub fn (c &StringColumn) is_null(index int) !bool {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string column')
	}
	if index < 0 || index >= c.len_val {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'string column index out of bounds')
	}
	vaddr := c.validity.address() or { return map_mem_err(err) }
	return !bitmap_is_valid(unsafe { &u8(voidptr(vaddr)) }, index)
}

// at returns a read-only length-bounded TextSlice view (0 allocs) and valid flag.
pub fn (c &StringColumn) at(index int) !(TextSlice, bool) {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string column')
	}
	if index < 0 || index >= c.len_val {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'string column index out of bounds')
	}
	vaddr := c.validity.address() or { return map_mem_err(err) }
	if !bitmap_is_valid(unsafe { &u8(voidptr(vaddr)) }, index) {
		return TextSlice{}, false
	}
	start := c.offsets.at(index) or { return map_mem_err(err) }
	end := c.offsets.at(index + 1) or { return map_mem_err(err) }
	slen := int(end - start)
	daddr := c.data.address() or { return map_mem_err(err) }
	return TextSlice{
		ptr:      unsafe { &u8(voidptr(daddr + u64(start))) }
		byte_len: slen
		valid:    true
	}, true
}

// value returns some(TextSlice) if row index is in bounds and valid, else none.
pub fn (c &StringColumn) value(index int) ?TextSlice {
	if !c.initialized || index < 0 || index >= c.len_val {
		return none
	}
	vaddr := c.validity.address() or {
		errors.destroy_error(err)
		return none
	}
	if !bitmap_is_valid(unsafe { &u8(voidptr(vaddr)) }, index) {
		return none
	}
	start := c.offsets.at(index) or {
		errors.destroy_error(err)
		return none
	}
	end := c.offsets.at(index + 1) or {
		errors.destroy_error(err)
		return none
	}
	daddr := c.data.address() or {
		errors.destroy_error(err)
		return none
	}
	return TextSlice{
		ptr:      unsafe { &u8(voidptr(daddr + u64(start))) }
		byte_len: int(end - start)
		valid:    true
	}
}

// equals_at compares row index against target with 0 heap allocations (false if NULL).
pub fn (c &StringColumn) equals_at(index int, target string) !bool {
	ts, ok := c.at(index)!
	if !ok {
		return false
	}
	return ts.equals_str(target)
}

// clone_at allocates an owned NUL-terminated V string copy for row index.
pub fn (c &StringColumn) clone_at(index int) !(string, bool) {
	ts, ok := c.at(index)!
	if !ok {
		return '', false
	}
	s := ts.clone_string()!
	return s, true
}

// copy_at_into copies row index's UTF-8 bytes into dst without heap allocation.
pub fn (c &StringColumn) copy_at_into(index int, mut dst []u8) !(int, bool) {
	ts, ok := c.at(index)!
	if !ok {
		return 0, false
	}
	n := ts.copy_into(mut dst)!
	return n, true
}

// as_view returns a non-owning StringColumnView over active rows.
pub fn (c &StringColumn) as_view() !StringColumnView {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string column')
	}
	oaddr := c.offsets.address() or { return map_mem_err(err) }
	daddr := c.data.address() or { return map_mem_err(err) }
	vaddr := c.validity.address() or { return map_mem_err(err) }
	return StringColumnView{
		offsets_ptr: unsafe { &i32(voidptr(oaddr)) }
		data_ptr:    unsafe { &u8(voidptr(daddr)) }
		valid_ptr:   unsafe { &u8(voidptr(vaddr)) }
		row_offset:  0
		row_count:   c.len_val
		nulls:       c.nulls
		valid:       true
	}
}

// validity_bitset returns an owned collections.bitset.BitSet of valid row bits.
pub fn (c &StringColumn) validity_bitset() !bitset.BitSet {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string column')
	}
	vaddr := c.validity.address() or { return map_mem_err(err) }
	return build_validity_bitset(unsafe { &u8(voidptr(vaddr)) }, 0, c.len_val)
}

// clone creates an independent owned copy of c.
pub fn (c &StringColumn) clone() !StringColumn {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string column')
	}
	mut out := new_string_column(ColumnConfig{
		max_rows:       c.cap_val
		max_data_bytes: u64(c.data_cap)
		nan_policy:     .allow_nan
		nullable:       c.nullable
	})!
	mut ok := false
	defer {
		if !ok {
			out.destroy()
		}
	}
	if c.len_val > 0 {
		src_o := c.offsets.address() or { return map_mem_err(err) }
		dst_o := out.offsets.address() or { return map_mem_err(err) }
		src_v := c.validity.address() or { return map_mem_err(err) }
		dst_v := out.validity.address() or { return map_mem_err(err) }
		unsafe {
			vmemcpy(voidptr(dst_o), voidptr(src_o), (c.len_val + 1) * int(sizeof(i32)))
			vmemcpy(voidptr(dst_v), voidptr(src_v), bitmap_byte_len(c.len_val))
		}
		if c.data_len > 0 {
			src_d := c.data.address() or { return map_mem_err(err) }
			dst_d := out.data.address() or { return map_mem_err(err) }
			unsafe {
				vmemcpy(voidptr(dst_d), voidptr(src_d), c.data_len)
			}
		}
	}
	out.len_val = c.len_val
	out.data_len = c.data_len
	out.nulls = c.nulls
	ok = true
	return out
}

// destroy releases all backing buffers idempotently under -gc none.
pub fn (mut c StringColumn) destroy() {
	c.offsets.destroy()
	c.data.destroy()
	c.validity.destroy()
	c.len_val = 0
	c.cap_val = 0
	c.data_len = 0
	c.data_cap = 0
	c.nulls = 0
	c.initialized = false
}

// len returns the row count of v (0 if invalid).
pub fn (v StringColumnView) len() int {
	return if v.valid { v.row_count } else { 0 }
}

// null_count returns the exact NULL count in v.
pub fn (v StringColumnView) null_count() int {
	return if v.valid { v.nulls } else { 0 }
}

// is_valid reports whether v was constructed from a valid column.
pub fn (v StringColumnView) is_valid() bool {
	return v.valid
}

// is_null reports whether row index is NULL (checked bounds).
pub fn (v StringColumnView) is_null(index int) !bool {
	if !v.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string column view')
	}
	if index < 0 || index >= v.row_count {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'string column view index out of bounds')
	}
	return !bitmap_is_valid(v.valid_ptr, v.row_offset + index)
}

// at returns a read-only length-bounded TextSlice view (0 allocs) and valid flag.
pub fn (v StringColumnView) at(index int) !(TextSlice, bool) {
	if !v.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string column view')
	}
	if index < 0 || index >= v.row_count {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'string column view index out of bounds')
	}
	if !bitmap_is_valid(v.valid_ptr, v.row_offset + index) {
		return TextSlice{}, false
	}
	start := unsafe { v.offsets_ptr[index] }
	end := unsafe { v.offsets_ptr[index + 1] }
	slen := int(end - start)
	ptr := if slen > 0 { unsafe { v.data_ptr + start } } else { unsafe { &u8(nil) } }
	return TextSlice{
		ptr:      ptr
		byte_len: slen
		valid:    true
	}, true
}

// value returns some(TextSlice) if row index is in bounds and valid, else none.
pub fn (v StringColumnView) value(index int) ?TextSlice {
	if !v.valid || index < 0 || index >= v.row_count {
		return none
	}
	if !bitmap_is_valid(v.valid_ptr, v.row_offset + index) {
		return none
	}
	start := unsafe { v.offsets_ptr[index] }
	end := unsafe { v.offsets_ptr[index + 1] }
	slen := int(end - start)
	ptr := if slen > 0 { unsafe { v.data_ptr + start } } else { unsafe { &u8(nil) } }
	return TextSlice{
		ptr:      ptr
		byte_len: slen
		valid:    true
	}
}

// equals_at compares row index against target with 0 heap allocations (false if NULL).
pub fn (v StringColumnView) equals_at(index int, target string) !bool {
	ts, ok := v.at(index)!
	if !ok {
		return false
	}
	return ts.equals_str(target)
}

// clone_at allocates an owned NUL-terminated V string copy for row index.
pub fn (v StringColumnView) clone_at(index int) !(string, bool) {
	ts, ok := v.at(index)!
	if !ok {
		return '', false
	}
	s := ts.clone_string()!
	return s, true
}

// copy_at_into copies row index's UTF-8 bytes into dst without heap allocation.
pub fn (v StringColumnView) copy_at_into(index int, mut dst []u8) !(int, bool) {
	ts, ok := v.at(index)!
	if !ok {
		return 0, false
	}
	n := ts.copy_into(mut dst)!
	return n, true
}

// validity_bitset returns an owned collections.bitset.BitSet of valid row bits.
pub fn (v StringColumnView) validity_bitset() !bitset.BitSet {
	if !v.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized string column view')
	}
	return build_validity_bitset(v.valid_ptr, v.row_offset, v.row_count)
}

// validity_word returns 64 LSB-first validity bits starting at row word_idx * 64.
pub fn (v StringColumnView) validity_word(word_idx int) u64 {
	if !v.valid {
		return u64(0)
	}
	return read_bitmap_word_u64(v.valid_ptr, v.row_offset, v.row_count, word_idx)
}

// BytesColumn is a 64-byte-aligned Arrow "z" variable-length binary column.
// Call destroy() idempotently under -gc none.
pub struct BytesColumn {
mut:
	offsets     memory.AlignedBuffer[i32]
	data        memory.AlignedBuffer[u8]
	validity    memory.AlignedBuffer[u8]
	len_val     int
	cap_val     int
	data_len    int
	data_cap    int
	nulls       int
	nullable    bool
	initialized bool
}

// BytesColumnView is a non-owning read-only view over a binary column.
pub struct BytesColumnView {
	offsets_ptr &i32 = unsafe { nil }
	data_ptr    &u8  = unsafe { nil }
	valid_ptr   &u8  = unsafe { nil }
	row_offset  int
	row_count   int
	nulls       int
	valid       bool
}

// new_bytes_column constructs an empty BytesColumn obeying cfg.validate_varwidth().
pub fn new_bytes_column(cfg ColumnConfig) !BytesColumn {
	cfg.validate_varwidth()!
	if cfg.max_rows > max_i32 - 1 {
		return errors.new_literal(err_overflow, .invalid_input, 'bytes column max_rows overflow')
	}
	mut offsets := memory.aligned[i32](cfg.max_rows + 1, arrow_alignment) or {
		return map_mem_err(err)
	}
	mut ok := false
	defer {
		if !ok {
			offsets.destroy()
		}
	}
	mut data := memory.aligned[u8](int(cfg.max_data_bytes), arrow_alignment) or {
		return map_mem_err(err)
	}
	defer {
		if !ok {
			data.destroy()
		}
	}
	vbytes := bitmap_byte_len(cfg.max_rows)
	mut validity := memory.aligned[u8](vbytes, arrow_alignment) or { return map_mem_err(err) }
	ok = true
	return BytesColumn{
		offsets:     offsets
		data:        data
		validity:    validity
		len_val:     0
		cap_val:     cfg.max_rows
		data_len:    0
		data_cap:    int(cfg.max_data_bytes)
		nulls:       0
		nullable:    cfg.nullable
		initialized: true
	}
}

// append appends raw binary bytes to c (error-atomic on full).
pub fn (mut c BytesColumn) append(val []u8) ! {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bytes column')
	}
	if c.len_val >= c.cap_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'bytes column row capacity exceeded')
	}
	if val.len > c.data_cap - c.data_len {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'bytes column data capacity exceeded')
	}
	if val.len > 0 {
		daddr := c.data.address() or { return map_mem_err(err) }
		unsafe {
			vmemcpy(voidptr(daddr + u64(c.data_len)), val.data, val.len)
		}
	}
	new_end := c.data_len + val.len
	c.offsets.set(c.len_val + 1, i32(new_end)) or { return map_mem_err(err) }
	vaddr := c.validity.address() or { return map_mem_err(err) }
	bitmap_set_valid(unsafe { &u8(voidptr(vaddr)) }, c.len_val)
	c.data_len = new_end
	c.len_val++
}

// append_null appends a NULL entry to c (fails with err_null_disallowed if !nullable).
pub fn (mut c BytesColumn) append_null() ! {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bytes column')
	}
	if !c.nullable {
		return errors.new_literal(err_null_disallowed, .invalid_input, 'null value disallowed for non-nullable bytes column')
	}
	if c.len_val >= c.cap_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'bytes column row capacity exceeded')
	}
	c.offsets.set(c.len_val + 1, i32(c.data_len)) or { return map_mem_err(err) }
	vaddr := c.validity.address() or { return map_mem_err(err) }
	bitmap_clear_valid(unsafe { &u8(voidptr(vaddr)) }, c.len_val)
	c.len_val++
	c.nulls++
}

// len returns the row count of c (0 if uninitialized).
pub fn (c &BytesColumn) len() int {
	return if c.initialized { c.len_val } else { 0 }
}

// null_count returns the exact NULL count in c.
pub fn (c &BytesColumn) null_count() int {
	return if c.initialized { c.nulls } else { 0 }
}

// data_bytes returns the total raw payload byte length stored in c.
pub fn (c &BytesColumn) data_bytes() int {
	return if c.initialized { c.data_len } else { 0 }
}

// is_valid reports whether c is initialized and not destroyed.
pub fn (c &BytesColumn) is_valid() bool {
	return c.initialized
}

// is_null reports whether row index is NULL (checked bounds).
pub fn (c &BytesColumn) is_null(index int) !bool {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bytes column')
	}
	if index < 0 || index >= c.len_val {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'bytes column index out of bounds')
	}
	vaddr := c.validity.address() or { return map_mem_err(err) }
	return !bitmap_is_valid(unsafe { &u8(voidptr(vaddr)) }, index)
}

// at returns an immutable memory.View[u8] (0 allocs) and valid flag for row index.
pub fn (c &BytesColumn) at(index int) !(memory.View[u8], bool) {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bytes column')
	}
	if index < 0 || index >= c.len_val {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'bytes column index out of bounds')
	}
	vaddr := c.validity.address() or { return map_mem_err(err) }
	if !bitmap_is_valid(unsafe { &u8(voidptr(vaddr)) }, index) {
		return memory.View[u8]{}, false
	}
	start := c.offsets.at(index) or { return map_mem_err(err) }
	end := c.offsets.at(index + 1) or { return map_mem_err(err) }
	blen := int(end - start)
	if blen == 0 {
		v := unsafe {
			memory.unsafe_view_from_ptr[u8](unsafe { nil }, 0, 1) or { return map_mem_err(err) }
		}
		return v, true
	}
	daddr := c.data.address() or { return map_mem_err(err) }
	v := unsafe {
		memory.unsafe_view_from_ptr[u8](voidptr(daddr + u64(start)), blen, 1) or {
			return map_mem_err(err)
		}
	}
	return v, true
}

// value returns some(memory.View[u8]) if row index is in bounds and valid, else none.
pub fn (c &BytesColumn) value(index int) ?memory.View[u8] {
	if !c.initialized || index < 0 || index >= c.len_val {
		return none
	}
	vaddr := c.validity.address() or {
		errors.destroy_error(err)
		return none
	}
	if !bitmap_is_valid(unsafe { &u8(voidptr(vaddr)) }, index) {
		return none
	}
	start := c.offsets.at(index) or {
		errors.destroy_error(err)
		return none
	}
	end := c.offsets.at(index + 1) or {
		errors.destroy_error(err)
		return none
	}
	blen := int(end - start)
	if blen == 0 {
		v := unsafe {
			memory.unsafe_view_from_ptr[u8](unsafe { nil }, 0, 1) or {
				errors.destroy_error(err)
				return none
			}
		}
		return v
	}
	daddr := c.data.address() or {
		errors.destroy_error(err)
		return none
	}
	v := unsafe {
		memory.unsafe_view_from_ptr[u8](voidptr(daddr + u64(start)), blen, 1) or {
			errors.destroy_error(err)
			return none
		}
	}
	return v
}

// clone_at allocates an independent owned []u8 copy for row index.
pub fn (c &BytesColumn) clone_at(index int) !([]u8, bool) {
	v, ok := c.at(index)!
	if !ok {
		return []u8{}, false
	}
	n := v.len()
	if n == 0 {
		return []u8{}, true
	}
	mut out := []u8{len: n, cap: n}
	unsafe {
		vmemcpy(out.data, v.raw_ptr(), n)
	}
	return out, true
}

// copy_at_into copies row index's bytes into dst without heap allocation.
pub fn (c &BytesColumn) copy_at_into(index int, mut dst []u8) !(int, bool) {
	v, ok := c.at(index)!
	if !ok {
		return 0, false
	}
	n := v.len()
	if dst.len < n {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'destination buffer too small')
	}
	if n > 0 {
		unsafe {
			vmemcpy(dst.data, v.raw_ptr(), n)
		}
	}
	return n, true
}

// as_view returns a non-owning BytesColumnView over active rows.
pub fn (c &BytesColumn) as_view() !BytesColumnView {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bytes column')
	}
	oaddr := c.offsets.address() or { return map_mem_err(err) }
	daddr := c.data.address() or { return map_mem_err(err) }
	vaddr := c.validity.address() or { return map_mem_err(err) }
	return BytesColumnView{
		offsets_ptr: unsafe { &i32(voidptr(oaddr)) }
		data_ptr:    unsafe { &u8(voidptr(daddr)) }
		valid_ptr:   unsafe { &u8(voidptr(vaddr)) }
		row_offset:  0
		row_count:   c.len_val
		nulls:       c.nulls
		valid:       true
	}
}

// validity_bitset returns an owned collections.bitset.BitSet of valid row bits.
pub fn (c &BytesColumn) validity_bitset() !bitset.BitSet {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bytes column')
	}
	vaddr := c.validity.address() or { return map_mem_err(err) }
	return build_validity_bitset(unsafe { &u8(voidptr(vaddr)) }, 0, c.len_val)
}

// clone creates an independent owned copy of c.
pub fn (c &BytesColumn) clone() !BytesColumn {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bytes column')
	}
	mut out := new_bytes_column(ColumnConfig{
		max_rows:       c.cap_val
		max_data_bytes: u64(c.data_cap)
		nan_policy:     .allow_nan
		nullable:       c.nullable
	})!
	mut ok := false
	defer {
		if !ok {
			out.destroy()
		}
	}
	if c.len_val > 0 {
		src_o := c.offsets.address() or { return map_mem_err(err) }
		dst_o := out.offsets.address() or { return map_mem_err(err) }
		src_v := c.validity.address() or { return map_mem_err(err) }
		dst_v := out.validity.address() or { return map_mem_err(err) }
		unsafe {
			vmemcpy(voidptr(dst_o), voidptr(src_o), (c.len_val + 1) * int(sizeof(i32)))
			vmemcpy(voidptr(dst_v), voidptr(src_v), bitmap_byte_len(c.len_val))
		}
		if c.data_len > 0 {
			src_d := c.data.address() or { return map_mem_err(err) }
			dst_d := out.data.address() or { return map_mem_err(err) }
			unsafe {
				vmemcpy(voidptr(dst_d), voidptr(src_d), c.data_len)
			}
		}
	}
	out.len_val = c.len_val
	out.data_len = c.data_len
	out.nulls = c.nulls
	ok = true
	return out
}

// destroy releases all backing buffers idempotently under -gc none.
pub fn (mut c BytesColumn) destroy() {
	c.offsets.destroy()
	c.data.destroy()
	c.validity.destroy()
	c.len_val = 0
	c.cap_val = 0
	c.data_len = 0
	c.data_cap = 0
	c.nulls = 0
	c.initialized = false
}

// len returns the row count of v (0 if invalid).
pub fn (v BytesColumnView) len() int {
	return if v.valid { v.row_count } else { 0 }
}

// null_count returns the exact NULL count in v.
pub fn (v BytesColumnView) null_count() int {
	return if v.valid { v.nulls } else { 0 }
}

// is_valid reports whether v was constructed from a valid column.
pub fn (v BytesColumnView) is_valid() bool {
	return v.valid
}

// is_null reports whether row index is NULL (checked bounds).
pub fn (v BytesColumnView) is_null(index int) !bool {
	if !v.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bytes column view')
	}
	if index < 0 || index >= v.row_count {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'bytes column view index out of bounds')
	}
	return !bitmap_is_valid(v.valid_ptr, v.row_offset + index)
}

// at returns an immutable memory.View[u8] (0 allocs) and valid flag for row index.
pub fn (v BytesColumnView) at(index int) !(memory.View[u8], bool) {
	if !v.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bytes column view')
	}
	if index < 0 || index >= v.row_count {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'bytes column view index out of bounds')
	}
	if !bitmap_is_valid(v.valid_ptr, v.row_offset + index) {
		return memory.View[u8]{}, false
	}
	start := unsafe { v.offsets_ptr[index] }
	end := unsafe { v.offsets_ptr[index + 1] }
	blen := int(end - start)
	if blen == 0 {
		mv := unsafe {
			memory.unsafe_view_from_ptr[u8](unsafe { nil }, 0, 1) or { return map_mem_err(err) }
		}
		return mv, true
	}
	mv := unsafe {
		memory.unsafe_view_from_ptr[u8](voidptr(v.data_ptr + start), blen, 1) or {
			return map_mem_err(err)
		}
	}
	return mv, true
}

// value returns some(memory.View[u8]) if row index is in bounds and valid, else none.
pub fn (v BytesColumnView) value(index int) ?memory.View[u8] {
	if !v.valid || index < 0 || index >= v.row_count {
		return none
	}
	if !bitmap_is_valid(v.valid_ptr, v.row_offset + index) {
		return none
	}
	start := unsafe { v.offsets_ptr[index] }
	end := unsafe { v.offsets_ptr[index + 1] }
	blen := int(end - start)
	if blen == 0 {
		mv := unsafe {
			memory.unsafe_view_from_ptr[u8](unsafe { nil }, 0, 1) or {
				errors.destroy_error(err)
				return none
			}
		}
		return mv
	}
	mv := unsafe {
		memory.unsafe_view_from_ptr[u8](voidptr(v.data_ptr + start), blen, 1) or {
			errors.destroy_error(err)
			return none
		}
	}
	return mv
}

// clone_at allocates an independent owned []u8 copy for row index.
pub fn (v BytesColumnView) clone_at(index int) !([]u8, bool) {
	mv, ok := v.at(index)!
	if !ok {
		return []u8{}, false
	}
	n := mv.len()
	if n == 0 {
		return []u8{}, true
	}
	mut out := []u8{len: n, cap: n}
	unsafe {
		vmemcpy(out.data, mv.raw_ptr(), n)
	}
	return out, true
}

// copy_at_into copies row index's bytes into dst without heap allocation.
pub fn (v BytesColumnView) copy_at_into(index int, mut dst []u8) !(int, bool) {
	mv, ok := v.at(index)!
	if !ok {
		return 0, false
	}
	n := mv.len()
	if dst.len < n {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'destination buffer too small')
	}
	if n > 0 {
		unsafe {
			vmemcpy(dst.data, mv.raw_ptr(), n)
		}
	}
	return n, true
}

// validity_bitset returns an owned collections.bitset.BitSet of valid row bits.
pub fn (v BytesColumnView) validity_bitset() !bitset.BitSet {
	if !v.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bytes column view')
	}
	return build_validity_bitset(v.valid_ptr, v.row_offset, v.row_count)
}
