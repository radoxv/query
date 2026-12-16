module columnar

import base.errors
import codec.schema
import kernels.bytes
import math
import memory
import sync.stdatomic

#include "@DIR/arrow_abi.h"

pub struct C.ArrowSchema {
pub mut:
	format       &char = unsafe { nil }
	name         &char = unsafe { nil }
	metadata     &char = unsafe { nil }
	flags        i64
	n_children   i64
	children     &&C.ArrowSchema = unsafe { nil }
	dictionary   &C.ArrowSchema  = unsafe { nil }
	private_data voidptr         = unsafe { nil }
}

pub struct C.ArrowArray {
pub mut:
	length       i64
	null_count   i64
	offset       i64
	n_buffers    i64
	n_children   i64
	children     &&C.ArrowArray = unsafe { nil }
	dictionary   &C.ArrowArray  = unsafe { nil }
	private_data voidptr        = unsafe { nil }
}

fn C.query_arrow_schema_is_nil(s &C.ArrowSchema) i32
fn C.query_arrow_array_is_nil(a &C.ArrowArray) i32
fn C.query_arrow_schema_is_released(s &C.ArrowSchema) i32
fn C.query_arrow_array_is_released(a &C.ArrowArray) i32
fn C.query_arrow_release_schema(s &C.ArrowSchema)
fn C.query_arrow_release_array(a &C.ArrowArray)
fn C.query_arrow_set_schema_release(s &C.ArrowSchema, cb QueryArrowReleaseSchemaFn)
fn C.query_arrow_set_array_release(a &C.ArrowArray, cb QueryArrowReleaseArrayFn)
fn C.query_arrow_move_schema(dst &C.ArrowSchema, src &C.ArrowSchema)
fn C.query_arrow_move_array(dst &C.ArrowArray, src &C.ArrowArray)
fn C.query_arrow_buffers_is_nil(a &C.ArrowArray) i32
fn C.query_arrow_alloc_buffers(n i64) &voidptr
fn C.query_arrow_assign_buffers(a &C.ArrowArray, bufs &voidptr, n i64)
fn C.query_arrow_set_buffer_at(a &C.ArrowArray, idx i64, ptr voidptr)
fn C.query_arrow_buffer_at(a &C.ArrowArray, idx i64) voidptr
fn C.query_arrow_alloc_schema_children(n i64) &&C.ArrowSchema
fn C.query_arrow_set_schema_child_at(parent &C.ArrowSchema, idx i64, child &C.ArrowSchema)
fn C.query_arrow_schema_child_at(s &C.ArrowSchema, idx i64) &C.ArrowSchema
fn C.query_arrow_alloc_array_children(n i64) &&C.ArrowArray
fn C.query_arrow_set_array_child_at(parent &C.ArrowArray, idx i64, child &C.ArrowArray)
fn C.query_arrow_array_child_at(a &C.ArrowArray, idx i64) &C.ArrowArray
fn C.query_arrow_alloc_schema() &C.ArrowSchema
fn C.query_arrow_alloc_array() &C.ArrowArray
fn C.query_arrow_free(ptr voidptr)
fn C.query_arrow_alloc_cstr(src &char, len i64) &char
fn C.query_arrow_cstr_len(s &char) i64
fn C.query_arrow_alloc_block(sz uint) voidptr
fn C.query_arrow_free_buffers(a &C.ArrowArray)

type QueryArrowReleaseSchemaFn = fn (s &C.ArrowSchema)

type QueryArrowReleaseArrayFn = fn (a &C.ArrowArray)

// ArrowBatchExport holds an exported Apache Arrow C Data Interface (ArrowSchema, ArrowArray)
// pair pinned to C-heap ref-counted column blocks (GC-safe even if relocated in C).
// Call release() or destroy() idempotently under -gc none.
pub struct ArrowBatchExport {
mut:
	c_schema    &C.ArrowSchema = unsafe { nil }
	c_array     &C.ArrowArray  = unsafe { nil }
	col_count   int
	rows        i64
	initialized bool
}

fn kind_to_arrow_format(kind schema.FieldKind) string {
	return match kind {
		.bool_t { 'b' }
		.i8_t { 'c' }
		.i16_t { 's' }
		.i32_t { 'i' }
		.i64_t { 'l' }
		.u8_t { 'C' }
		.u16_t { 'S' }
		.u32_t { 'I' }
		.u64_t { 'L' }
		.f32_t { 'f' }
		.f64_t { 'g' }
		.string_t { 'u' }
		.bytes_t { 'z' }
		.unset { '' }
	}
}

fn cstr_equals(c &char, target string) bool {
	if c == unsafe { nil } {
		return false
	}
	n := int(C.query_arrow_cstr_len(c))
	if n != target.len {
		return false
	}
	p := unsafe { &u8(voidptr(c)) }
	for i := 0; i < n; i++ {
		if unsafe { p[i] } != target[i] {
			return false
		}
	}
	return true
}

fn arrow_format_to_kind(fmt &char) !schema.FieldKind {
	if fmt == unsafe { nil } {
		return errors.new_literal(err_arrow_abi, .corrupt, 'nil arrow format string')
	}
	n := int(C.query_arrow_cstr_len(fmt))
	if n != 1 {
		return errors.new_literal(err_arrow_unsupported, .unsupported, 'unsupported arrow format')
	}
	b := unsafe { (&u8(voidptr(fmt)))[0] }
	return match b {
		`b` { schema.FieldKind.bool_t }
		`c` { schema.FieldKind.i8_t }
		`s` { schema.FieldKind.i16_t }
		`i` { schema.FieldKind.i32_t }
		`l` { schema.FieldKind.i64_t }
		`C` { schema.FieldKind.u8_t }
		`S` { schema.FieldKind.u16_t }
		`I` { schema.FieldKind.u32_t }
		`L` { schema.FieldKind.u64_t }
		`f` { schema.FieldKind.f32_t }
		`g` { schema.FieldKind.f64_t }
		`u` { schema.FieldKind.string_t }
		`z` { schema.FieldKind.bytes_t }
		else { errors.new_literal(err_arrow_unsupported, .unsupported, 'unsupported arrow format') }
	}
}

fn release_exported_child_schema(s &C.ArrowSchema) {
	if s == unsafe { nil } || C.query_arrow_schema_is_released(s) != 0 {
		return
	}
	mut ms := unsafe { s }
	if ms.format != unsafe { nil } {
		unsafe { C.query_arrow_free(voidptr(ms.format)) }
		ms.format = unsafe { nil }
	}
	if ms.name != unsafe { nil } {
		unsafe { C.query_arrow_free(voidptr(ms.name)) }
		ms.name = unsafe { nil }
	}
	if ms.metadata != unsafe { nil } {
		unsafe { C.query_arrow_free(voidptr(ms.metadata)) }
		ms.metadata = unsafe { nil }
	}
	C.query_arrow_set_schema_release(ms, unsafe { nil })
}

fn release_exported_root_schema(s &C.ArrowSchema) {
	if s == unsafe { nil } || C.query_arrow_schema_is_released(s) != 0 {
		return
	}
	mut ms := unsafe { s }
	for i := i64(0); i < ms.n_children; i++ {
		child := C.query_arrow_schema_child_at(ms, i)
		if child != unsafe { nil } {
			C.query_arrow_release_schema(child)
			unsafe { C.query_arrow_free(voidptr(child)) }
		}
	}
	if ms.children != unsafe { nil } {
		unsafe { C.query_arrow_free(voidptr(ms.children)) }
		ms.children = unsafe { nil }
	}
	if ms.format != unsafe { nil } {
		unsafe { C.query_arrow_free(voidptr(ms.format)) }
		ms.format = unsafe { nil }
	}
	if ms.name != unsafe { nil } {
		unsafe { C.query_arrow_free(voidptr(ms.name)) }
		ms.name = unsafe { nil }
	}
	if ms.metadata != unsafe { nil } {
		unsafe { C.query_arrow_free(voidptr(ms.metadata)) }
		ms.metadata = unsafe { nil }
	}
	C.query_arrow_set_schema_release(ms, unsafe { nil })
}

fn release_exported_child_array(a &C.ArrowArray) {
	if a == unsafe { nil } || C.query_arrow_array_is_released(a) != 0 {
		return
	}
	mut ma := unsafe { a }
	if ma.private_data != unsafe { nil } {
		blk := unsafe { &ColBlock(ma.private_data) }
		release_col_block(blk)
		ma.private_data = unsafe { nil }
	}
	C.query_arrow_free_buffers(ma)
	C.query_arrow_set_array_release(ma, unsafe { nil })
}

fn release_exported_root_array(a &C.ArrowArray) {
	if a == unsafe { nil } || C.query_arrow_array_is_released(a) != 0 {
		return
	}
	mut ma := unsafe { a }
	for i := i64(0); i < ma.n_children; i++ {
		child := C.query_arrow_array_child_at(ma, i)
		if child != unsafe { nil } {
			C.query_arrow_release_array(child)
			unsafe { C.query_arrow_free(voidptr(child)) }
		}
	}
	if ma.children != unsafe { nil } {
		unsafe { C.query_arrow_free(voidptr(ma.children)) }
		ma.children = unsafe { nil }
	}
	C.query_arrow_free_buffers(ma)
	C.query_arrow_set_array_release(ma, unsafe { nil })
}

fn build_exported_arrow_schema(sch &schema.Schema) !&C.ArrowSchema {
	if sch == unsafe { nil } || !sch.is_valid() {
		return errors.new_literal(err_schema_invalid, .invalid_input, 'invalid schema')
	}
	n := sch.field_count()
	if n <= 0 || n > max_columns {
		return errors.new_literal(err_schema_invalid, .invalid_input, 'schema field count out of bounds')
	}
	mut root_s := C.query_arrow_alloc_schema()
	if root_s == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow schema allocation failed')
	}
	C.query_arrow_set_schema_release(root_s, release_exported_root_schema)
	mut ok := false
	defer {
		if !ok {
			if C.query_arrow_schema_is_released(root_s) == 0 {
				C.query_arrow_release_schema(root_s)
			}
			unsafe { C.query_arrow_free(voidptr(root_s)) }
		}
	}
	root_s.format = C.query_arrow_alloc_cstr(&char(c'+s'), 2)
	root_s.name = C.query_arrow_alloc_cstr(&char(c''), 0)
	if root_s.format == unsafe { nil } || root_s.name == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow schema string allocation failed')
	}
	root_s.flags = 0
	root_s.children = C.query_arrow_alloc_schema_children(i64(n))
	if root_s.children == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow schema children allocation failed')
	}
	root_s.n_children = i64(n)

	for i := 0; i < n; i++ {
		fv := sch.field_at(i)!
		mut cs := C.query_arrow_alloc_schema()
		if cs == unsafe { nil } {
			return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow child schema allocation failed')
		}
		C.query_arrow_set_schema_release(cs, release_exported_child_schema)
		C.query_arrow_set_schema_child_at(root_s, i64(i), cs)
		fmt := kind_to_arrow_format(fv.kind)
		cs.format = C.query_arrow_alloc_cstr(&char(fmt.str), i64(fmt.len))
		cs.name = C.query_arrow_alloc_cstr(&char(fv.name.str), i64(fv.name.len))
		if cs.format == unsafe { nil } || cs.name == unsafe { nil } {
			return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow child schema string allocation failed')
		}
		cs.metadata = encode_field_id_metadata_c(fv.id)!
		cs.flags = if fv.requirement == .required { i64(0) } else { i64(C.ARROW_FLAG_NULLABLE) }
	}
	ok = true
	return root_s
}

fn build_exported_arrow_array(b &Batch) !&C.ArrowArray {
	if b == unsafe { nil } || !b.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	n := b.cols.len
	mut root_a := C.query_arrow_alloc_array()
	if root_a == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow array allocation failed')
	}
	C.query_arrow_set_array_release(root_a, release_exported_root_array)
	mut ok := false
	defer {
		if !ok {
			if C.query_arrow_array_is_released(root_a) == 0 {
				C.query_arrow_release_array(root_a)
			}
			unsafe { C.query_arrow_free(voidptr(root_a)) }
		}
	}
	root_a.length = i64(b.rows)
	root_a.null_count = 0
	root_a.offset = 0
	root_bufs := C.query_arrow_alloc_buffers(1)
	if root_bufs == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow root buffers allocation failed')
	}
	C.query_arrow_assign_buffers(root_a, root_bufs, 1)
	C.query_arrow_set_buffer_at(root_a, 0, unsafe { nil })
	if n > 0 {
		root_a.children = C.query_arrow_alloc_array_children(i64(n))
		if root_a.children == unsafe { nil } {
			return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow array children allocation failed')
		}
		root_a.n_children = i64(n)
	}

	for i := 0; i < n; i++ {
		blk := b.cols[i]
		mut ca := C.query_arrow_alloc_array()
		if ca == unsafe { nil } {
			return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow child array allocation failed')
		}
		C.query_arrow_set_array_release(ca, release_exported_child_array)
		C.query_arrow_set_array_child_at(root_a, i64(i), ca)
		total_off := blk.base_bit_offset + b.row_offset
		nulls := if b.row_offset == 0 && b.rows == blk.total_rows && blk.base_bit_offset == 0 {
			blk.nulls_total
		} else {
			count_nulls_in_range(blk.valid_ptr, total_off, b.rows)
		}
		ca.length = i64(b.rows)
		ca.null_count = i64(nulls)
		ca.offset = i64(total_off)
		is_var := blk.kind == .string_t || blk.kind == .bytes_t
		nbufs := if is_var { i64(3) } else { i64(2) }
		cbufs := C.query_arrow_alloc_buffers(nbufs)
		if cbufs == unsafe { nil } {
			return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow child buffers allocation failed')
		}
		C.query_arrow_assign_buffers(ca, cbufs, nbufs)
		C.query_arrow_set_buffer_at(ca, 0, if nulls > 0 {
			voidptr(blk.valid_ptr)
		} else {
			unsafe { nil }
		})
		if is_var {
			C.query_arrow_set_buffer_at(ca, 1, voidptr(blk.offsets_ptr))
			C.query_arrow_set_buffer_at(ca, 2, blk.data_ptr)
		} else {
			C.query_arrow_set_buffer_at(ca, 1, blk.data_ptr)
		}
		retain_col_block(blk)
		ca.private_data = voidptr(blk)
	}

	ok = true
	return root_a
}

// export_arrow_schema_into populates caller-provided dst with an exported ArrowSchema ("+s")
// carrying radoxv.field_id.v1 child metadata. Caller owns dst and releases it via its release callback.
pub fn export_arrow_schema_into(sch &schema.Schema, mut dst &C.ArrowSchema) ! {
	if C.query_arrow_schema_is_nil(dst) != 0 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'nil destination arrow schema')
	}
	mut root_s := build_exported_arrow_schema(sch)!
	C.query_arrow_move_schema(dst, root_s)
	unsafe { C.query_arrow_free(voidptr(root_s)) }
}

// export_arrow_array_into populates caller-provided dst with a zero-copy ref-counted ArrowArray.
// Caller owns dst and releases it via its release callback independently of b.
pub fn export_arrow_array_into(b &Batch, mut dst &C.ArrowArray) ! {
	if C.query_arrow_array_is_nil(dst) != 0 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'nil destination arrow array')
	}
	mut root_a := build_exported_arrow_array(b)!
	C.query_arrow_move_array(dst, root_a)
	unsafe { C.query_arrow_free(voidptr(root_a)) }
}

// release_arrow_schema invokes s.release(s) idempotently when non-nil and unreleased.
pub fn release_arrow_schema(mut s &C.ArrowSchema) {
	C.query_arrow_release_schema(s)
}

// release_arrow_array invokes a.release(a) idempotently when non-nil and unreleased.
pub fn release_arrow_array(mut a &C.ArrowArray) {
	C.query_arrow_release_array(a)
}

// export_arrow_batch exports b as a zero-copy Arrow C Data Interface struct batch ("+s")
// with radoxv.field_id.v1 child metadata.
pub fn export_arrow_batch(b &Batch) !ArrowBatchExport {
	if b == unsafe { nil } || !b.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	n := b.cols.len
	mut root_s := build_exported_arrow_schema(&b.sch)!
	mut ok := false
	defer {
		if !ok {
			if C.query_arrow_schema_is_released(root_s) == 0 {
				C.query_arrow_release_schema(root_s)
			}
			unsafe { C.query_arrow_free(voidptr(root_s)) }
		}
	}
	mut root_a := build_exported_arrow_array(b)!
	ok = true
	return ArrowBatchExport{
		c_schema:    root_s
		c_array:     root_a
		col_count:   n
		rows:        i64(b.rows)
		initialized: true
	}
}

// adopt_raw_arrow_export moves caller-owned foreign (ArrowSchema, ArrowArray) structs into
// an ArrowBatchExport wrapper (clearing release pointers on s and a on success).
// Fails closed with err_arrow_released without mutating s or a if either is nil or released.
pub fn adopt_raw_arrow_export(mut s &C.ArrowSchema, mut a &C.ArrowArray) !ArrowBatchExport {
	if C.query_arrow_schema_is_nil(s) != 0 || C.query_arrow_array_is_nil(a) != 0 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'nil arrow schema or array')
	}
	if C.query_arrow_schema_is_released(s) != 0 || C.query_arrow_array_is_released(a) != 0 {
		return errors.new_literal(err_arrow_released, .closed, 'cannot adopt released arrow struct')
	}
	mut cs := C.query_arrow_alloc_schema()
	if cs == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow schema allocation failed')
	}
	mut ca := C.query_arrow_alloc_array()
	if ca == unsafe { nil } {
		unsafe { C.query_arrow_free(voidptr(cs)) }
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow array allocation failed')
	}
	C.query_arrow_move_schema(cs, s)
	C.query_arrow_move_array(ca, a)
	return ArrowBatchExport{
		c_schema:    cs
		c_array:     ca
		col_count:   int(cs.n_children)
		rows:        ca.length
		initialized: true
	}
}

// is_schema_released reports whether the exported ArrowSchema has been released.
pub fn (e &ArrowBatchExport) is_schema_released() bool {
	return !e.initialized || e.c_schema == unsafe { nil }
		|| C.query_arrow_schema_is_released(e.c_schema) != 0
}

// is_array_released reports whether the exported ArrowArray has been released.
pub fn (e &ArrowBatchExport) is_array_released() bool {
	return !e.initialized || e.c_array == unsafe { nil }
		|| C.query_arrow_array_is_released(e.c_array) != 0
}

// is_valid reports whether both the ArrowSchema and ArrowArray are currently live.
pub fn (e &ArrowBatchExport) is_valid() bool {
	return e.initialized && !e.is_schema_released() && !e.is_array_released()
}

// is_released reports whether both roots have been released (or e is uninitialized).
pub fn (e &ArrowBatchExport) is_released() bool {
	return e.is_schema_released() && e.is_array_released()
}

// column_count returns the number of child columns in the export.
pub fn (e &ArrowBatchExport) column_count() int {
	return if e.initialized { e.col_count } else { 0 }
}

// row_count returns the logical row count of the export.
pub fn (e &ArrowBatchExport) row_count() i64 {
	return if e.initialized { e.rows } else { 0 }
}

// exported_data_address returns the raw memory address of child col_idx's primary value buffer.
pub fn (e &ArrowBatchExport) exported_data_address(col_idx int) !u64 {
	if e.is_array_released() {
		return errors.new_literal(err_arrow_released, .closed, 'arrow array released')
	}
	if col_idx < 0 || col_idx >= e.col_count {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'exported column index out of bounds')
	}
	child := C.query_arrow_array_child_at(e.c_array, i64(col_idx))
	if child == unsafe { nil } {
		return errors.new_literal(err_arrow_abi, .corrupt, 'nil child arrow array')
	}
	return u64(C.query_arrow_buffer_at(child, 1))
}

// raw_schema returns a borrowed pointer to the live ArrowSchema, failing with err_arrow_released if released.
pub fn (mut e ArrowBatchExport) raw_schema() !&C.ArrowSchema {
	if e.is_schema_released() {
		return errors.new_literal(err_arrow_released, .closed, 'arrow schema released')
	}
	return e.c_schema
}

// raw_array returns a borrowed pointer to the live ArrowArray, failing with err_arrow_released if released.
pub fn (mut e ArrowBatchExport) raw_array() !&C.ArrowArray {
	if e.is_array_released() {
		return errors.new_literal(err_arrow_released, .closed, 'arrow array released')
	}
	return e.c_array
}

// release invokes any non-NULL release callbacks on ArrowArray and ArrowSchema idempotently
// and frees wrapper storage.
pub fn (mut e ArrowBatchExport) release() {
	if e.c_array != unsafe { nil } {
		C.query_arrow_release_array(e.c_array)
		unsafe { C.query_arrow_free(voidptr(e.c_array)) }
		e.c_array = unsafe { nil }
	}
	if e.c_schema != unsafe { nil } {
		C.query_arrow_release_schema(e.c_schema)
		unsafe { C.query_arrow_free(voidptr(e.c_schema)) }
		e.c_schema = unsafe { nil }
	}
	e.col_count = 0
	e.rows = 0
	e.initialized = false
}

// destroy is an idempotent alias for release().
pub fn (mut e ArrowBatchExport) destroy() {
	e.release()
}

@[inline]
fn read_i32_unaligned(base voidptr, idx int) i32 {
	mut val := i32(0)
	unsafe {
		vmemcpy(&val, voidptr(u64(base) + u64(idx) * 4), 4)
	}
	return val
}

@[inline]
fn read_f32_unaligned(base voidptr, idx int) f32 {
	mut val := f32(0)
	unsafe {
		vmemcpy(&val, voidptr(u64(base) + u64(idx) * 4), 4)
	}
	return val
}

@[inline]
fn read_f64_unaligned(base voidptr, idx int) f64 {
	mut val := f64(0)
	unsafe {
		vmemcpy(&val, voidptr(u64(base) + u64(idx) * 8), 8)
	}
	return val
}

fn cstr_to_owned_string(c &char) !string {
	n := int(C.query_arrow_cstr_len(c))
	if n == 0 {
		return ''
	}
	mut buf := unsafe { vcalloc(n + 1) }
	if buf == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'string allocation failed')
	}
	unsafe {
		vmemcpy(buf, voidptr(c), n)
		return tos(buf, n)
	}
}

fn resolve_arrow_child_field_id(cs &C.ArrowSchema, child_idx int, cfg ArrowImportConfig) !ParsedArrowFieldId {
	if cfg.field_id_policy == .positional {
		return ParsedArrowFieldId{
			id:    u32(child_idx + 1)
			found: true
		}
	}
	parsed := parse_arrow_field_id_metadata(cs.metadata, cfg.max_metadata_pairs, cfg.max_metadata_bytes)!
	if parsed.found {
		return parsed
	}
	if cfg.field_id_policy == .preserve_required {
		return errors.new_literal(err_arrow_abi, .corrupt, 'missing required radoxv.field_id.v1 arrow metadata')
	}
	return ParsedArrowFieldId{
		id:    u32(child_idx + 1)
		found: true
	}
}

// validate_arrow_schema validates a borrowed ArrowSchema ("+s") and builds the corresponding
// canonical codec.schema.Schema obeying cfg.field_id_policy without releasing s.
pub fn validate_arrow_schema(s &C.ArrowSchema, cfg ArrowImportConfig) !schema.Schema {
	cfg.validate()!
	if C.query_arrow_schema_is_nil(s) != 0 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'nil arrow schema')
	}
	if C.query_arrow_schema_is_released(s) != 0 {
		return errors.new_literal(err_arrow_released, .closed, 'released arrow schema')
	}
	if s.dictionary != unsafe { nil } {
		return errors.new_literal(err_arrow_unsupported, .unsupported, 'arrow dictionary encoding unsupported')
	}
	if s.format == unsafe { nil } {
		return errors.new_literal(err_arrow_abi, .corrupt, 'nil root arrow format')
	}
	if !cstr_equals(s.format, '+s') {
		return errors.new_literal(err_arrow_unsupported, .unsupported, 'root arrow schema must be struct "+s"')
	}
	if s.n_children <= 0 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'invalid arrow child count')
	}
	if s.n_children > i64(max_columns) || s.n_children > i64(cfg.schema_limits.max_fields) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'arrow column count exceeds limits')
	}
	n := int(s.n_children)
	mut specs := []schema.FieldSpec{cap: n}
	defer {
		for j := 0; j < specs.len; j++ {
			unsafe { specs[j].name.free() }
		}
		unsafe { specs.free() }
	}
	for i := 0; i < n; i++ {
		cs := C.query_arrow_schema_child_at(s, i64(i))
		if cs == unsafe { nil } {
			return errors.new_literal(err_arrow_abi, .corrupt, 'nil child arrow schema')
		}
		if cs.dictionary != unsafe { nil } {
			return errors.new_literal(err_arrow_unsupported, .unsupported, 'child arrow dictionary unsupported')
		}
		if cs.n_children != 0 {
			return errors.new_literal(err_arrow_abi, .corrupt, 'leaf child arrow schema must have zero children')
		}
		if cs.format == unsafe { nil } || cs.name == unsafe { nil } {
			return errors.new_literal(err_arrow_abi, .corrupt, 'nil child arrow format or name')
		}
		kind := arrow_format_to_kind(cs.format)!
		fid_res := resolve_arrow_child_field_id(cs, i, cfg)!
		cname := cstr_to_owned_string(cs.name)!
		nullable := (cs.flags & i64(C.ARROW_FLAG_NULLABLE)) != 0
		req := if nullable {
			schema.FieldRequirement.optional
		} else {
			schema.FieldRequirement.required
		}
		specs << schema.FieldSpec{
			id:          fid_res.id
			name:        cname
			kind:        kind
			requirement: req
		}
	}
	return schema.new_schema('arrow_batch', schema.SchemaVersion{ major: 1 }, specs, cfg.schema_limits) or {
		errors.destroy_error(err)
		return errors.new_literal(err_schema_invalid, .invalid_input, 'arrow schema validation failed')
	}
}

// import_arrow_array_with_schema validates and imports an ArrowArray against a borrowed
// ArrowSchema ("+s") without releasing s (intended for Arrow C Stream consumers reusing
// one stream schema across batches). On error, a is untouched; on success, a is released
// (.copy) or moved into a ref-counted foreign owner (.zero_copy_adopt).
pub fn import_arrow_array_with_schema(s &C.ArrowSchema, mut a &C.ArrowArray, cfg ArrowImportConfig) !Batch {
	cfg.validate()!
	if C.query_arrow_schema_is_nil(s) != 0 || C.query_arrow_array_is_nil(a) != 0 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'nil arrow schema or array')
	}
	if C.query_arrow_schema_is_released(s) != 0 || C.query_arrow_array_is_released(a) != 0 {
		return errors.new_literal(err_arrow_released, .closed, 'released arrow schema or array')
	}
	if s.dictionary != unsafe { nil } || a.dictionary != unsafe { nil } {
		return errors.new_literal(err_arrow_unsupported, .unsupported, 'arrow dictionary encoding unsupported')
	}
	if s.format == unsafe { nil } {
		return errors.new_literal(err_arrow_abi, .corrupt, 'nil root arrow format')
	}
	if !cstr_equals(s.format, '+s') {
		return errors.new_literal(err_arrow_unsupported, .unsupported, 'root arrow schema must be struct "+s"')
	}
	if s.n_children <= 0 || s.n_children != a.n_children {
		return errors.new_literal(err_arrow_abi, .corrupt, 'invalid arrow child count')
	}
	if s.n_children > i64(max_columns) || s.n_children > i64(cfg.schema_limits.max_fields) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'arrow column count exceeds limits')
	}
	if a.length < 0 || a.offset < 0 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'negative arrow length or offset')
	}
	if a.length > i64(cfg.max_rows) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'arrow row count exceeds ArrowImportConfig.max_rows')
	}
	if a.offset > i64(max_i32) || a.length > i64(max_i32) - a.offset {
		return errors.new_literal(err_overflow, .invalid_input, 'arrow parent offset + length exceeds max_i32')
	}
	if a.null_count < -1 || a.null_count > a.length {
		return errors.new_literal(err_arrow_abi, .corrupt, 'invalid parent arrow null_count')
	}
	if a.null_count > 0 {
		return errors.new_literal(err_arrow_unsupported, .unsupported, 'parent struct nulls unsupported')
	}
	if a.n_buffers < 0 || a.n_buffers > 1 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'invalid parent arrow buffer count')
	}
	if a.n_buffers > 0 && C.query_arrow_buffers_is_nil(a) != 0 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'nil parent arrow buffers pointer')
	}

	n := int(s.n_children)
	rows := int(a.length)
	mut specs := []schema.FieldSpec{cap: n}
	defer {
		for j := 0; j < specs.len; j++ {
			unsafe { specs[j].name.free() }
		}
		unsafe { specs.free() }
	}
	mut child_kinds := []schema.FieldKind{len: n, cap: n}
	mut child_total_off := []int{len: n, cap: n}
	mut child_nulls := []int{len: n, cap: n}
	defer {
		unsafe {
			child_kinds.free()
			child_total_off.free()
			child_nulls.free()
		}
	}

	mut total_footprint := u64(0)

	for i := 0; i < n; i++ {
		cs := C.query_arrow_schema_child_at(s, i64(i))
		ca := C.query_arrow_array_child_at(a, i64(i))
		if cs == unsafe { nil } || ca == unsafe { nil } {
			return errors.new_literal(err_arrow_abi, .corrupt, 'nil child arrow schema or array')
		}
		if cs.dictionary != unsafe { nil } || ca.dictionary != unsafe { nil } {
			return errors.new_literal(err_arrow_unsupported, .unsupported, 'child arrow dictionary unsupported')
		}
		if cs.n_children != 0 || ca.n_children != 0 {
			return errors.new_literal(err_arrow_abi, .corrupt, 'leaf child arrow schema or array must have zero children')
		}
		if cs.format == unsafe { nil } || cs.name == unsafe { nil } {
			return errors.new_literal(err_arrow_abi, .corrupt, 'nil child arrow format or name')
		}
		kind := arrow_format_to_kind(cs.format)!
		fid_res := resolve_arrow_child_field_id(cs, i, cfg)!
		if ca.offset < 0 || ca.length < 0 {
			return errors.new_literal(err_arrow_abi, .corrupt, 'negative child arrow length or offset')
		}
		if ca.offset > max_i64 - ca.length {
			return errors.new_literal(err_overflow, .invalid_input, 'child arrow offset + length overflow')
		}
		if a.offset > max_i64 - a.length {
			return errors.new_literal(err_overflow, .invalid_input, 'arrow offset + length overflow')
		}
		if a.offset + a.length > ca.length {
			return errors.new_literal(err_arrow_abi, .corrupt, 'child arrow array shorter than parent slice')
		}
		if a.offset > max_i64 - ca.offset {
			return errors.new_literal(err_overflow, .invalid_input, 'arrow offset overflow')
		}
		total_off_64 := a.offset + ca.offset
		if total_off_64 > i64(max_i32) || a.length > i64(max_i32) - total_off_64 {
			return errors.new_literal(err_overflow, .invalid_input, 'arrow offset + length exceeds max_i32')
		}
		if ca.null_count < -1 || ca.null_count > ca.length {
			return errors.new_literal(err_arrow_abi, .corrupt, 'invalid child arrow null_count')
		}
		is_var := kind == .string_t || kind == .bytes_t
		req_bufs := if is_var { i64(3) } else { i64(2) }
		if ca.n_buffers != req_bufs {
			return errors.new_literal(err_arrow_abi, .corrupt, 'invalid child arrow buffer count')
		}
		if C.query_arrow_buffers_is_nil(ca) != 0 {
			return errors.new_literal(err_arrow_abi, .corrupt, 'nil child arrow buffers pointer')
		}
		buf0 := C.query_arrow_buffer_at(ca, 0)
		buf1 := C.query_arrow_buffer_at(ca, 1)
		if rows > 0 && buf1 == unsafe { nil } {
			return errors.new_literal(err_arrow_abi, .corrupt, 'nil child arrow value/offsets buffer')
		}
		if ca.null_count > 0 && buf0 == unsafe { nil } {
			return errors.new_literal(err_arrow_abi, .corrupt, 'non-zero null_count with nil validity buffer')
		}

		// Account minimum known column footprint (including any present validity bitmap)
		// BEFORE scanning validity bits, offsets, UTF-8, or float payloads.
		esize := kind_elem_size(kind)
		mut col_bytes := u64(0)
		if buf0 != unsafe { nil } && rows > 0 {
			col_bytes = memory.checked_add_u64(col_bytes, u64(bitmap_byte_len(rows))) or {
				return map_mem_err(err)
			}
		}
		if is_var {
			col_bytes = memory.checked_add_u64(col_bytes, (u64(rows) + 1) * 4) or {
				return map_mem_err(err)
			}
		} else if kind == .bool_t {
			col_bytes = memory.checked_add_u64(col_bytes, u64(bitmap_byte_len(rows))) or {
				return map_mem_err(err)
			}
		} else {
			col_bytes = memory.checked_add_u64(col_bytes, u64(rows) * u64(esize)) or {
				return map_mem_err(err)
			}
		}
		if col_bytes > cfg.max_bytes - total_footprint {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'arrow import exceeds max_bytes')
		}

		total_off := int(total_off_64)
		actual_nulls := if buf0 != unsafe { nil } && rows > 0 {
			count_nulls_in_range(unsafe { &u8(buf0) }, total_off, rows)
		} else {
			0
		}
		if ca.null_count >= 0 {
			if a.offset == 0 && ca.offset == 0 && a.length == ca.length {
				if i64(actual_nulls) != ca.null_count {
					return errors.new_literal(err_arrow_abi, .corrupt, 'arrow null_count disagrees with validity bitmap')
				}
			} else if i64(actual_nulls) > ca.null_count
				|| ca.null_count > ca.length - (a.length - i64(actual_nulls)) {
				return errors.new_literal(err_arrow_abi, .corrupt, 'arrow sliced null_count disagrees with validity bitmap')
			}
		}

		if cfg.policy == .zero_copy_adopt && rows > 0 {
			if esize > 1 && u64(buf1) % u64(esize) != 0 {
				return errors.new_literal(err_arrow_abi, .corrupt, 'unaligned arrow buffer for zero_copy_adopt')
			}
			if is_var && u64(buf1) % 4 != 0 {
				return errors.new_literal(err_arrow_abi, .corrupt, 'unaligned arrow offsets buffer for zero_copy_adopt')
			}
		}

		if is_var {
			if rows > 0 {
				mut prev_off := read_i32_unaligned(buf1, total_off)
				if prev_off < 0 {
					return errors.new_literal(err_arrow_abi, .corrupt, 'negative arrow varwidth start offset')
				}
				buf2 := C.query_arrow_buffer_at(ca, 2)
				if buf2 == unsafe { nil } && prev_off > 0 {
					return errors.new_literal(err_arrow_abi, .corrupt, 'non-zero arrow varwidth offset with nil data buffer')
				}
				for r := 0; r < rows; r++ {
					cur_off := read_i32_unaligned(buf1, total_off + r + 1)
					if cur_off < prev_off {
						return errors.new_literal(err_arrow_abi, .corrupt, 'non-monotonic arrow varwidth offsets')
					}
					slen := int(cur_off - prev_off)
					if slen > 0 {
						if buf2 == unsafe { nil } {
							return errors.new_literal(err_arrow_abi, .corrupt, 'nil arrow varwidth data buffer')
						}
						col_bytes = memory.checked_add_u64(col_bytes, u64(slen)) or {
							return map_mem_err(err)
						}
						if col_bytes > cfg.max_bytes - total_footprint {
							return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'arrow import exceeds max_bytes')
						}
						if kind == .string_t && bitmap_is_valid(unsafe { &u8(buf0) }, total_off + r) {
							sview := unsafe { (&u8(voidptr(u64(buf2) + u64(prev_off)))).vbytes(slen) }
							bytes.validate_utf8(sview) or {
								errors.destroy_error(err)
								return errors.new_literal(err_invalid_utf8, .invalid_input, 'invalid UTF-8 in arrow string column')
							}
						}
					}
					prev_off = cur_off
				}
			}
		} else if (kind == .f32_t || kind == .f64_t) && cfg.nan_policy == .reject_nan && rows > 0 {
			for r := 0; r < rows; r++ {
				if bitmap_is_valid(unsafe { &u8(buf0) }, total_off + r) {
					finite := if kind == .f32_t {
						math.is_finite(f64(read_f32_unaligned(buf1, total_off + r)))
					} else {
						math.is_finite(read_f64_unaligned(buf1, total_off + r))
					}
					if !finite {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite float in arrow column rejected by NaNPolicy.reject_nan')
					}
				}
			}
		}
		total_footprint = memory.checked_add_u64(total_footprint, col_bytes) or {
			return map_mem_err(err)
		}
		if total_footprint > cfg.max_bytes {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'arrow import exceeds max_bytes')
		}

		cname := cstr_to_owned_string(cs.name)!
		nullable := (cs.flags & i64(C.ARROW_FLAG_NULLABLE)) != 0
		if !nullable && actual_nulls > 0 {
			if cname.len > 0 {
				unsafe { cname.free() }
			}
			return errors.new_literal(err_arrow_abi, .corrupt, 'non-nullable arrow child contains nulls')
		}
		req := if nullable {
			schema.FieldRequirement.optional
		} else {
			schema.FieldRequirement.required
		}
		specs << schema.FieldSpec{
			id:          fid_res.id
			name:        cname
			kind:        kind
			requirement: req
		}
		child_kinds[i] = kind
		child_total_off[i] = total_off
		child_nulls[i] = actual_nulls
	}

	if a.n_buffers > 0 && a.length > 0 {
		pvalid := C.query_arrow_buffer_at(a, 0)
		if pvalid != unsafe { nil }
			&& count_nulls_in_range(unsafe { &u8(pvalid) }, int(a.offset), int(a.length)) > 0 {
			return errors.new_literal(err_arrow_unsupported, .unsupported, 'parent struct validity bitmap nulls unsupported')
		}
	}

	mut derived_sch := schema.new_schema('arrow_batch', schema.SchemaVersion{ major: 1 },
		specs, cfg.schema_limits) or {
		errors.destroy_error(err)
		return errors.new_literal(err_schema_invalid, .invalid_input, 'arrow schema validation failed')
	}
	mut ok := false
	defer {
		if !ok {
			derived_sch.destroy()
		}
	}

	// codec.schema sorts fields by ascending id; sort child indices by specs[i].id ascending
	// without calling methods on derived_sch (avoids V 0.5.3 defer memdup).
	mut slot_to_child := []int{len: n, cap: n}
	defer {
		unsafe { slot_to_child.free() }
	}
	for i := 0; i < n; i++ {
		slot_to_child[i] = i
	}
	for i := 1; i < n; i++ {
		key_idx := slot_to_child[i]
		key_id := specs[key_idx].id
		mut j := i - 1
		for j >= 0 && specs[slot_to_child[j]].id > key_id {
			slot_to_child[j + 1] = slot_to_child[j]
			j--
		}
		slot_to_child[j + 1] = key_idx
	}

	mut new_cols := []&ColBlock{len: n, cap: n, init: unsafe { nil }}
	defer {
		if !ok {
			for j := 0; j < n; j++ {
				if new_cols[j] != unsafe { nil } {
					release_col_block(new_cols[j])
				}
			}
			unsafe { new_cols.free() }
		}
	}

	mut batch_bytes := u64(0)

	if cfg.policy == .copy {
		alloc_rows := if rows > 0 { rows } else { 1 }
		for slot := 0; slot < n; slot++ {
			src_i := slot_to_child[slot]
			ca := C.query_arrow_array_child_at(a, i64(src_i))
			kind := child_kinds[src_i]
			total_off := child_total_off[src_i]
			buf0 := C.query_arrow_buffer_at(ca, 0)
			buf1 := C.query_arrow_buffer_at(ca, 1)
			mut max_str := 1
			if (kind == .string_t || kind == .bytes_t) && rows > 0 {
				start0 := read_i32_unaligned(buf1, total_off)
				endn := read_i32_unaligned(buf1, total_off + rows)
				if endn > start0 {
					max_str = int(endn - start0)
				}
			}
			mut blk := alloc_native_col_block_unbudgeted(kind, alloc_rows, max_str)!
			new_cols[slot] = blk
			if rows > 0 {
				for r := 0; r < rows; r++ {
					if !bitmap_is_valid(unsafe { &u8(buf0) }, total_off + r) {
						bitmap_clear_valid(blk.valid_ptr, r)
						blk.nulls_total++
						if kind == .string_t || kind == .bytes_t {
							unsafe {
								blk.offsets_ptr[r + 1] = i32(blk.data_len)
							}
						} else if kind == .bool_t {
							bitmap_clear_valid(unsafe { &u8(blk.data_ptr) }, r)
						}
						continue
					}
					bitmap_set_valid(blk.valid_ptr, r)
					if kind == .bool_t {
						if bitmap_is_valid(unsafe { &u8(buf1) }, total_off + r) {
							bitmap_set_valid(unsafe { &u8(blk.data_ptr) }, r)
						} else {
							bitmap_clear_valid(unsafe { &u8(blk.data_ptr) }, r)
						}
					} else if kind == .string_t || kind == .bytes_t {
						buf2 := C.query_arrow_buffer_at(ca, 2)
						s_off := read_i32_unaligned(buf1, total_off + r)
						e_off := read_i32_unaligned(buf1, total_off + r + 1)
						slen := int(e_off - s_off)
						if slen > 0 {
							unsafe {
								vmemcpy(voidptr(u64(blk.data_ptr) + u64(blk.data_len)),
									voidptr(u64(buf2) + u64(s_off)), slen)
							}
						}
						blk.data_len += slen
						unsafe {
							blk.offsets_ptr[r + 1] = i32(blk.data_len)
						}
					} else {
						es := blk.elem_size
						unsafe {
							vmemcpy(voidptr(u64(blk.data_ptr) + u64(r) * u64(es)),
								voidptr(u64(buf1) + u64(total_off + r) * u64(es)), es)
						}
					}
				}
			}
			blk.total_rows = rows
			blk.logical_bytes = compute_block_logical_bytes(blk, rows)
			batch_bytes += blk.logical_bytes
		}
		C.query_arrow_release_array(a)
	} else {
		raw_owner := unsafe { C.query_arrow_alloc_block(sizeof(ForeignArrowOwner)) }
		if raw_owner == unsafe { nil } {
			return errors.new_literal(err_limit_exceeded, .unavailable, 'foreign arrow owner allocation failed')
		}
		mut owner := unsafe { &ForeignArrowOwner(raw_owner) }
		stdatomic.store_u64(unsafe { &owner.refcount }, u64(n))

		for slot := 0; slot < n; slot++ {
			src_i := slot_to_child[slot]
			raw_blk := unsafe { C.query_arrow_alloc_block(sizeof(ColBlock)) }
			if raw_blk == unsafe { nil } {
				// Release remaining owner refs not yet assigned to ColBlocks.
				remaining := u64(n - slot)
				if stdatomic.fetch_sub_u64(unsafe { &owner.refcount }, remaining) == remaining {
					unsafe { C.query_arrow_free(raw_owner) }
				}
				return errors.new_literal(err_limit_exceeded, .unavailable, 'foreign column block allocation failed')
			}
			ca := C.query_arrow_array_child_at(a, i64(src_i))
			kind := child_kinds[src_i]
			esize := kind_elem_size(kind)
			buf0 := C.query_arrow_buffer_at(ca, 0)
			buf1 := C.query_arrow_buffer_at(ca, 1)
			is_var := kind == .string_t || kind == .bytes_t

			mut blk := unsafe { &ColBlock(raw_blk) }
			stdatomic.store_u64(unsafe { &blk.refcount }, 1)
			blk.kind = kind
			blk.total_rows = rows
			blk.nulls_total = child_nulls[src_i]
			blk.elem_size = esize
			blk.align_val = if esize > 1 { u64(esize) } else { u64(1) }
			blk.is_foreign = true
			blk.valid_ptr = unsafe { &u8(buf0) }
			blk.base_bit_offset = child_total_off[src_i]
			blk.foreign_owner = owner
			if is_var {
				blk.offsets_ptr = unsafe { &i32(buf1) }
				blk.data_ptr = C.query_arrow_buffer_at(ca, 2)
				if rows > 0 {
					s0 := read_i32_unaligned(buf1, child_total_off[src_i])
					en := read_i32_unaligned(buf1, child_total_off[src_i] + rows)
					blk.data_len = int(en - s0)
				}
			} else {
				blk.data_ptr = buf1
			}
			blk.logical_bytes = compute_block_logical_bytes(blk, rows)
			batch_bytes += blk.logical_bytes
			new_cols[slot] = blk
		}
		C.query_arrow_move_array(unsafe { &owner.arr }, a)
	}

	ok = true
	return Batch{
		sch:         derived_sch
		cols:        new_cols
		row_offset:  0
		rows:        rows
		bytes_total: batch_bytes
		initialized: true
	}
}

// import_arrow_batch validates and imports an Arrow C Data Interface struct batch ("+s").
// Precondition: foreign Arrow arrays and metadata buffers are trusted, live, sufficiently sized in-process allocations.
// On error: neither s nor a is released or modified (caller retains ownership).
// On success: s is always released; a is released (.copy) or moved into a ref-counted foreign owner (.zero_copy_adopt).
pub fn import_arrow_batch(mut s &C.ArrowSchema, mut a &C.ArrowArray, cfg ArrowImportConfig) !Batch {
	batch := import_arrow_array_with_schema(s, mut a, cfg)!
	C.query_arrow_release_schema(s)
	return batch
}

// import_arrow_export imports from an ArrowBatchExport without exposing C types to callers.
// Consumes and invalidates e on success; leaves e untouched on error.
pub fn import_arrow_export(mut e ArrowBatchExport, cfg ArrowImportConfig) !Batch {
	cfg.validate()!
	if !e.is_valid() {
		return errors.new_literal(err_arrow_released, .closed, 'arrow export released or invalid')
	}
	mut s := e.c_schema
	mut a := e.c_array
	batch := import_arrow_batch(mut s, mut a, cfg)!
	e.release()
	return batch
}
