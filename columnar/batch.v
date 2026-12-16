module columnar

import base.errors
import base.resources
import codec.schema
import kernels.bytes
import memory
import sync.stdatomic

struct LeasePinNode {
mut:
	lease resources.Lease
	prev  &LeasePinNode = unsafe { nil }
	next  &LeasePinNode = unsafe { nil }
}

struct LeasePinRegistry {
mut:
	lock u64
	head &LeasePinNode = unsafe { nil }
}

const g_lease_pins = LeasePinRegistry{}

fn lease_pin_acquire(lease resources.Lease) !&LeasePinNode {
	raw := unsafe { vcalloc(int(sizeof(LeasePinNode))) }
	if raw == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'lease pin allocation failed')
	}
	mut node := unsafe { &LeasePinNode(raw) }
	node.lease = lease
	mut reg := unsafe { &LeasePinRegistry(&g_lease_pins) }
	for !stdatomic.compare_and_swap_u64(&reg.lock, 0, 1) {
	}
	mut old_head := reg.head
	node.next = old_head
	node.prev = unsafe { nil }
	if old_head != unsafe { nil } {
		old_head.prev = node
	}
	reg.head = node
	stdatomic.store_u64(&reg.lock, 0)
	return node
}

fn lease_pin_release(node_in &LeasePinNode) {
	if node_in == unsafe { nil } {
		return
	}
	mut node := unsafe { node_in }
	mut reg := unsafe { &LeasePinRegistry(&g_lease_pins) }
	for !stdatomic.compare_and_swap_u64(&reg.lock, 0, 1) {
	}
	if node.prev != unsafe { nil } {
		node.prev.next = node.next
	} else {
		reg.head = node.next
	}
	if node.next != unsafe { nil } {
		node.next.prev = node.prev
	}
	node.prev = unsafe { nil }
	node.next = unsafe { nil }
	stdatomic.store_u64(&reg.lock, 0)
	node.lease.close()
	unsafe { free(node) }
}

struct ForeignArrowOwner {
mut:
	refcount u64
	arr      C.ArrowArray
}

struct ColBlock {
mut:
	refcount        u64
	kind            schema.FieldKind
	total_rows      int
	nulls_total     int
	elem_size       int
	align_val       u64
	is_foreign      bool
	data_raw        voidptr
	offsets_raw     voidptr
	valid_raw       voidptr
	data_len        int
	data_cap        int
	has_lease       bool
	lease_pin       &LeasePinNode = unsafe { nil }
	data_ptr        voidptr
	offsets_ptr     &i32 = unsafe { nil }
	valid_ptr       &u8  = unsafe { nil }
	base_bit_offset int
	logical_bytes   u64
	foreign_owner   &ForeignArrowOwner = unsafe { nil }
}

fn retain_col_block(blk &ColBlock) {
	if blk != unsafe { nil } {
		stdatomic.fetch_add_u64(unsafe { &blk.refcount }, 1)
	}
}

fn release_foreign_arrow_owner(owner &ForeignArrowOwner) {
	if owner == unsafe { nil } {
		return
	}
	if stdatomic.fetch_sub_u64(unsafe { &owner.refcount }, 1) == 1 {
		C.query_arrow_release_array(unsafe { &owner.arr })
		unsafe { C.query_arrow_free(owner) }
	}
}

fn release_col_block(blk &ColBlock) {
	if blk == unsafe { nil } {
		return
	}
	if stdatomic.fetch_sub_u64(unsafe { &blk.refcount }, 1) == 1 {
		mut mblk := unsafe { blk }
		if mblk.is_foreign {
			release_foreign_arrow_owner(mblk.foreign_owner)
		} else {
			if mblk.data_raw != unsafe { nil } {
				unsafe { C.query_arrow_free(mblk.data_raw) }
				mblk.data_raw = unsafe { nil }
			}
			if mblk.offsets_raw != unsafe { nil } {
				unsafe { C.query_arrow_free(mblk.offsets_raw) }
				mblk.offsets_raw = unsafe { nil }
			}
			if mblk.valid_raw != unsafe { nil } {
				unsafe { C.query_arrow_free(mblk.valid_raw) }
				mblk.valid_raw = unsafe { nil }
			}
			if mblk.has_lease {
				lease_pin_release(mblk.lease_pin)
				mblk.lease_pin = unsafe { nil }
				mblk.has_lease = false
			}
		}
		unsafe { C.query_arrow_free(mblk) }
	}
}

fn kind_elem_size(kind schema.FieldKind) int {
	return match kind {
		.i8_t, .u8_t { 1 }
		.i16_t, .u16_t { 2 }
		.i32_t, .u32_t, .f32_t { 4 }
		.i64_t, .u64_t, .f64_t { 8 }
		else { 0 }
	}
}

fn clone_schema_internal(s &schema.Schema) !schema.Schema {
	if s == unsafe { nil } || !s.is_valid() {
		return errors.new_literal(err_schema_invalid, .invalid_input, 'invalid schema')
	}
	n := s.field_count()
	mut max_name_len := s.name().len
	if max_name_len < 1 {
		max_name_len = 1
	}
	mut specs := []schema.FieldSpec{cap: n}
	defer {
		unsafe { specs.free() }
	}
	for i := 0; i < n; i++ {
		fv := s.field_at(i) or {
			errors.destroy_error(err)
			return errors.new_literal(err_schema_invalid, .invalid_input, 'schema field lookup failed')
		}
		if fv.name.len > max_name_len {
			max_name_len = fv.name.len
		}
		specs << schema.FieldSpec{
			id:          fv.id
			name:        fv.name
			kind:        fv.kind
			requirement: fv.requirement
			default_val: fv.default_val
			max_bytes:   fv.max_bytes
		}
	}
	max_f := if n > 0 { n } else { 1 }
	return schema.new_schema(s.name(), s.version(), specs, schema.SchemaLimits{
		max_fields:     max_f
		max_name_bytes: max_name_len
	}) or {
		errors.destroy_error(err)
		return errors.new_literal(err_schema_invalid, .invalid_input, 'schema clone failed')
	}
}

fn alloc_native_col_block(kind schema.FieldKind, max_rows int, max_str_bytes int, use_budget bool, mut budget resources.Budget) !&ColBlock {
	if max_rows <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_rows must be positive')
	}
	esize := kind_elem_size(kind)
	vbytes := bitmap_byte_len(max_rows)
	valid_alloc := memory.checked_add_u64(u64(vbytes), arrow_alignment - 1) or {
		return map_mem_err(err)
	}
	mut data_count := 0
	mut offsets_count := 0
	mut data_alloc := u64(0)
	mut offsets_alloc := u64(0)
	mut total_budget_bytes := valid_alloc
	if kind == .bool_t {
		data_count = vbytes
		data_alloc = memory.checked_add_u64(u64(data_count), arrow_alignment - 1) or {
			return map_mem_err(err)
		}
		total_budget_bytes = memory.checked_add_u64(total_budget_bytes, data_alloc) or {
			return map_mem_err(err)
		}
	} else if kind == .string_t || kind == .bytes_t {
		if max_rows > max_i32 - 1 {
			return errors.new_literal(err_overflow, .invalid_input, 'max_rows overflow for varwidth column')
		}
		if max_str_bytes <= 0 {
			return errors.new_literal(err_invalid_config, .invalid_input, 'max_string_bytes must be positive')
		}
		offsets_count = max_rows + 1
		data_count = max_str_bytes
		o_pay := memory.checked_mul_u64(u64(offsets_count), u64(sizeof(i32))) or {
			return map_mem_err(err)
		}
		offsets_alloc = memory.checked_add_u64(o_pay, arrow_alignment - 1) or {
			return map_mem_err(err)
		}
		data_alloc = memory.checked_add_u64(u64(data_count), arrow_alignment - 1) or {
			return map_mem_err(err)
		}
		total_budget_bytes = memory.checked_add_u64(total_budget_bytes, offsets_alloc) or {
			return map_mem_err(err)
		}
		total_budget_bytes = memory.checked_add_u64(total_budget_bytes, data_alloc) or {
			return map_mem_err(err)
		}
	} else if esize > 0 {
		d_pay := memory.checked_mul_u64(u64(max_rows), u64(esize)) or { return map_mem_err(err) }
		if d_pay > u64(max_int) {
			return errors.new_literal(err_overflow, .invalid_input, 'column byte size overflow')
		}
		data_count = int(d_pay)
		data_alloc = memory.checked_add_u64(d_pay, arrow_alignment - 1) or {
			return map_mem_err(err)
		}
		total_budget_bytes = memory.checked_add_u64(total_budget_bytes, data_alloc) or {
			return map_mem_err(err)
		}
	} else {
		return errors.new_literal(err_schema_invalid, .invalid_input, 'unsupported field kind')
	}

	mut has_lease := false
	mut lease_pin := unsafe { &LeasePinNode(nil) }
	if use_budget {
		mut lease := budget.acquire(total_budget_bytes) or { return map_mem_err(err) }
		lease_pin = lease_pin_acquire(lease) or {
			lease.close()
			return err
		}
		has_lease = true
	}

	raw_blk := unsafe { C.query_arrow_alloc_block(sizeof(ColBlock)) }
	if raw_blk == unsafe { nil } {
		if has_lease {
			lease_pin_release(lease_pin)
		}
		return errors.new_literal(err_limit_exceeded, .unavailable, 'column block allocation failed')
	}
	mut blk := unsafe { &ColBlock(raw_blk) }
	valid_raw := unsafe { C.query_arrow_alloc_block(uint(valid_alloc)) }
	if valid_raw == unsafe { nil } {
		unsafe { C.query_arrow_free(raw_blk) }
		if has_lease {
			lease_pin_release(lease_pin)
		}
		return errors.new_literal(err_limit_exceeded, .unavailable, 'validity buffer allocation failed')
	}
	data_raw := unsafe { C.query_arrow_alloc_block(uint(data_alloc)) }
	if data_raw == unsafe { nil } {
		unsafe { C.query_arrow_free(valid_raw) }
		unsafe { C.query_arrow_free(raw_blk) }
		if has_lease {
			lease_pin_release(lease_pin)
		}
		return errors.new_literal(err_limit_exceeded, .unavailable, 'data buffer allocation failed')
	}
	mut offsets_raw := unsafe { nil }
	if offsets_count > 0 {
		offsets_raw = unsafe { C.query_arrow_alloc_block(uint(offsets_alloc)) }
		if offsets_raw == unsafe { nil } {
			unsafe { C.query_arrow_free(data_raw) }
			unsafe { C.query_arrow_free(valid_raw) }
			unsafe { C.query_arrow_free(raw_blk) }
			if has_lease {
				lease_pin_release(lease_pin)
			}
			return errors.new_literal(err_limit_exceeded, .unavailable, 'offsets buffer allocation failed')
		}
	}

	vaddr := memory.align_up(u64(valid_raw), arrow_alignment) or {
		if offsets_raw != unsafe { nil } {
			unsafe { C.query_arrow_free(offsets_raw) }
		}
		unsafe { C.query_arrow_free(data_raw) }
		unsafe { C.query_arrow_free(valid_raw) }
		unsafe { C.query_arrow_free(raw_blk) }
		if has_lease {
			lease_pin_release(lease_pin)
		}
		return map_mem_err(err)
	}
	daddr := memory.align_up(u64(data_raw), arrow_alignment) or {
		if offsets_raw != unsafe { nil } {
			unsafe { C.query_arrow_free(offsets_raw) }
		}
		unsafe { C.query_arrow_free(data_raw) }
		unsafe { C.query_arrow_free(valid_raw) }
		unsafe { C.query_arrow_free(raw_blk) }
		if has_lease {
			lease_pin_release(lease_pin)
		}
		return map_mem_err(err)
	}
	mut o_ptr := unsafe { &i32(nil) }
	if offsets_count > 0 {
		oaddr := memory.align_up(u64(offsets_raw), arrow_alignment) or {
			unsafe { C.query_arrow_free(offsets_raw) }
			unsafe { C.query_arrow_free(data_raw) }
			unsafe { C.query_arrow_free(valid_raw) }
			unsafe { C.query_arrow_free(raw_blk) }
			if has_lease {
				lease_pin_release(lease_pin)
			}
			return map_mem_err(err)
		}
		o_ptr = unsafe { &i32(voidptr(oaddr)) }
	}
	stdatomic.store_u64(unsafe { &blk.refcount }, 1)
	blk.kind = kind
	blk.total_rows = max_rows
	blk.nulls_total = 0
	blk.elem_size = esize
	blk.align_val = arrow_alignment
	blk.is_foreign = false
	blk.valid_raw = valid_raw
	blk.data_raw = data_raw
	blk.offsets_raw = offsets_raw
	blk.data_len = 0
	blk.data_cap = data_count
	blk.has_lease = has_lease
	blk.lease_pin = lease_pin
	blk.data_ptr = voidptr(daddr)
	blk.offsets_ptr = o_ptr
	blk.valid_ptr = unsafe { &u8(voidptr(vaddr)) }
	blk.base_bit_offset = 0
	blk.logical_bytes = 0
	blk.foreign_owner = unsafe { nil }
	return blk
}

fn alloc_native_col_block_unbudgeted(kind schema.FieldKind, max_rows int, max_str_bytes int) !&ColBlock {
	mut dummy := resources.Budget{}
	return alloc_native_col_block(kind, max_rows, max_str_bytes, false, mut dummy)
}

fn compute_block_logical_bytes(blk &ColBlock, rows int) u64 {
	if rows <= 0 {
		return 0
	}
	vbytes := u64(bitmap_byte_len(rows))
	if blk.kind == .bool_t {
		return vbytes + vbytes
	}
	if blk.kind == .string_t || blk.kind == .bytes_t {
		return u64(rows + 1) * u64(sizeof(i32)) + u64(blk.data_len) + vbytes
	}
	return u64(rows) * u64(blk.elem_size) + vbytes
}

// BatchBuilder constructs an equal-length immutable Batch validated against a codec.schema.Schema.
// Single owner; call destroy() idempotently under -gc none.
pub struct BatchBuilder {
mut:
	sch          schema.Schema
	cfg          BatchConfig
	cols         []&ColBlock
	col_rows     []int
	col_nullable []bool
	initialized  bool
}

// Batch is an immutable equal-length columnar record batch backed by codec.schema.Schema
// and atomically ref-counted 64-byte-aligned column blocks.
// Call destroy() idempotently under -gc none.
pub struct Batch {
mut:
	sch         schema.Schema
	cols        []&ColBlock
	row_offset  int
	rows        int
	bytes_total u64
	initialized bool
}

fn init_batch_builder(s &schema.Schema, cfg BatchConfig, use_budget bool, mut budget resources.Budget) !BatchBuilder {
	cfg.validate()!
	if s == unsafe { nil } || !s.is_valid() {
		return errors.new_literal(err_schema_invalid, .invalid_input, 'invalid schema')
	}
	n := s.field_count()
	if n <= 0 || n > max_columns {
		return errors.new_literal(err_schema_invalid, .invalid_input, 'schema field count out of bounds')
	}
	mut has_varwidth := false
	for i := 0; i < n; i++ {
		fv := s.field_at(i) or {
			errors.destroy_error(err)
			return errors.new_literal(err_schema_invalid, .invalid_input, 'schema field lookup failed')
		}
		if fv.kind == .string_t || fv.kind == .bytes_t {
			has_varwidth = true
		}
	}
	if has_varwidth && (cfg.max_string_bytes == 0 || cfg.max_string_bytes > u64(max_i32)) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'batch max_string_bytes must be in 1..max_i32 for string/bytes schemas')
	}

	mut sch_copy := clone_schema_internal(s)!
	mut ok := false
	defer {
		if !ok {
			sch_copy.destroy()
		}
	}

	mut cols := []&ColBlock{len: n, cap: n, init: unsafe { nil }}
	mut col_rows := []int{len: n, cap: n}
	mut col_nullable := []bool{len: n, cap: n}
	defer {
		if !ok {
			for j := 0; j < n; j++ {
				if cols[j] != unsafe { nil } {
					release_col_block(cols[j])
				}
			}
			unsafe {
				cols.free()
				col_rows.free()
				col_nullable.free()
			}
		}
	}

	for i := 0; i < n; i++ {
		fv := sch_copy.field_at(i) or {
			errors.destroy_error(err)
			return errors.new_literal(err_schema_invalid, .invalid_input, 'schema field lookup failed')
		}
		col_nullable[i] = fv.requirement != .required
		cols[i] = alloc_native_col_block(fv.kind, cfg.max_rows, int(cfg.max_string_bytes),
			use_budget, mut budget)!
	}

	ok = true
	return BatchBuilder{
		sch:          sch_copy
		cfg:          cfg
		cols:         cols
		col_rows:     col_rows
		col_nullable: col_nullable
		initialized:  true
	}
}

// new_batch_builder constructs a BatchBuilder from an explicit Schema and BatchConfig.
pub fn new_batch_builder(s &schema.Schema, cfg BatchConfig) !BatchBuilder {
	mut dummy := resources.Budget{}
	return init_batch_builder(s, cfg, false, mut dummy)
}

// new_batch_builder_with_budget constructs a BatchBuilder reserving buffers from budget.
pub fn new_batch_builder_with_budget(s &schema.Schema, cfg BatchConfig, mut budget resources.Budget) !BatchBuilder {
	return init_batch_builder(s, cfg, true, mut budget)
}

fn (mut bb BatchBuilder) check_append(col_idx int, expected schema.FieldKind) !&ColBlock {
	if !bb.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch builder')
	}
	if col_idx < 0 || col_idx >= bb.cols.len {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'column index out of bounds')
	}
	mut blk := bb.cols[col_idx]
	if blk.kind != expected {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'column type mismatch')
	}
	if bb.col_rows[col_idx] >= blk.total_rows {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'batch builder row capacity exceeded')
	}
	return blk
}

fn (mut bb BatchBuilder) append_fixed[T](col_idx int, expected schema.FieldKind, val T) ! {
	mut blk := bb.check_append(col_idx, expected)!
	row := bb.col_rows[col_idx]
	unsafe {
		mut p := &T(blk.data_ptr)
		p[row] = val
	}
	bitmap_set_valid(blk.valid_ptr, row)
	bb.col_rows[col_idx] = row + 1
}

// append_bool appends a boolean value to column col_idx.
pub fn (mut bb BatchBuilder) append_bool(col_idx int, val bool) ! {
	mut blk := bb.check_append(col_idx, .bool_t)!
	row := bb.col_rows[col_idx]
	bptr := unsafe { &u8(blk.data_ptr) }
	if val {
		bitmap_set_valid(bptr, row)
	} else {
		bitmap_clear_valid(bptr, row)
	}
	bitmap_set_valid(blk.valid_ptr, row)
	bb.col_rows[col_idx] = row + 1
}

// append_i8 appends an i8 value to column col_idx.
pub fn (mut bb BatchBuilder) append_i8(col_idx int, val i8) ! {
	bb.append_fixed[i8](col_idx, .i8_t, val)!
}

// append_i16 appends an i16 value to column col_idx.
pub fn (mut bb BatchBuilder) append_i16(col_idx int, val i16) ! {
	bb.append_fixed[i16](col_idx, .i16_t, val)!
}

// append_i32 appends an i32 value to column col_idx.
pub fn (mut bb BatchBuilder) append_i32(col_idx int, val i32) ! {
	bb.append_fixed[i32](col_idx, .i32_t, val)!
}

// append_i64 appends an i64 value to column col_idx.
pub fn (mut bb BatchBuilder) append_i64(col_idx int, val i64) ! {
	bb.append_fixed[i64](col_idx, .i64_t, val)!
}

// append_u8 appends a u8 value to column col_idx.
pub fn (mut bb BatchBuilder) append_u8(col_idx int, val u8) ! {
	bb.append_fixed[u8](col_idx, .u8_t, val)!
}

// append_u16 appends a u16 value to column col_idx.
pub fn (mut bb BatchBuilder) append_u16(col_idx int, val u16) ! {
	bb.append_fixed[u16](col_idx, .u16_t, val)!
}

// append_u32 appends a u32 value to column col_idx.
pub fn (mut bb BatchBuilder) append_u32(col_idx int, val u32) ! {
	bb.append_fixed[u32](col_idx, .u32_t, val)!
}

// append_u64 appends a u64 value to column col_idx.
pub fn (mut bb BatchBuilder) append_u64(col_idx int, val u64) ! {
	bb.append_fixed[u64](col_idx, .u64_t, val)!
}

// append_f32 appends an f32 value to column col_idx, enforcing cfg.nan_policy.
pub fn (mut bb BatchBuilder) append_f32(col_idx int, val f32) ! {
	if !bb.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch builder')
	}
	if !is_valid_float_for_policy(val, bb.cfg.nan_policy) {
		return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f32 rejected by NaNPolicy.reject_nan')
	}
	bb.append_fixed[f32](col_idx, .f32_t, val)!
}

// append_f64 appends an f64 value to column col_idx, enforcing cfg.nan_policy.
pub fn (mut bb BatchBuilder) append_f64(col_idx int, val f64) ! {
	if !bb.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch builder')
	}
	if !is_valid_float_for_policy(val, bb.cfg.nan_policy) {
		return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f64 rejected by NaNPolicy.reject_nan')
	}
	bb.append_fixed[f64](col_idx, .f64_t, val)!
}

// append_string appends a validated UTF-8 string to column col_idx.
pub fn (mut bb BatchBuilder) append_string(col_idx int, val string) ! {
	mut blk := bb.check_append(col_idx, .string_t)!
	if val != '' {
		view := unsafe { val.str.vbytes(val.len) }
		bytes.validate_utf8(view) or {
			errors.destroy_error(err)
			return errors.new_literal(err_invalid_utf8, .invalid_input, 'invalid UTF-8 in batch string')
		}
	}
	if val.len > blk.data_cap - blk.data_len {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'batch string data capacity exceeded')
	}
	row := bb.col_rows[col_idx]
	if val != '' {
		unsafe {
			vmemcpy(voidptr(u64(blk.data_ptr) + u64(blk.data_len)), val.str, val.len)
		}
	}
	new_end := blk.data_len + val.len
	unsafe {
		blk.offsets_ptr[row + 1] = i32(new_end)
	}
	bitmap_set_valid(blk.valid_ptr, row)
	blk.data_len = new_end
	bb.col_rows[col_idx] = row + 1
}

// append_bytes appends binary bytes to column col_idx.
pub fn (mut bb BatchBuilder) append_bytes(col_idx int, val []u8) ! {
	mut blk := bb.check_append(col_idx, .bytes_t)!
	if val.len > blk.data_cap - blk.data_len {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'batch bytes data capacity exceeded')
	}
	row := bb.col_rows[col_idx]
	if val.len > 0 {
		unsafe {
			vmemcpy(voidptr(u64(blk.data_ptr) + u64(blk.data_len)), val.data, val.len)
		}
	}
	new_end := blk.data_len + val.len
	unsafe {
		blk.offsets_ptr[row + 1] = i32(new_end)
	}
	bitmap_set_valid(blk.valid_ptr, row)
	blk.data_len = new_end
	bb.col_rows[col_idx] = row + 1
}

// append_null appends a NULL entry to column col_idx (fails with err_null_disallowed if required).
pub fn (mut bb BatchBuilder) append_null(col_idx int) ! {
	if !bb.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch builder')
	}
	if col_idx < 0 || col_idx >= bb.cols.len {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'column index out of bounds')
	}
	if !bb.col_nullable[col_idx] {
		return errors.new_literal(err_null_disallowed, .invalid_input, 'null value disallowed for required schema field')
	}
	mut blk := bb.cols[col_idx]
	row := bb.col_rows[col_idx]
	if row >= blk.total_rows {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'batch builder row capacity exceeded')
	}
	if blk.kind == .string_t || blk.kind == .bytes_t {
		unsafe {
			blk.offsets_ptr[row + 1] = i32(blk.data_len)
		}
	} else if blk.kind == .bool_t {
		bitmap_clear_valid(unsafe { &u8(blk.data_ptr) }, row)
	}
	bitmap_clear_valid(blk.valid_ptr, row)
	blk.nulls_total++
	bb.col_rows[col_idx] = row + 1
}

// finish verifies equal row counts across all columns and transfers ownership into a Batch.
// On err_length_mismatch, bb remains intact so the caller may complete or destroy it.
pub fn (mut bb BatchBuilder) finish() !Batch {
	if !bb.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch builder')
	}
	n := bb.cols.len
	row_cnt := if n > 0 { bb.col_rows[0] } else { 0 }
	for i := 1; i < n; i++ {
		if bb.col_rows[i] != row_cnt {
			return errors.new_literal(err_length_mismatch, .invalid_input, 'ragged column lengths in batch builder')
		}
	}
	mut total_bytes := u64(0)
	for i := 0; i < n; i++ {
		mut blk := bb.cols[i]
		blk.total_rows = row_cnt
		blk.logical_bytes = compute_block_logical_bytes(blk, row_cnt)
		total_bytes += blk.logical_bytes
	}
	sch := bb.sch
	cols := bb.cols
	if bb.col_rows.cap > 0 {
		unsafe { bb.col_rows.free() }
	}
	if bb.col_nullable.cap > 0 {
		unsafe { bb.col_nullable.free() }
	}
	bb.sch = schema.Schema{}
	bb.cols = []&ColBlock{}
	bb.initialized = false
	return Batch{
		sch:         sch
		cols:        cols
		row_offset:  0
		rows:        row_cnt
		bytes_total: total_bytes
		initialized: true
	}
}

// destroy releases all builder resources idempotently under -gc none.
pub fn (mut bb BatchBuilder) destroy() {
	if !bb.initialized && bb.cols.cap == 0 && !bb.sch.is_valid() {
		return
	}
	for i := 0; i < bb.cols.len; i++ {
		release_col_block(bb.cols[i])
	}
	if bb.cols.cap > 0 {
		unsafe { bb.cols.free() }
	}
	if bb.col_rows.cap > 0 {
		unsafe { bb.col_rows.free() }
	}
	if bb.col_nullable.cap > 0 {
		unsafe { bb.col_nullable.free() }
	}
	bb.sch.destroy()
	bb.initialized = false
}

// is_valid reports whether b is initialized and not destroyed.
pub fn (b &Batch) is_valid() bool {
	return b.initialized
}

// row_count returns the number of logical rows in b.
pub fn (b &Batch) row_count() int {
	return if b.initialized { b.rows } else { 0 }
}

// column_count returns the number of columns in b.
pub fn (b &Batch) column_count() int {
	return if b.initialized { b.sch.field_count() } else { 0 }
}

// size_bytes returns the logical byte footprint of b.
pub fn (b &Batch) size_bytes() u64 {
	return if b.initialized { b.bytes_total } else { 0 }
}

// column_index returns the 0-based column index for name, or none if absent.
pub fn (b &Batch) column_index(name string) ?int {
	if !b.initialized {
		return none
	}
	n := b.sch.field_count()
	for i := 0; i < n; i++ {
		fv := b.sch.field_at(i) or {
			errors.destroy_error(err)
			return none
		}
		if fv.name == name {
			return i
		}
	}
	return none
}

// field_at returns the FieldView at col_idx.
pub fn (b &Batch) field_at(col_idx int) !schema.FieldView {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	return b.sch.field_at(col_idx)
}

// clone_schema returns an independent owned copy of b's Schema.
pub fn (b &Batch) clone_schema() !schema.Schema {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	return clone_schema_internal(&b.sch)
}

// schema_fingerprint returns the canonical SHA-256 fingerprint of b's Schema.
pub fn (b &Batch) schema_fingerprint() ![32]u8 {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	return b.sch.fingerprint()
}

// column returns a non-owning ColumnView[T] for the named column.
pub fn (b &Batch) column[T](name string) !ColumnView[T] {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	idx := b.column_index(name) or {
		return errors.new_literal(err_not_found, .not_found, 'column not found')
	}
	return b.column_at[T](idx)
}

// column_at returns a non-owning ColumnView[T] for column col_idx.
pub fn (b &Batch) column_at[T](col_idx int) !ColumnView[T] {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	if col_idx < 0 || col_idx >= b.cols.len {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'column index out of bounds')
	}
	expected := field_kind_for[T]()!
	blk := b.cols[col_idx]
	if blk.kind != expected {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'column type mismatch')
	}
	total_off := blk.base_bit_offset + b.row_offset
	nulls := if b.row_offset == 0 && b.rows == blk.total_rows && blk.base_bit_offset == 0 {
		blk.nulls_total
	} else {
		count_nulls_in_range(blk.valid_ptr, total_off, b.rows)
	}
	byte_off := u64(total_off) * u64(sizeof(T))
	shifted_align := shifted_alignment_for(blk.align_val, byte_off, memory.align_of[T]())
	ptr := if b.rows > 0 {
		unsafe { &T(voidptr(u64(blk.data_ptr) + byte_off)) }
	} else {
		unsafe { &T(nil) }
	}
	return ColumnView[T]{
		data_ptr:   ptr
		valid_ptr:  blk.valid_ptr
		row_offset: total_off
		row_count:  b.rows
		nulls:      nulls
		align_val:  shifted_align
		valid:      true
	}
}

// bool_column returns a non-owning BoolColumnView for the named column.
pub fn (b &Batch) bool_column(name string) !BoolColumnView {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	idx := b.column_index(name) or {
		return errors.new_literal(err_not_found, .not_found, 'column not found')
	}
	return b.bool_column_at(idx)
}

// bool_column_at returns a non-owning BoolColumnView for column col_idx.
pub fn (b &Batch) bool_column_at(col_idx int) !BoolColumnView {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	if col_idx < 0 || col_idx >= b.cols.len {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'column index out of bounds')
	}
	blk := b.cols[col_idx]
	if blk.kind != .bool_t {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'column type mismatch')
	}
	total_off := blk.base_bit_offset + b.row_offset
	nulls := if b.row_offset == 0 && b.rows == blk.total_rows && blk.base_bit_offset == 0 {
		blk.nulls_total
	} else {
		count_nulls_in_range(blk.valid_ptr, total_off, b.rows)
	}
	return BoolColumnView{
		bits_ptr:   unsafe { &u8(blk.data_ptr) }
		valid_ptr:  blk.valid_ptr
		row_offset: total_off
		row_count:  b.rows
		nulls:      nulls
		valid:      true
	}
}

// string_column returns a non-owning StringColumnView for the named column.
pub fn (b &Batch) string_column(name string) !StringColumnView {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	idx := b.column_index(name) or {
		return errors.new_literal(err_not_found, .not_found, 'column not found')
	}
	return b.string_column_at(idx)
}

// string_column_at returns a non-owning StringColumnView for column col_idx.
pub fn (b &Batch) string_column_at(col_idx int) !StringColumnView {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	if col_idx < 0 || col_idx >= b.cols.len {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'column index out of bounds')
	}
	blk := b.cols[col_idx]
	if blk.kind != .string_t {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'column type mismatch')
	}
	total_off := blk.base_bit_offset + b.row_offset
	nulls := if b.row_offset == 0 && b.rows == blk.total_rows && blk.base_bit_offset == 0 {
		blk.nulls_total
	} else {
		count_nulls_in_range(blk.valid_ptr, total_off, b.rows)
	}
	return StringColumnView{
		offsets_ptr: if b.rows > 0 && blk.offsets_ptr != unsafe { nil } {
			unsafe { blk.offsets_ptr + total_off }
		} else {
			unsafe { &i32(nil) }
		}
		data_ptr:    unsafe { &u8(blk.data_ptr) }
		valid_ptr:   blk.valid_ptr
		row_offset:  total_off
		row_count:   b.rows
		nulls:       nulls
		valid:       true
	}
}

// bytes_column returns a non-owning BytesColumnView for the named column.
pub fn (b &Batch) bytes_column(name string) !BytesColumnView {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	idx := b.column_index(name) or {
		return errors.new_literal(err_not_found, .not_found, 'column not found')
	}
	return b.bytes_column_at(idx)
}

// bytes_column_at returns a non-owning BytesColumnView for column col_idx.
pub fn (b &Batch) bytes_column_at(col_idx int) !BytesColumnView {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	if col_idx < 0 || col_idx >= b.cols.len {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'column index out of bounds')
	}
	blk := b.cols[col_idx]
	if blk.kind != .bytes_t {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'column type mismatch')
	}
	total_off := blk.base_bit_offset + b.row_offset
	nulls := if b.row_offset == 0 && b.rows == blk.total_rows && blk.base_bit_offset == 0 {
		blk.nulls_total
	} else {
		count_nulls_in_range(blk.valid_ptr, total_off, b.rows)
	}
	return BytesColumnView{
		offsets_ptr: if b.rows > 0 && blk.offsets_ptr != unsafe { nil } {
			unsafe { blk.offsets_ptr + total_off }
		} else {
			unsafe { &i32(nil) }
		}
		data_ptr:    unsafe { &u8(blk.data_ptr) }
		valid_ptr:   blk.valid_ptr
		row_offset:  total_off
		row_count:   b.rows
		nulls:       nulls
		valid:       true
	}
}

// slice returns a zero-copy ref-counted sub-batch over [offset, offset + length).
pub fn (b &Batch) slice(offset int, length int) !Batch {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	if offset < 0 || length < 0 || offset > b.rows || length > b.rows - offset {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'batch slice range out of bounds')
	}
	mut sch_copy := clone_schema_internal(&b.sch)!
	mut ok := false
	defer {
		if !ok {
			sch_copy.destroy()
		}
	}
	n := b.cols.len
	mut new_cols := []&ColBlock{len: n, cap: n, init: unsafe { nil }}
	for i := 0; i < n; i++ {
		retain_col_block(b.cols[i])
		new_cols[i] = b.cols[i]
	}
	ok = true
	return Batch{
		sch:         sch_copy
		cols:        new_cols
		row_offset:  b.row_offset + offset
		rows:        length
		bytes_total: b.bytes_total
		initialized: true
	}
}

// project returns a zero-copy ref-counted Batch with columns in exact col_names order
// and derived sequential 1-based field IDs (1..col_names.len).
pub fn (b &Batch) project(col_names []string) !Batch {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	if col_names.len == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'project requires at least one column')
	}
	mut src_indices := []int{len: col_names.len, cap: col_names.len}
	defer {
		unsafe { src_indices.free() }
	}
	mut max_name_len := b.sch.name().len
	if max_name_len < 1 {
		max_name_len = 1
	}
	mut specs := []schema.FieldSpec{cap: col_names.len}
	defer {
		unsafe { specs.free() }
	}
	for i := 0; i < col_names.len; i++ {
		name := col_names[i]
		idx := b.column_index(name) or {
			return errors.new_literal(err_not_found, .not_found, 'projected column not found')
		}
		for j := 0; j < i; j++ {
			if src_indices[j] == idx {
				return errors.new_literal(err_invalid_config, .invalid_input, 'duplicate column in project')
			}
		}
		src_indices[i] = idx
		fv := b.sch.field_at(idx)!
		if fv.name.len > max_name_len {
			max_name_len = fv.name.len
		}
		specs << schema.FieldSpec{
			id:          u32(i + 1)
			name:        fv.name
			kind:        fv.kind
			requirement: fv.requirement
			default_val: fv.default_val
			max_bytes:   fv.max_bytes
		}
	}
	mut new_sch := schema.new_schema(b.sch.name(), b.sch.version(), specs, schema.SchemaLimits{
		max_fields:     col_names.len
		max_name_bytes: max_name_len
	}) or {
		errors.destroy_error(err)
		return errors.new_literal(err_schema_invalid, .invalid_input, 'projected schema construction failed')
	}
	mut ok := false
	defer {
		if !ok {
			new_sch.destroy()
		}
	}
	mut new_cols := []&ColBlock{len: col_names.len, cap: col_names.len, init: unsafe { nil }}
	mut total_bytes := u64(0)
	for i := 0; i < col_names.len; i++ {
		blk := b.cols[src_indices[i]]
		retain_col_block(blk)
		new_cols[i] = blk
		total_bytes += blk.logical_bytes
	}
	ok = true
	return Batch{
		sch:         new_sch
		cols:        new_cols
		row_offset:  b.row_offset
		rows:        b.rows
		bytes_total: total_bytes
		initialized: true
	}
}

// clone returns a ref-counted independent handle to b's immutable column blocks.
pub fn (b &Batch) clone() !Batch {
	return b.slice(0, b.rows)
}

// destroy releases b's schema and decrements atomic refcounts on all column blocks idempotently.
pub fn (mut b Batch) destroy() {
	if !b.initialized && b.cols.cap == 0 && !b.sch.is_valid() {
		return
	}
	for i := 0; i < b.cols.len; i++ {
		release_col_block(b.cols[i])
	}
	if b.cols.cap > 0 {
		unsafe { b.cols.free() }
	}
	b.sch.destroy()
	b.row_offset = 0
	b.rows = 0
	b.bytes_total = 0
	b.initialized = false
}
