// Module query provides Kleene 3-valued expressions, error-atomic logical
// planning with canonical explain(), a separated logical optimizer,
// bounded-batch vectorized execution, associative SipHash-2-4 hash aggregation,
// 6-kind hash joins, controlled CRC32C spill, flow.Channel streaming bridges,
// and a zero-boxing external Arrow engine adapter boundary.
module query

import base.context as bctx
import base.errors
import codec.schema
import math
import query.columnar

// version is the current library release version matching v.mod.
pub const version = '0.3.1'

// RecordBatch is the canonical semantic alias for columnar.Batch.
pub type RecordBatch = columnar.Batch

// Local stable error codes for module query (72000..72099).
pub const err_invalid_config = 72001
pub const err_uninitialized = 72002
pub const err_invalid_expr = 72003
pub const err_type_mismatch = 72004
pub const err_column_not_found = 72005
pub const err_duplicate_column = 72006
pub const err_limit_exceeded = 72007
pub const err_overflow = 72008
pub const err_division_by_zero = 72009
pub const err_non_finite = 72010
pub const err_canceled = 72011
pub const err_deadline_exceeded = 72012
pub const err_invalid_context = 72013
pub const err_memory_budget_exceeded = 72014
pub const err_corrupt_spill = 72015
pub const err_io_failed = 72016
pub const err_closed = 72017
pub const err_unsupported = 72018
pub const err_engine_failed = 72019
pub const err_schema_mismatch = 72020
pub const err_blocking_plan = 72021

// NaNComparePolicy selects float comparison and sort NaN semantics. Zero value .unset fails closed.
pub enum NaNComparePolicy {
	unset
	ieee_754
	total_order_nan_greatest
	reject_nan
}

// OverflowPolicy selects integer arithmetic overflow handling. Zero value .unset fails closed.
pub enum OverflowPolicy {
	unset
	checked_error
}

// NullOrder selects NULL placement in Sort. Zero value .unset fails closed.
pub enum NullOrder {
	unset
	nulls_first
	nulls_last
}

// SortDirection selects ascending or descending order in Sort. Zero value .unset fails closed.
pub enum SortDirection {
	unset
	asc
	desc
}

// JoinKind selects relational hash join semantics. Zero value .unset fails closed.
pub enum JoinKind {
	unset
	inner
	left_outer
	right_outer
	full_outer
	left_semi
	left_anti
}

// NullMatchPolicy controls whether NULL join keys match each other. Zero value .unset fails closed.
pub enum NullMatchPolicy {
	unset
	sql_null_ne_null
	null_equals_null
}

// SpillPolicy controls operator behavior when memory_budget_bytes is reached. Zero value .unset fails closed.
pub enum SpillPolicy {
	unset
	forbid_spill
	spill_memory_codec
	spill_to_dir
}

// OptimizerMode controls separated logical optimization. Zero value .unset fails closed.
pub enum OptimizerMode {
	unset
	disabled
	enabled
}

// AggKind selects an aggregation function. Zero value .unset fails closed.
pub enum AggKind {
	unset
	count_all
	count
	sum
	min
	max
	avg
	variance_pop
	variance_sample
}

// EngineTrustPolicy requires explicit acknowledgement before invoking an external engine adapter.
pub enum EngineTrustPolicy {
	unset
	explicit_external_engine
}

// ChannelClosePolicy controls whether execute_to_channel closes ch on normal completion.
// Zero value .unset fails closed.
pub enum ChannelClosePolicy {
	unset
	close_on_finish
	leave_open
}

// PlanSemantics binds numeric evaluation policies once onto a Plan so optimizer
// and executor always share identical NaN and overflow semantics.
pub struct PlanSemantics {
pub:
	nan_policy      NaNComparePolicy
	overflow_policy OverflowPolicy
}

// validate rejects .unset policies inside PlanSemantics.
pub fn (s PlanSemantics) validate() ! {
	if s.nan_policy == .unset || s.overflow_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'plan semantics policies must not be unset')
	}
}

// equals reports whether s and other have identical NaN and overflow policies.
pub fn (s PlanSemantics) equals(other PlanSemantics) bool {
	return s.nan_policy == other.nan_policy && s.overflow_policy == other.overflow_policy
}

// ScalarKind identifies the active value tag inside Scalar. Zero value .unset fails closed.
pub enum ScalarKind {
	unset
	null_val
	bool_val
	i32_val
	i64_val
	u64_val
	f32_val
	f64_val
	string_val
}

// Scalar is a zero-boxing tagged scalar value.
// Literals created with scalar_* allocate 0 heap bytes; owned strings returned
// from AggState.finalize() have owned_str == true and are freed idempotently by destroy().
pub struct Scalar {
	k         ScalarKind
	bool_v    bool
	i32_v     i32
	i64_v     i64
	u64_v     u64
	f32_v     f32
	f64_v     f64
	str_v     string
	owned_str bool
}

// scalar_null creates a NULL Scalar with 0 heap allocations.
pub fn scalar_null() Scalar {
	return Scalar{
		k: .null_val
	}
}

// scalar_bool creates a bool Scalar with 0 heap allocations.
pub fn scalar_bool(v bool) Scalar {
	return Scalar{
		k:      .bool_val
		bool_v: v
	}
}

// scalar_i32 creates an i32 Scalar with 0 heap allocations.
pub fn scalar_i32(v i32) Scalar {
	return Scalar{
		k:     .i32_val
		i32_v: v
	}
}

// scalar_i64 creates an i64 Scalar with 0 heap allocations.
pub fn scalar_i64(v i64) Scalar {
	return Scalar{
		k:     .i64_val
		i64_v: v
	}
}

// scalar_u64 creates a u64 Scalar with 0 heap allocations.
pub fn scalar_u64(v u64) Scalar {
	return Scalar{
		k:     .u64_val
		u64_v: v
	}
}

// scalar_f32 creates an f32 Scalar with 0 heap allocations.
pub fn scalar_f32(v f32) Scalar {
	return Scalar{
		k:     .f32_val
		f32_v: v
	}
}

// scalar_f64 creates an f64 Scalar with 0 heap allocations.
pub fn scalar_f64(v f64) Scalar {
	return Scalar{
		k:     .f64_val
		f64_v: v
	}
}

// scalar_string creates a borrowed string Scalar with 0 heap allocations.
pub fn scalar_string(v string) Scalar {
	return Scalar{
		k:     .string_val
		str_v: v
	}
}

// kind returns the active ScalarKind tag.
pub fn (s Scalar) kind() ScalarKind {
	return s.k
}

// is_null reports whether s is scalar_null().
pub fn (s Scalar) is_null() bool {
	return s.k == .null_val
}

// is_owned reports whether s owns heap-allocated string storage.
pub fn (s Scalar) is_owned() bool {
	return s.owned_str
}

// as_bool extracts the bool payload or fails with err_type_mismatch.
pub fn (s Scalar) as_bool() !bool {
	if s.k != .bool_val {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'scalar is not bool')
	}
	return s.bool_v
}

// as_i32 extracts the i32 payload or fails with err_type_mismatch.
pub fn (s Scalar) as_i32() !i32 {
	if s.k != .i32_val {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'scalar is not i32')
	}
	return s.i32_v
}

// as_i64 extracts the i64 payload or fails with err_type_mismatch.
pub fn (s Scalar) as_i64() !i64 {
	if s.k != .i64_val {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'scalar is not i64')
	}
	return s.i64_v
}

// as_u64 extracts the u64 payload or fails with err_type_mismatch.
pub fn (s Scalar) as_u64() !u64 {
	if s.k != .u64_val {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'scalar is not u64')
	}
	return s.u64_v
}

// as_f32 extracts the f32 payload or fails with err_type_mismatch.
pub fn (s Scalar) as_f32() !f32 {
	if s.k != .f32_val {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'scalar is not f32')
	}
	return s.f32_v
}

// as_f64 extracts the f64 payload or fails with err_type_mismatch.
pub fn (s Scalar) as_f64() !f64 {
	if s.k != .f64_val {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'scalar is not f64')
	}
	return s.f64_v
}

// as_string returns a borrowed view of the string payload or fails with err_type_mismatch.
pub fn (s Scalar) as_string() !string {
	if s.k != .string_val {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'scalar is not string')
	}
	return s.str_v
}

// destroy releases any owned string storage idempotently.
pub fn (mut s Scalar) destroy() {
	if s.owned_str && s.str_v.len > 0 {
		unsafe { s.str_v.free() }
	}
	s = Scalar{}
}

// --- Module-internal float canonicalization, checked arithmetic, context, and schema helpers ---

fn is_nan_f64(v f64) bool {
	return math.is_nan(v)
}

fn is_finite_f64(v f64) bool {
	return math.is_finite(v)
}

fn is_nan_f32(v f32) bool {
	return math.is_nan(f64(v))
}

fn is_finite_f32(v f32) bool {
	return math.is_finite(f64(v))
}

// canon_f64_bits maps -0.0 to +0.0 (0) and any NaN to canonical quiet NaN 0x7ff8000000000000.
fn canon_f64_bits(v f64) u64 {
	if math.is_nan(v) {
		return u64(0x7ff8000000000000)
	}
	if v == 0.0 {
		return u64(0)
	}
	return math.f64_bits(v)
}

// compare_f64_total implements total order: -0.0 == +0.0, NaN == NaN, NaN > +Inf.
fn compare_f64_total(a f64, b f64) int {
	a_nan := math.is_nan(a)
	b_nan := math.is_nan(b)
	if a_nan && b_nan {
		return 0
	}
	if a_nan {
		return 1
	}
	if b_nan {
		return -1
	}
	if a == 0.0 && b == 0.0 {
		return 0
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

fn checked_add_i64(a i64, b i64) !i64 {
	if (b > 0 && a > max_i64 - b) || (b < 0 && a < min_i64 - b) {
		return errors.new_literal(err_overflow, .invalid_input, 'i64 add overflow')
	}
	return a + b
}

fn checked_sub_i64(a i64, b i64) !i64 {
	if (b < 0 && a > max_i64 + b) || (b > 0 && a < min_i64 + b) {
		return errors.new_literal(err_overflow, .invalid_input, 'i64 sub overflow')
	}
	return a - b
}

fn checked_mul_i64(a i64, b i64) !i64 {
	if a == 0 || b == 0 {
		return 0
	}
	if (a == -1 && b == min_i64) || (b == -1 && a == min_i64) {
		return errors.new_literal(err_overflow, .invalid_input, 'i64 mul overflow')
	}
	if a > 0 {
		if b > 0 {
			if a > max_i64 / b {
				return errors.new_literal(err_overflow, .invalid_input, 'i64 mul overflow')
			}
		} else {
			if b < min_i64 / a {
				return errors.new_literal(err_overflow, .invalid_input, 'i64 mul overflow')
			}
		}
	} else {
		if b > 0 {
			if a < min_i64 / b {
				return errors.new_literal(err_overflow, .invalid_input, 'i64 mul overflow')
			}
		} else {
			if b != -1 && a < max_i64 / b {
				return errors.new_literal(err_overflow, .invalid_input, 'i64 mul overflow')
			}
		}
	}
	return a * b
}

fn checked_div_i64(a i64, b i64) !i64 {
	if b == 0 {
		return errors.new_literal(err_division_by_zero, .invalid_input, 'division by zero')
	}
	if a == min_i64 && b == -1 {
		return errors.new_literal(err_overflow, .invalid_input, 'i64 div overflow')
	}
	return a / b
}

fn checked_add_i32(a i32, b i32) !i32 {
	r := i64(a) + i64(b)
	if r < i64(min_i32) || r > i64(max_i32) {
		return errors.new_literal(err_overflow, .invalid_input, 'i32 add overflow')
	}
	return i32(r)
}

fn checked_sub_i32(a i32, b i32) !i32 {
	r := i64(a) - i64(b)
	if r < i64(min_i32) || r > i64(max_i32) {
		return errors.new_literal(err_overflow, .invalid_input, 'i32 sub overflow')
	}
	return i32(r)
}

fn checked_mul_i32(a i32, b i32) !i32 {
	r := i64(a) * i64(b)
	if r < i64(min_i32) || r > i64(max_i32) {
		return errors.new_literal(err_overflow, .invalid_input, 'i32 mul overflow')
	}
	return i32(r)
}

fn checked_div_i32(a i32, b i32) !i32 {
	if b == 0 {
		return errors.new_literal(err_division_by_zero, .invalid_input, 'division by zero')
	}
	if a == min_i32 && b == -1 {
		return errors.new_literal(err_overflow, .invalid_input, 'i32 div overflow')
	}
	return a / b
}

fn checked_add_u64(a u64, b u64) !u64 {
	if a > max_u64 - b {
		return errors.new_literal(err_overflow, .invalid_input, 'u64 add overflow')
	}
	return a + b
}

fn checked_sub_u64(a u64, b u64) !u64 {
	if a < b {
		return errors.new_literal(err_overflow, .invalid_input, 'u64 sub overflow')
	}
	return a - b
}

fn checked_mul_u64(a u64, b u64) !u64 {
	if a != 0 && b > max_u64 / a {
		return errors.new_literal(err_overflow, .invalid_input, 'u64 mul overflow')
	}
	return a * b
}

fn checked_div_u64(a u64, b u64) !u64 {
	if b == 0 {
		return errors.new_literal(err_division_by_zero, .invalid_input, 'division by zero')
	}
	return a / b
}

fn check_ctx_ready(ctx &bctx.Context) ! {
	if ctx == unsafe { nil } || !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	ctx.check() or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		if code == bctx.err_canceled {
			return errors.new_literal(err_canceled, .canceled, 'context canceled')
		}
		if code == bctx.err_deadline_exceeded {
			return errors.new_literal(err_deadline_exceeded, .timeout, 'context deadline exceeded')
		}
		return errors.new_literal(err_invalid_context, .invalid_input, 'context check failed')
	}
}

fn field_kind_is_numeric(k schema.FieldKind) bool {
	return k in [.i32_t, .i64_t, .u64_t, .f32_t, .f64_t]
}

fn clone_schema_exact(s &schema.Schema) !schema.Schema {
	if s == unsafe { nil } || !s.is_valid() {
		return errors.new_literal(err_schema_mismatch, .invalid_input, 'invalid schema')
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
			return errors.new_literal(err_schema_mismatch, .invalid_input, 'schema field lookup failed')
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
		return errors.new_literal(err_schema_mismatch, .invalid_input, 'schema clone failed')
	}
}

fn derive_sequential_schema_ver(name string, ver schema.SchemaVersion, specs []schema.FieldSpec) !schema.Schema {
	n := specs.len
	mut max_name_len := name.len
	if max_name_len < 1 {
		max_name_len = 1
	}
	mut seq := []schema.FieldSpec{cap: n}
	defer {
		unsafe { seq.free() }
	}
	for i := 0; i < n; i++ {
		if specs[i].name.len > max_name_len {
			max_name_len = specs[i].name.len
		}
		seq << schema.FieldSpec{
			id:          u32(i + 1)
			name:        specs[i].name
			kind:        specs[i].kind
			requirement: specs[i].requirement
			default_val: specs[i].default_val
			max_bytes:   specs[i].max_bytes
		}
	}
	max_f := if n > 0 { n } else { 1 }
	schema_name := if name != '' { name } else { 'derived' }
	return schema.new_schema(schema_name, ver, seq, schema.SchemaLimits{
		max_fields:     max_f
		max_name_bytes: max_name_len
	}) or {
		errors.destroy_error(err)
		return errors.new_literal(err_schema_mismatch, .invalid_input, 'derived schema creation failed')
	}
}

fn derive_sequential_schema(name string, specs []schema.FieldSpec) !schema.Schema {
	return derive_sequential_schema_ver(name, schema.SchemaVersion{ major: 1 }, specs)
}

fn alloc_slot[T]() !&T {
	p := unsafe { &T(vcalloc(sizeof(T))) }
	if p == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'slot allocation failed')
	}
	return p
}

fn free_slot[T](p &T) {
	if p != unsafe { nil } {
		unsafe { free(voidptr(p)) }
	}
}

fn clone_owned_str(s string) string {
	return if s != '' { s.clone() } else { '' }
}

fn concat_prefixed(prefix string, name string) string {
	if prefix == '' {
		return clone_owned_str(name)
	}
	mut buf := alloc_slot[QueryStrBuf]() or {
		errors.destroy_error(err)
		return ''
	}
	unsafe {
		*buf = new_query_str_buf(prefix.len + name.len + 1)
	}
	buf.append_str(prefix)
	buf.append_str(name)
	res := buf.to_string_and_destroy()
	free_slot(buf)
	return res
}

struct QueryStrBuf {
mut:
	data &u8 = unsafe { nil }
	len  int
	cap  int
}

fn new_query_str_buf(initial_cap int) QueryStrBuf {
	c := if initial_cap > 0 { initial_cap } else { 64 }
	p := unsafe { vcalloc(c) }
	if p == unsafe { nil } {
		return QueryStrBuf{}
	}
	return QueryStrBuf{
		data: p
		len:  0
		cap:  c
	}
}

fn (mut b QueryStrBuf) ensure(extra int) bool {
	if extra <= 0 {
		return true
	}
	if b.data == unsafe { nil } {
		c := if extra > 64 { extra * 2 } else { 64 }
		p := unsafe { vcalloc(c) }
		if p == unsafe { nil } {
			return false
		}
		b.data = p
		b.cap = c
		b.len = 0
		return true
	}
	if b.len + extra <= b.cap {
		return true
	}
	mut new_cap := b.cap * 2
	if new_cap < b.len + extra {
		new_cap = b.len + extra + 64
	}
	np := unsafe { vcalloc(new_cap) }
	if np == unsafe { nil } {
		return false
	}
	if b.len > 0 {
		unsafe { vmemcpy(np, b.data, b.len) }
	}
	unsafe { free(b.data) }
	b.data = np
	b.cap = new_cap
	return true
}

fn (mut b QueryStrBuf) append_str(s string) {
	if s == '' {
		return
	}
	if !b.ensure(s.len) {
		return
	}
	unsafe { vmemcpy(b.data + b.len, s.str, s.len) }
	b.len += s.len
}

fn (mut b QueryStrBuf) append_u64(v u64) {
	if v == 0 {
		b.append_str('0')
		return
	}
	mut tmp := [32]u8{}
	mut pos := 32
	mut x := v
	for x > 0 {
		pos--
		tmp[pos] = u8(`0` + (x % 10))
		x /= 10
	}
	count := 32 - pos
	if !b.ensure(count) {
		return
	}
	unsafe { vmemcpy(b.data + b.len, &tmp[pos], count) }
	b.len += count
}

fn (mut b QueryStrBuf) append_i64(v i64) {
	if v < 0 {
		b.append_str('-')
		if v == min_i64 {
			b.append_str('9223372036854775808')
			return
		}
		b.append_u64(u64(-v))
		return
	}
	b.append_u64(u64(v))
}

fn (mut b QueryStrBuf) append_f64(v f64) {
	s := '${v}'
	b.append_str(s)
	if s != '' {
		unsafe { s.free() }
	}
}

fn (mut b QueryStrBuf) destroy() {
	if b.data != unsafe { nil } {
		unsafe { free(b.data) }
	}
	b.data = unsafe { nil }
	b.len = 0
	b.cap = 0
}

fn (mut b QueryStrBuf) to_string_and_destroy() string {
	n := b.len
	if b.data == unsafe { nil } || n == 0 {
		b.destroy()
		return ''
	}
	out := unsafe { vcalloc(n + 1) }
	if out == unsafe { nil } {
		b.destroy()
		return ''
	}
	unsafe {
		vmemcpy(out, b.data, n)
		b.destroy()
		return tos(out, n)
	}
}
