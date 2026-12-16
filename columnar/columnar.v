// Module columnar provides 64-byte-aligned typed columns, Arrow-compatible LSB
// validity bitmaps, equal-length ref-counted record batches over
// codec.schema.Schema, selection vectors with order-preserving compaction,
// SipHash-2-4 dictionary encoding, and Apache Arrow C Data Interface interop.
module columnar

import base.errors
import codec.schema
import collections.hash

// arrow_alignment is the 64-byte SIMD and Arrow buffer alignment guarantee for native allocations.
pub const arrow_alignment = u64(64)

// max_columns bounds the number of columns in a single Batch.
pub const max_columns = 4096

// arrow_field_id_metadata_key is the ArrowSchema.metadata key carrying codec.schema FieldSpec.id.
pub const arrow_field_id_metadata_key = 'radoxv.field_id.v1'

// default_max_metadata_pairs bounds parsed ArrowSchema.metadata key-value pairs by default.
pub const default_max_metadata_pairs = 64

// default_max_metadata_bytes bounds total parsed ArrowSchema.metadata bytes by default.
pub const default_max_metadata_bytes = 4096

// Local stable error codes for module query.columnar (72100..72199).
pub const err_invalid_config = 72101
pub const err_uninitialized = 72102
pub const err_out_of_bounds = 72103
pub const err_type_mismatch = 72104
pub const err_length_mismatch = 72105
pub const err_non_finite = 72106
pub const err_invalid_utf8 = 72107
pub const err_not_found = 72108
pub const err_limit_exceeded = 72109
pub const err_overflow = 72110
pub const err_invalid_dictionary = 72111
pub const err_arrow_abi = 72112
pub const err_arrow_unsupported = 72113
pub const err_arrow_released = 72114
pub const err_invalid_selection = 72115
pub const err_schema_invalid = 72116
pub const err_null_disallowed = 72117

// NaNPolicy controls float ingestion for f32 and f64 columns. Zero value .unset fails closed.
pub enum NaNPolicy {
	unset
	allow_nan
	reject_nan
}

// OrderPolicy controls ordering validation and preservation in Selection and compaction.
// Zero value .unset fails closed.
pub enum OrderPolicy {
	unset
	preserve_order
	allow_reorder
}

// ArrowImportPolicy selects ownership handling during Arrow C Data Interface import.
// Zero value .unset fails closed.
pub enum ArrowImportPolicy {
	unset
	zero_copy_adopt
	copy
}

// ArrowFieldIdPolicy controls how ArrowSchema.metadata radoxv.field_id.v1 is handled on import.
// Zero value .unset fails closed.
pub enum ArrowFieldIdPolicy {
	unset
	positional
	preserve_if_present
	preserve_required
}

// DictCmpOp selects comparison predicate semantics for dictionary-coded execution.
// Zero value .unset fails closed.
pub enum DictCmpOp {
	unset
	eq
	ne
	lt
	le
	gt
	ge
}

// TextSlice is a read-only, non-owning, length-bounded UTF-8 slice view into a finalized
// StringColumn or Batch. It is NOT NUL-terminated and must never be passed as a C-string
// or freed; copy_into() / clone_string() create independent NUL-terminated copies.
pub struct TextSlice {
	ptr      &u8 = unsafe { nil }
	byte_len int
	valid    bool
}

// is_valid reports whether t was constructed from a live column slot.
pub fn (t TextSlice) is_valid() bool {
	return t.valid
}

// len returns the UTF-8 byte length of t (0 if empty or invalid).
pub fn (t TextSlice) len() int {
	return if t.valid { t.byte_len } else { 0 }
}

// is_empty reports whether t has zero bytes (or is invalid).
pub fn (t TextSlice) is_empty() bool {
	return !t.valid || t.byte_len == 0
}

// byte_at returns the byte at index, failing closed on out-of-bounds or invalid slice.
pub fn (t TextSlice) byte_at(index int) !u8 {
	if !t.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized text slice')
	}
	if index < 0 || index >= t.byte_len {
		return errors.new_literal(err_out_of_bounds, .invalid_input, 'text slice index out of bounds')
	}
	return unsafe { t.ptr[index] }
}

// equals_str compares t byte-for-byte against s with 0 heap allocations.
pub fn (t TextSlice) equals_str(s string) bool {
	if !t.valid || t.byte_len != s.len {
		return false
	}
	for i in 0 .. t.byte_len {
		if unsafe { t.ptr[i] } != s[i] {
			return false
		}
	}
	return true
}

// equals compares two TextSlice values byte-for-byte with 0 heap allocations.
pub fn (t TextSlice) equals(other TextSlice) bool {
	if !t.valid || !other.valid || t.byte_len != other.byte_len {
		return false
	}
	for i in 0 .. t.byte_len {
		if unsafe { t.ptr[i] != other.ptr[i] } {
			return false
		}
	}
	return true
}

// compare_lex performs byte-wise lexicographic comparison (<0, 0, >0) with 0 heap allocations.
pub fn (t TextSlice) compare_lex(other TextSlice) int {
	min_len := if t.byte_len < other.byte_len { t.byte_len } else { other.byte_len }
	for i in 0 .. min_len {
		a := unsafe { t.ptr[i] }
		b := unsafe { other.ptr[i] }
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
	}
	if t.byte_len < other.byte_len {
		return -1
	}
	if t.byte_len > other.byte_len {
		return 1
	}
	return 0
}

// copy_into copies t's UTF-8 bytes into caller-supplied dst without heap allocation.
pub fn (t TextSlice) copy_into(mut dst []u8) !int {
	if !t.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized text slice')
	}
	if dst.len < t.byte_len {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'destination buffer too small')
	}
	if t.byte_len > 0 {
		unsafe { vmemcpy(dst.data, t.ptr, t.byte_len) }
	}
	return t.byte_len
}

// clone_string allocates an independent NUL-terminated owned V string copy.
// Caller must free under -gc none when non-empty.
pub fn (t TextSlice) clone_string() !string {
	if !t.valid {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized text slice')
	}
	if t.byte_len == 0 {
		return ''
	}
	mut buf := unsafe { vcalloc(t.byte_len + 1) }
	if buf == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'string clone allocation failed')
	}
	unsafe {
		vmemcpy(buf, t.ptr, t.byte_len)
		return tos(buf, t.byte_len)
	}
}

// ColumnConfig configures standalone column construction.
// For StringColumn/BytesColumn, max_data_bytes must be positive.
pub struct ColumnConfig {
pub:
	max_rows       int
	max_data_bytes u64
	nan_policy     NaNPolicy
	nullable       bool
}

// validate verifies positive max_rows and an explicit NaNPolicy.
pub fn (c ColumnConfig) validate() ! {
	if c.max_rows <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'column max_rows must be positive')
	}
	if c.nan_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'column nan_policy must not be unset')
	}
}

// validate_varwidth verifies ColumnConfig for variable-width string/bytes columns.
pub fn (c ColumnConfig) validate_varwidth() ! {
	c.validate()!
	if c.max_data_bytes == 0 || c.max_data_bytes > u64(max_i32) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'variable-width column max_data_bytes must be in 1..max_i32')
	}
}

// BatchConfig configures BatchBuilder capacities and float policy.
// max_string_bytes must be positive when the schema contains string_t or bytes_t fields.
pub struct BatchConfig {
pub:
	max_rows         int
	max_string_bytes u64
	nan_policy       NaNPolicy
}

// validate verifies positive max_rows and an explicit NaNPolicy.
pub fn (c BatchConfig) validate() ! {
	if c.max_rows <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'batch max_rows must be positive')
	}
	if c.nan_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'batch nan_policy must not be unset')
	}
	if c.max_string_bytes > u64(max_i32) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'batch max_string_bytes exceeds max_i32')
	}
}

// DictConfig configures StringDictionary and IntDictionary bounds and hash seed.
pub struct DictConfig {
pub:
	max_entries    int
	max_rows       int
	max_dict_bytes u64
	seed           hash.HashSeed
}

// validate verifies positive dictionary bounds.
pub fn (c DictConfig) validate() ! {
	if c.max_entries <= 0 || c.max_rows <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'dictionary bounds must be positive')
	}
}

// validate_string_dict verifies DictConfig for StringDictionary including positive max_dict_bytes.
pub fn (c DictConfig) validate_string_dict() ! {
	c.validate()!
	if c.max_dict_bytes == 0 || c.max_dict_bytes > u64(max_i32) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'string dictionary max_dict_bytes must be in 1..max_i32')
	}
}

// ArrowImportConfig configures explicit row, byte, schema, ownership, metadata, and NaN limits
// for Arrow C Data Interface import. Precondition: foreign Arrow arrays and metadata buffers
// are trusted, live, sufficiently sized in-process allocations.
pub struct ArrowImportConfig {
pub:
	policy             ArrowImportPolicy
	nan_policy         NaNPolicy
	max_rows           int
	max_bytes          u64
	schema_limits      schema.SchemaLimits
	field_id_policy    ArrowFieldIdPolicy = .positional
	max_metadata_pairs int                = default_max_metadata_pairs
	max_metadata_bytes int                = default_max_metadata_bytes
}

// validate verifies all ArrowImportConfig policies and bounds are explicitly set.
pub fn (c ArrowImportConfig) validate() ! {
	if c.policy == .unset || c.nan_policy == .unset || c.field_id_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'arrow import policies must not be unset')
	}
	if c.max_rows <= 0 || c.max_bytes == 0 || c.max_bytes > u64(max_int) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'arrow import row/byte limits must be positive')
	}
	if c.max_metadata_pairs <= 0 || c.max_metadata_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'arrow import metadata limits must be positive')
	}
	c.schema_limits.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid schema limits')
	}
}
