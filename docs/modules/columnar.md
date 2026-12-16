# Module Specification — `query.columnar`

- **Import:** `import query.columnar`
- **V6 Surface:** `columnar` (Phase 03 Core / Infra, Layer 0 of `radoxv/query`)
- **Runtime Dependencies:** `base.errors`, `base.resources`, `memory`,
  `collections.bitset`, `collections.hash`, `codec.schema`, `kernels.bytes`,
  `math`, `sync.stdatomic`
- **Error Code Range:** `72100..72199`

## 1. Error Codes

Every error is constructed with `base.errors.new_literal(code, category, msg)`:

```v
pub const err_invalid_config     = 72101 // .invalid_input
pub const err_uninitialized      = 72102 // .invalid_input
pub const err_out_of_bounds      = 72103 // .invalid_input
pub const err_type_mismatch      = 72104 // .invalid_input
pub const err_length_mismatch    = 72105 // .invalid_input
pub const err_non_finite         = 72106 // .invalid_input
pub const err_invalid_utf8       = 72107 // .invalid_input
pub const err_not_found          = 72108 // .not_found
pub const err_limit_exceeded     = 72109 // .limit_exceeded
pub const err_overflow           = 72110 // .invalid_input
pub const err_invalid_dictionary = 72111 // .invalid_input
pub const err_arrow_abi          = 72112 // .corrupt
pub const err_arrow_unsupported  = 72113 // .unsupported
pub const err_arrow_released     = 72114 // .closed
pub const err_invalid_selection  = 72115 // .invalid_input
pub const err_schema_invalid     = 72116 // .invalid_input
pub const err_null_disallowed    = 72117 // .invalid_input
```

## 2. Explicit Policies, Views & Configuration

Zero values (`.unset`) and invalid bounds fail closed with `err_invalid_config`:

```v
pub const arrow_alignment = u64(64)
pub const max_columns = 4096
pub const arrow_field_id_metadata_key = 'radoxv.field_id.v1'
pub const default_max_metadata_pairs = 64
pub const default_max_metadata_bytes = 4096

pub enum NaNPolicy {
	unset
	allow_nan
	reject_nan
}

pub enum OrderPolicy {
	unset
	preserve_order
	allow_reorder
}

pub enum ArrowImportPolicy {
	unset
	zero_copy_adopt
	copy
}

pub enum ArrowFieldIdPolicy {
	unset
	positional
	preserve_if_present
	preserve_required
}

pub enum DictCmpOp {
	unset
	eq
	ne
	lt
	le
	gt
	ge
}

pub struct ColumnConfig {
pub:
	max_rows       int
	max_data_bytes u64 // required in 1..max_i32 for StringColumn / BytesColumn
	nan_policy     NaNPolicy
	nullable       bool
}

pub struct BatchConfig {
pub:
	max_rows         int
	max_string_bytes u64 // required in 1..max_i32 when schema has string_t or bytes_t
	nan_policy       NaNPolicy
}

pub struct DictConfig {
pub:
	max_entries    int
	max_rows       int
	max_dict_bytes u64 // required in 1..max_i32 for StringDictionary
	seed           hash.HashSeed
}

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
```

### `TextSlice` (Non-Owning Read-Only UTF-8 View)

`TextSlice` is a length-bounded, read-only, non-NUL-terminated view into
finalized UTF-8 column memory (0 heap allocations, no `destroy()`, must never
be passed as a C-string `&char` or freed):
- `is_valid() bool`, `len() int`, `is_empty() bool`, `byte_at(index int) !u8`
- `equals_str(s string) bool`, `equals(other TextSlice) bool`, `compare_lex(other TextSlice) int`
- `copy_into(mut dst []u8) !int`, `clone_string() !string` (allocates owned NUL-terminated V string)

## 3. Typed Columns & Non-Owning Views

All native column allocations use 64-byte-aligned `memory.AlignedBuffer`
storage with Arrow-compatible LSB-first validity bitmaps (`1 = valid`,
`0 = null`, trailing bits masked to `0`). `Column[T]`, `BoolColumn`,
`StringColumn`, and `BytesColumn` are standalone single-owner containers;
record batches are constructed via `BatchBuilder`.

### Numeric `Column[T]` & `ColumnView[T]`

Supported `T`: `i8`, `i16`, `i32`, `i64`, `u8`, `u16`, `u32`, `u64`, `f32`, `f64`.

- `new_column[T](cfg ColumnConfig) !Column[T]`
- `new_column_with_budget[T](cfg ColumnConfig, mut budget resources.Budget) !Column[T]`
- `column_from_slice[T](values []T, nan_policy NaNPolicy) !Column[T]`
- `(mut c Column[T]) append(val T) !`, `append_null() !`
- `(c &Column[T]) len() int`, `cap() int`, `null_count() int`, `is_valid() bool`, `field_kind() schema.FieldKind`
- `(c &Column[T]) is_null(index int) !bool`, `at(index int) !(T, bool)`, `value(index int) ?T`
- `(c &Column[T]) as_view() !ColumnView[T]`, `validity_bitset() !bitset.BitSet`, `clone() !Column[T]`, `destroy()`

`ColumnView[T]` (non-owning, 0 allocs; `is_valid()` reports construction validity, not live owner tracking):
- `len() int`, `null_count() int`, `is_valid() bool`, `alignment() u64` (actual verified alignment: 64 for native un-sliced, shifted for slices, verified natural alignment for adopted Arrow)
- `is_null(index int) !bool`, `at(index int) !(T, bool)`, `value(index int) ?T`
- `values_view() !memory.View[T]`, `validity_bitset() !bitset.BitSet`

### Bit-Packed `BoolColumn` & `BoolColumnView` (Arrow `"b"`)

- `new_bool_column(cfg ColumnConfig) !BoolColumn`
- `append(val bool) !`, `append_null() !`, `len() int`, `cap() int`, `null_count() int`, `is_valid() bool`
- `is_null(index int) !bool`, `at(index int) !(bool, bool)`, `value(index int) ?bool`
- `as_view() !BoolColumnView`, `validity_bitset() !bitset.BitSet`, `clone() !BoolColumn`, `destroy()`

### Variable-Width `StringColumn` (Arrow `"u"`) & `BytesColumn` (Arrow `"z"`)

Backed by 64-byte-aligned `i32` offsets (`len + 1`), `u8` payload bytes, and
LSB validity bitmap. `StringColumn` enforces UTF-8 via `kernels.bytes.validate_utf8`
and strictly distinguishes `NULL` from `""`.

- `new_string_column(cfg ColumnConfig) !StringColumn` / `new_bytes_column(cfg ColumnConfig) !BytesColumn` (require `cfg.validate_varwidth()`)
- `append(val string) !` / `append(val []u8) !`, `append_null() !`
- `StringColumn` / `StringColumnView`: `at(index int) !(TextSlice, bool)`, `value(index int) ?TextSlice`, `equals_at(index int, target string) !bool`, `clone_at(index int) !(string, bool)`, `copy_at_into(index int, mut dst []u8) !(int, bool)`
- `BytesColumn` / `BytesColumnView`: `at(index int) !(memory.View[u8], bool)`, `value(index int) ?memory.View[u8]`, `clone_at(index int) !([]u8, bool)`, `copy_at_into(index int, mut dst []u8) !(int, bool)`
- `len() int`, `null_count() int`, `data_bytes() int`, `is_valid() bool`, `is_null(index int) !bool`, `as_view()`, `validity_bitset()`, `clone()`, `destroy()`

## 4. `Batch`, `BatchBuilder` & Derived-Schema ID Rule

- **User-constructed `Batch`:** preserves the caller's `codec.schema.Schema`
  field IDs in canonical ascending-id order (`col_idx == i` maps to
  `schema.field_at(i)`). Nullability follows `codec.schema.FieldRequirement`
  (`.required` rejects `append_null()` with `err_null_disallowed`).
- **Derived schemas (`Batch.project`, Arrow import, and `query` projections/joins/aggregates):**
  assign sequential 1-based field IDs `1..n` in **exact output column order**,
  so `schema.field_at(i)` always corresponds to output column index `i` and
  `schema_fingerprint()` deterministically reflects the derived output schema.
- **Ref-counted backing blocks:** `Batch` backing blocks live on the C heap
  (`C.calloc`) with atomic refcounts (`sync.stdatomic`) and a single
  `base.resources.Lease` per physical block. `slice()` and `project()` are O(columns)
  zero-copy and safely outlive `Batch.destroy()` on the parent handle.

- `new_batch_builder(s &schema.Schema, cfg BatchConfig) !BatchBuilder`
- `new_batch_builder_with_budget(s &schema.Schema, cfg BatchConfig, mut budget resources.Budget) !BatchBuilder`
- Typed appends: `append_bool`, `append_i8`, `append_i16`, `append_i32`, `append_i64`, `append_u8`, `append_u16`, `append_u32`, `append_u64`, `append_f32`, `append_f64`, `append_string`, `append_bytes`, `append_null`.
- `(mut bb BatchBuilder) finish() !Batch`, `destroy()`
- `(b &Batch) is_valid() bool`, `row_count() int`, `column_count() int`, `size_bytes() u64`, `column_index(name string) ?int`, `field_at(col_idx int) !schema.FieldView`, `clone_schema() !schema.Schema`, `schema_fingerprint() ![32]u8`
- `(b &Batch) column[T](name string) !ColumnView[T]`, `column_at[T](col_idx int) !ColumnView[T]`, `bool_column`, `bool_column_at`, `string_column`, `string_column_at`, `bytes_column`, `bytes_column_at`
- `(b &Batch) slice(offset int, length int) !Batch`, `project(col_names []string) !Batch`, `clone() !Batch`, `destroy()`

## 5. `Selection` & Compaction

- `new_selection(indices []int, source_rows int, policy OrderPolicy) !Selection`
- `selection_from_bitset(bs &bitset.BitSet) !Selection`
- `(s &Selection) len() int`, `source_row_count() int`, `is_ordered() bool`, `is_valid() bool`, `at(pos int) !int`, `to_bitset() !bitset.BitSet`, `intersect(other &Selection) !Selection`, `compact(batch &Batch, policy OrderPolicy) !Batch`, `destroy()`
- `(b &Batch) compact_mask(mask []u64) !Batch` — compacts directly from an LSB-first `[]u64` selection bitmask (ignoring trailing bits `>= row_count()`; O(columns) zero-copy when all rows are selected).
- `ColumnView[T].validity_word(word_idx int) u64`, `BoolColumnView.validity_word(word_idx int) u64`, `BoolColumnView.bits_word(word_idx int) u64`, `StringColumnView.validity_word(word_idx int) u64` — 0-alloc 64-bit bitmap word access supporting sliced non-byte-aligned offsets.

## 6. Dictionary Encoding, Predicates & Remap (`StringDictionary`, `IntDictionary`, `DictRemap`)

- `encode_string_column(col StringColumnView, cfg DictConfig) !StringDictionary`
- `string_dict_from_parts(dict_values []string, codes []i32, valid_mask &bitset.BitSet, cfg DictConfig) !StringDictionary`
- `(d &StringDictionary) decode() !StringColumn`, `len() int`, `dict_len() int`, `null_count() int`, `is_valid() bool`, `code_at(row int) !(i32, bool)`, `dict_value(code i32) !TextSlice`, `value_at(row int) !(TextSlice, bool)`, `destroy()`
- Dictionary-coded predicates & compaction on `StringDictionary` (evaluate once over `dict_len()` unique entries, scan codes without decoding rows; NULL rows never match, including `.ne`; fail closed on `.unset` `DictCmpOp` or invalid UTF-8):
  - `(d &StringDictionary) filter_cmp(op DictCmpOp, target string) !Selection`
  - `(d &StringDictionary) filter_range(lo string, hi string, lo_inclusive bool, hi_inclusive bool) !Selection`
  - `(d &StringDictionary) filter_in(targets []string) !Selection`
  - `(d &StringDictionary) compact_codes(sel &Selection) !StringDictionary`
- Cross-batch remap & unification for `StringDictionary`:
  - `build_string_dict_remap(src &StringDictionary, dst &StringDictionary, seed hash.HashSeed) !DictRemap`
  - `(d &StringDictionary) apply_remap(target_dict &StringDictionary, remap &DictRemap) !StringDictionary` (fails closed with `err_invalid_dictionary` if any live row maps to an absent code)
  - `merge_string_dictionaries(a &StringDictionary, b &StringDictionary, cfg DictConfig) !StringDictionary`
- `encode_i64_column(col ColumnView[i64], cfg DictConfig) !IntDictionary`
- `i64_dict_from_parts(dict_values []i64, codes []i32, valid_mask &bitset.BitSet, cfg DictConfig) !IntDictionary`
- `(d &IntDictionary) decode() !Column[i64]`, `len() int`, `dict_len() int`, `null_count() int`, `is_valid() bool`, `code_at(row int) !(i32, bool)`, `dict_value(code i32) !i64`, `value_at(row int) !(i64, bool)`, `destroy()`
- Symmetric zero-decode predicates, compaction, remap & unification on `IntDictionary`:
  - `(d &IntDictionary) filter_cmp(op DictCmpOp, target i64) !Selection`, `filter_range(lo i64, hi i64, lo_inclusive bool, hi_inclusive bool) !Selection`, `filter_in(targets []i64) !Selection`, `compact_codes(sel &Selection) !IntDictionary`
  - `build_i64_dict_remap(src &IntDictionary, dst &IntDictionary, seed hash.HashSeed) !DictRemap`, `(d &IntDictionary) apply_remap(target_dict &IntDictionary, remap &DictRemap) !IntDictionary`, `merge_i64_dictionaries(a &IntDictionary, b &IntDictionary, cfg DictConfig) !IntDictionary`
- `DictRemap` (single-owner, idempotent `destroy()` under `-gc none`): `len() int`, `is_valid() bool`, `map_code(old_code i32) !(i32, bool)`, `destroy()`.

## 7. Arrow C Data Interface & `field_id` Metadata (`columnar/arrow_abi.h`, `columnar/arrow.v`, `columnar/metadata.v`)

Implements Apache Arrow C Data Interface (`struct ArrowSchema`,
`struct ArrowArray`) for struct batches (`"+s"`) with child formats `"b"`,
`"c"`, `"s"`, `"i"`, `"l"`, `"C"`, `"S"`, `"I"`, `"L"`, `"f"`, `"g"`, `"u"`, `"z"`.
Precondition: foreign Arrow arrays and `ArrowSchema.metadata` buffers are trusted,
live, sufficiently sized in-process allocations. Export emits binary
`ArrowSchema.metadata` pair `radoxv.field_id.v1=<FieldSpec.id>` on every child
schema (freed on release). On import, `field_id_policy: .positional` (default)
assigns sequential `1..n` IDs; `.preserve_if_present` and `.preserve_required`
decode `radoxv.field_id.v1` (enforcing `max_metadata_pairs`/`max_metadata_bytes`,
rejecting negative/overflow lengths, duplicate keys, and missing metadata under
`.preserve_required`) and align swapped child columns to canonical ascending
`codec.schema` field order.

- `export_arrow_batch(b &Batch) !ArrowBatchExport`
- `export_arrow_schema_into(sch &schema.Schema, mut dst &C.ArrowSchema) !`, `export_arrow_array_into(b &Batch, mut dst &C.ArrowArray) !`, `release_arrow_schema(mut s &C.ArrowSchema)`, `release_arrow_array(mut a &C.ArrowArray)`
- `validate_arrow_schema(s &C.ArrowSchema, cfg ArrowImportConfig) !schema.Schema`, `import_arrow_array_with_schema(s &C.ArrowSchema, mut a &C.ArrowArray, cfg ArrowImportConfig) !Batch`
- `encode_arrow_field_id_metadata(field_id u32) ![]u8`, `decode_arrow_field_id_metadata(buf []u8, max_pairs int, max_bytes int) !(u32, bool)`
- `adopt_raw_arrow_export(mut s &C.ArrowSchema, mut a &C.ArrowArray) !ArrowBatchExport` — moves caller-owned foreign Arrow structs into an `ArrowBatchExport` (clearing caller release pointers on success; fails closed without mutating on nil/released input).
- `(e &ArrowBatchExport) is_schema_released() bool`, `is_array_released() bool`, `is_valid() bool`, `is_released() bool`, `column_count() int`, `row_count() i64`, `exported_data_address(col_idx int) !u64`, `raw_schema() !&C.ArrowSchema`, `raw_array() !&C.ArrowArray`, `release()`, `destroy()`
- `import_arrow_batch(mut s &C.ArrowSchema, mut a &C.ArrowArray, cfg ArrowImportConfig) !Batch`
- `import_arrow_export(mut e ArrowBatchExport, cfg ArrowImportConfig) !Batch`
