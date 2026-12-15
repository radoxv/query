# Module Specification — `query.arrowstream`

- **Import:** `import query.arrowstream`
- **Surface:** `arrowstream` (Phase 03 Core / Infra, Layer 2 of `radoxv/query`)
- **Runtime Dependencies:** `query`, `query.columnar`, `base.context`,
  `base.errors`, `codec.schema`
- **Error Code Range:** `72200..72299`

## 1. Error Codes

Every error is constructed with `base.errors.new_literal(code, category, msg)`:

```v
pub const err_invalid_config  = 72201 // .invalid_input
pub const err_uninitialized   = 72202 // .invalid_input
pub const err_stream_abi      = 72203 // .corrupt
pub const err_stream_released = 72204 // .closed
pub const err_stream_failed   = 72205 // .internal
pub const err_limit_exceeded  = 72206 // .unavailable (allocation failure)
pub const err_closed          = 72207 // .closed
```

## 2. Apache Arrow C Stream Interface (`arrow_stream_abi.h`)

`query.arrowstream` implements the standard Apache Arrow C Stream Interface
(`struct ArrowArrayStream` with `get_schema`, `get_next`, `get_last_error`,
`release`, and `private_data`) using explicit C99 integer widths (`int32_t` /
`i32` for C `int` return codes and `int64_t` / `i64` for Arrow counts):

- **EOF signaling:** `get_next` returns `0` with `out->release == NULL` on clean EOF.
- **Error propagation:** `get_next` / `get_schema` return a non-zero errno (`EIO`/`EINVAL`)
  with `out->release == NULL`, and `get_last_error` returns a NUL-terminated C string
  owned by the stream until the next call or `release(stream)`.
- **Independent array lifetimes:** each yielded `ArrowArray` holds its own atomic
  `ColBlock` refcounts (`sync.stdatomic`), so releasing or destroying an exported
  or imported `ArrowArrayStream` before reading and destroying already-yielded
  `columnar.Batch` handles is safe under both default GC and `-gc none` (0 leaks, 0 races).
- **Trusted in-process precondition:** as with Arrow C Data Interface import,
  foreign `ArrowArrayStream` structs and their emitted buffers must be trusted,
  live, sufficiently sized in-process allocations.

## 3. Producer API (`ArrowStreamExport`)

- `export_pull_cursor(mut cur query.PullCursor) !ArrowStreamExport` — moves
  ownership of `cur` into a C-heap `ArrowArrayStream` (zeroing `cur` on success;
  leaving `cur` untouched on error).
- `export_source(s &schema.Schema, src query.SourceRef) !ArrowStreamExport` —
  exports a streaming `SourceRef` over `s`, guaranteeing `src.close_fn` is
  invoked exactly once on EOF, error, or stream `release()`.
- `export_batches(s &schema.Schema, batches []&columnar.Batch) !ArrowStreamExport` —
  exports equal-schema immutable batches with O(columns) atomic refcount holds.
- `adopt_raw_arrow_stream(mut s &C.ArrowArrayStream) !ArrowStreamExport` — moves
  a caller-owned foreign `ArrowArrayStream` (clearing `s.release` on success).
- `(e &ArrowStreamExport) is_valid() bool`, `is_released() bool`
- `(mut e ArrowStreamExport) raw_stream() !&C.ArrowArrayStream`
- `(mut e ArrowStreamExport) release()`, `destroy()` (strictly idempotent)

## 4. Consumer API (`ArrowStreamReader`)

- `import_arrow_stream(mut s &C.ArrowArrayStream, cfg columnar.ArrowImportConfig) !ArrowStreamReader` —
  validates `s` and `cfg`, invokes `get_schema` once, validates child formats
  and `radoxv.field_id.v1` metadata per `cfg.field_id_policy`, and moves `s` on
  success (leaving `s` untouched and unreleased on any open error).
- `import_arrow_stream_export(mut exp ArrowStreamExport, cfg columnar.ArrowImportConfig) !ArrowStreamReader` —
  V-safe wrapper consuming `exp` on success and leaving `exp` live on error.
- `(r &ArrowStreamReader) is_valid() bool`, `is_closed() bool`, `schema() !schema.Schema`, `last_error() string`
- `(mut r ArrowStreamReader) next(mut ctx bctx.Context) !query.PullBatch` —
  pulls, validates, and imports each `ArrowArray` against the stream's borrowed
  `ArrowSchema` (reordering swapped `field_id` children to canonical ascending
  `codec.schema` order and rejecting NULLs in declared non-nullable fields).
  Releases the stream once on EOF or failure, capturing `get_last_error`.
- `(mut r ArrowStreamReader) into_source_ref() !query.SourceRef` — transfers
  ownership of `r` into a `query.SourceRef` for lazy `Plan.open_pull` execution
  (enabling early-stop `LIMIT` with exactly-once stream teardown).
- `(mut r ArrowStreamReader) close()`, `destroy()` (strictly idempotent; under
  `-gc none`, `destroy()` MUST be called to release the internal reader state slot)
