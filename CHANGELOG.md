# Changelog

All notable changes to `radoxv/query` are documented in this file.

## [Unreleased]

## 0.2.0

### Added

- **Lazy `PullCursor` & `SourceRef` (`pull.v`):** zero-boxing single-reader
  streaming pull execution via `scan_schema`, `new_source_ref`, `Plan.open_pull`,
  `Plan.execute_pull`, `Plan.is_streaming`, and `PullCursor` (`next`, `output_schema`,
  `stats`, `close`, `destroy`). Uses single-struct `PullBatch` return for `PullFn`
  (preventing V 0.5.3 `multi_return_*` C codegen issues on external consumers),
  disambiguates source-neutral `open_pull` vs bound `scan_batch`/`scan_source`
  plans, shares single-use enforcement with `Plan.execute`, rejects blocking
  operators (`Sort`, `Join`, `Aggregate`) with `err_blocking_plan` (`72021`)
  before pulling, and guarantees `close_fn` is invoked exactly once on EOF,
  `LIMIT 0`, cancellation, deadline expiration, runtime error, `close()`, or `destroy()`.
- **Arrow `field_id` metadata (`columnar/metadata.v`, `columnar/arrow.v`):**
  exports `radoxv.field_id.v1` in binary `ArrowSchema.metadata` (freed on release),
  adds `ArrowFieldIdPolicy` (`.positional` default, `.preserve_if_present`,
  `.preserve_required`) and bounded `max_metadata_pairs`/`max_metadata_bytes` on
  `ArrowImportConfig`, remaps swapped Arrow child field IDs to canonical ascending
  `codec.schema` slots on both `.zero_copy_adopt` and `.copy`, and exposes
  `encode_arrow_field_id_metadata`, `decode_arrow_field_id_metadata`,
  `export_arrow_schema_into`, `export_arrow_array_into`, `validate_arrow_schema`,
  and `import_arrow_array_with_schema`.
- **New submodule `query.arrowstream` (`arrowstream/`):** Apache Arrow C Stream
  Interface (`ArrowArrayStream`) producer (`export_pull_cursor`, `export_source`,
  `export_batches`, `adopt_raw_arrow_stream`) and consumer (`import_arrow_stream`,
  `import_arrow_stream_export`, `ArrowStreamReader.next`, `into_source_ref`) with
  independent ref-counted array lifetimes, NUL-terminated `get_last_error`,
  `release == NULL` EOF signaling, and idempotent `-gc none` teardown.
- **Word-granular `[]u64` filter bitmasks & late materialization (`filter_vec.v`, `columnar/selection.v`):**
  replaces per-row `active []bool` in `exec_filter_batch` with `[]u64` selection
  masks powered by `kernels.bits` and CTZ, vectorized 64-row primitive comparison
  kernels with exact Kleene 3-valued SQL `NULL` semantics, short-circuit error
  suppression, exact first-error precedence across rows, `Batch.compact_mask`,
  `ColumnView.validity_word`, and late materialization of `Filter -> Project`
  (materializing only projected columns and surviving rows).
- **Opt-in stable Top-N heap (`optimizer.v`, `exec.v`):** adds `topn_pushdown`
  to `OptimizerConfig` and `topn_fused` to `OptimizerReport` (preserving
  `PlanOpKind` and `explain()` unchanged), executing `Sort -> Limit` via an
  `O(N log K)` / `O(K)` stable max-heap with global multi-batch tie-break ordinal,
  overflow-safe `offset + limit`, `LIMIT 0`, and full `.reject_nan` parity across
  both key and non-key float columns.
- **Tooling & CI:** adds `arrowstream` to `Makefile`, `tools/check_imports.py`,
  `vlint.toml`, `TSAN_TESTS`, and `ext-probe` (testing external `PullFn` and
  `flow.SourceRef` callbacks); enables `run_windows_gcc: 'true'` in CI and
  `attach_drift_evidence: true` in release workflow; updates DRIFT contracts to
  4 contracts / 38 cases.

### Changed

- **Unified `Sort` `.reject_nan` error code:** both full `Sort` and Top-N now
  consistently report `query.err_non_finite` (`72010`) when non-finite `f32`/`f64`
  values appear in any scanned column (key or non-key) under `NaNComparePolicy.reject_nan`,
  matching `docs/modules/query.md`.
- **Arrow non-nullable child enforcement:** `import_arrow_batch` / `import_arrow_array_with_schema`
  now fail closed with `columnar.err_arrow_abi` (`72112`) if an Arrow child
  without `ARROW_FLAG_NULLABLE` contains actual NULLs, keeping stream batch
  schemas strictly consistent with `ArrowStreamReader.schema()`.
- **Projected schema version preservation:** `Plan.project` preserves the input
  schema's `SchemaVersion` to match `Batch.project()` fingerprints identically.

## 0.1.0

### Added

- **`query.columnar`:** 64-byte-aligned `Column[T]` (`i8..u64`, `f32`, `f64`),
  bit-packed `BoolColumn`, Arrow-layout `StringColumn`/`BytesColumn` with strict
  UTF-8 validation and `NULL != "" != 0 != NaN` semantics, equal-length
  ref-counted `Batch` backed by `codec.schema.Schema`, `Selection` compaction
  with explicit `OrderPolicy` and `collections.bitset.BitSet` interop,
  `StringDictionary`/`IntDictionary` encoding with strict code-bounds checks,
  and zero-copy Arrow C Data Interface (`ArrowSchema`/`ArrowArray`) export and
  validated `.zero_copy_adopt`/`.copy` import.
- **`query`:** zero-boxing `Scalar`, arena-backed `ExprBuilder`/`Expr` with
  Kleene 3-valued null logic and explicit `NaNComparePolicy`/`OverflowPolicy`,
  error-atomic logical `Plan` with canonical `explain()`, separated `Optimizer`
  (predicate pushdown, projection pushdown, short-circuit filter fusion,
  constant folding, and outer-join/limit/aggregate safety barriers), vectorized
  bounded-batch `BatchCursor` with `base.context.Context` cancellation,
  SipHash-2-4 hash aggregation with exposed associative `AggState.merge`
  (`kernels.stats.Moments`), 6-kind hash join with explicit `NullMatchPolicy`,
  controlled CRC32C-framed spill (`codec.encode_frame_into` / `decode_frame`)
  under `base.resources.Budget`, `flow.Channel` streaming bridges, and
  zero-boxing `ExternalEngineRef` Arrow execution boundary.
- **Verification & Governance:** 3 DRIFT 0.3 contracts (30 cases) under
  `query-api@1`, native unit/negative/boundary/corruption/law suites, ASan/LSan/UBSan
  `-gc none` verification, `vlint` schema v2 enforcement, `ext-probe`, and
  reproducible source packaging (`make package`).
