# Changelog

All notable changes to `radoxv/query` are documented in this file.

## [Unreleased]

## 0.3.3

- Use flat hash buckets for joins and keyed aggregation, and a shared key arena for composite joins, preserving match and group order.
- Charge general-key join arenas against `memory_budget_bytes`; tight `.forbid_spill` budgets may need more headroom.
- Require 60% line coverage per production file on Linux and add typed filter, dictionary boundary, and checked arithmetic tests.

## 0.3.2

- Allow symlinked POSIX spill directories while continuing to reject final-component symlinks on spill file reads and writes.
- Update vlint, DRIFT, and shared workflows.


- **Tooling (`vlint.toml`):** enable `vlint 0.3.6` rules `mem-spawn-stack-addr-leak = "error"` (`vlang/v#35004`) and `mem-uninit-voidptr-hazard = "warn"` (76/76 rules).
- **CI (`v_deps`):** sync pinned dependency refs to v0.2.2 (storage).
- Bump `tools/drift/cli-version` to `0.16.2` and enable `vlint 0.3.5` (74 rules: `build-prod-lto-perf`, `mem-unsafe-mut-alias-hazard`).

## 0.3.1
### Fixed

- **Arrow C Data & Stream ABI defensive hardening (`columnar/arrow_abi.h`,
  `arrowstream/arrow_stream_abi.h`, `columnar/arrow.v`, `columnar/metadata.v`,
  `columnar/batch.v`, `columnar/column.v`):** enforce `release = NULL` after
  foreign release callbacks to prevent double-release when third-party callbacks
  omit clearing `release`, guard self-move (`dst == src`) and `SIZE_MAX`
  allocation arithmetic in C ABI helpers, make `bitmap_byte_len` overflow-free
  through `max_i32`, eliminate UBSan null-pointer offset arithmetic on empty
  sliced varwidth Arrow arrays and zero-length string views, reject non-zero
  offsets into `NULL` varwidth data buffers, validate parent
  `null_count`/`n_buffers`/`buffers`, exact child `n_buffers`/`n_children == 0`,
  checked `offset + length`, and enforce `max_bytes` (including present validity
  bitmaps) and metadata pair ceilings prior to scanning or pre-allocating.
- **Spill frame field-ID ordering (`spill.v`):** reject zero or non-ascending
  field IDs in `decode_batch_frame` fail-closed with `err_corrupt_spill` instead
  of silently reordering/swapping columns after `codec.schema.new_schema` sorts
  fields by ascending ID, and avoid `max_i32 + 64` overflow in `max_string_bytes`.
- **External k-way merge chunk-reload budget reservation (`sort.v`):** track
  `max_chunk_bytes` in `ExtSortMergeState` and reserve worst-case per-run reload
  headroom (`ext_sort_worst_active_mem`, updated only on chunk reload) when
  sizing output batches so runs transitioning from smaller initial chunks to
  larger subsequent chunks (`<= max_chunk_bytes`) remain within
  `memory_budget_bytes`.
- **Dictionary `-gc none` error cleanup (`columnar/dictionary.v`):** destroy
  caught `IError` values on vocabulary-fingerprint fallback paths.

## 0.3.0

### Added

- **External run-generation and multi-pass k-way merge sort (`sort.v`, `exec.v`, `pull.v`):**
  when `ExecConfig.spill_policy` permits spilling (`.spill_memory_codec` or
  `.spill_to_dir`) and sort working memory exceeds `memory_budget_bytes`, `Sort`
  streams input batches from non-blocking, limit-free child subplans (falling
  back to materialized input when a child is blocking or contains `LIMIT` to
  preserve eager error semantics), generates byte-bounded stably sorted
  CRC32C-framed runs into `SpillStore`, executes multi-pass power-of-2
  tournament-tree k-way merges within `memory_budget_bytes` and
  `max_spill_bytes` (note: multi-pass merges keep old and new pass stores
  concurrently live for the duration of a pass, requiring ~2x input frame size
  in `max_spill_bytes`), and streams final sorted output batches lazily through
  `BatchCursor.next()` when `Sort` is the plan root (nested `Sort` materializes
  to its parent operator), with immediate temp-file cleanup and sticky
  `err_closed` on EOS, early `close()`, error, or mid-stream cancellation.
  Preserves `.forbid_spill` (`72014`), `max_spill_bytes` (`72007`), full
  `.reject_nan` non-key float validation (`72010`), and global sort stability.
- **Direct-addressed integer aggregation (`aggregate.v`):** automatically selects
  a direct-indexed `[]i32` slot table with flat `[]AggState` storage and a
  dedicated `NULL` group slot for single bounded integer group keys (`i32`,
  `i64`, `u64`), computing unsigned order-preserving spans without signed
  `i64` overflow (`min_i64..max_i64`), accounting table and state memory in
  `base.resources.Budget`, preserving parity with existing `AggState`
  (`128-bit` `i64`/`u64` `SUM`/`AVG`, Welford `i32`/`f32`/`f64`, `VARIANCE_*`,
  `overflow_policy`, `nan_policy`, and first-encounter group order), and
  automatically falling back to SipHash `HashMap` on sparse spans or tight
  budgets so direct addressing never fails a query that `HashMap` can execute.
- **Probe-side Bloom filter pushdown (`join.v`):** builds a compact 64-bit
  register-blocked Bloom filter (`k = 3` bits per word, capped at `2^19` words,
  indexed from mixed upper hash bits) over build-side SipHash-2-4 hashes with
  runtime selectivity sampling (auto-bypassing above 45% pass rate), automatic
  no-Bloom retry on borderline budgets, and a zero-allocation single-integer-key
  fast path, preserving identical row multisets across all 6 `JoinKind`s and
  both `NullMatchPolicy` modes.
- **Adaptive multi-pass radix spill partitioning (`join.v`):** replaces fixed
  4-partition Grace hash join with 2-pass histogram-counting adaptive radix
  partitioning (`4..64` partitions per pass with depth-salted SipHash seeds),
  direct budget-bounded unmatched/empty-partition emission without wasted spill
  I/O, zero-copy probe chunking across all 6 `JoinKind`s when build sides fit in
  budget, incidental collision retry across depth salts vs immediate detection
  of true identical heavy-hitter keys, and bounded-depth (`max_depth = 6`)
  fail-closed termination (`72014`). Note: concatenated join inputs remain
  resident during initial partitioning.
- **Dictionary-coded predicate, compaction, and remap execution (`columnar/columnar.v`, `columnar/dictionary.v`):**
  adds `DictCmpOp` (fail-closed `.unset`), vocabulary-bound `DictRemap` (`len`,
  `is_valid`, `map_code() !(i32, bool)`, idempotent `destroy`, rejecting
  mismatched source/target vocabularies or cross-type remaps with `72111`),
  zero-decode `filter_cmp`, `filter_range`, `filter_in`, `compact_codes`,
  `apply_remap`, `build_string_dict_remap`, `merge_string_dictionaries`,
  `build_i64_dict_remap`, and `merge_i64_dictionaries` with exact parity
  against `decode()`, UTF-8 validation, and SQL/Kleene `NULL` semantics.
- **Contracts & verification:** expands DRIFT contracts to 4 contracts / 43
  cases (`query-exec` +4 cases, `query-columnar` +1 case; pending owner
  re-approval on the 2 amended contracts) and adds differential oracle suites
  passing GC, `-gc none` ASan/LSan/UBSan, TSan, `vlint` (72 rules), and
  `ext-probe`.

### Changed

- **Per-batch column view caching (`aggregate.v`, `join.v`, `sort.v`):** resolves
  typed column views once per batch across `concat_batches_with_schema`,
  aggregation, join key encoding/output materialization, and sort run
  generation, eliminating quadratic validity-bitmap rescans on sliced chunks.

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
