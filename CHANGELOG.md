# Changelog

All notable changes to `radoxv/query` are documented in this file.

## [Unreleased]

- Initial `0.1.0` release preparation for `radoxv/query` (`query` and `query.columnar`).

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
