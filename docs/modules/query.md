# Module Specification — `query`

- **Import:** `import query`
- **V6 Surface:** `query` (Phase 03 Core / Infra, Layer 1 of `radoxv/query`)
- **Runtime Dependencies:** `query.columnar`, `base.errors`, `base.context`,
  `base.resources`, `memory`, `collections.bitset`, `collections.hash`,
  `kernels`, `kernels.stats`, `codec`, `codec.schema`, `flow`, `math`, `os`,
  `sync.stdatomic`
- **Error Code Range:** `72000..72099`

## 1. Error Codes & Constants

```v
pub const version = '0.3.1'
pub type RecordBatch = columnar.Batch

pub const err_invalid_config         = 72001 // .invalid_input
pub const err_uninitialized          = 72002 // .invalid_input
pub const err_invalid_expr           = 72003 // .invalid_input
pub const err_type_mismatch          = 72004 // .invalid_input
pub const err_column_not_found       = 72005 // .not_found
pub const err_duplicate_column       = 72006 // .conflict
pub const err_limit_exceeded         = 72007 // .limit_exceeded
pub const err_overflow               = 72008 // .invalid_input
pub const err_division_by_zero       = 72009 // .invalid_input
pub const err_non_finite             = 72010 // .invalid_input
pub const err_canceled               = 72011 // .canceled
pub const err_deadline_exceeded      = 72012 // .timeout
pub const err_invalid_context        = 72013 // .invalid_input
pub const err_memory_budget_exceeded = 72014 // .limit_exceeded
pub const err_corrupt_spill          = 72015 // .corrupt
pub const err_io_failed              = 72016 // .unavailable
pub const err_closed                 = 72017 // .closed
pub const err_unsupported            = 72018 // .unsupported
pub const err_engine_failed          = 72019 // .internal
pub const err_schema_mismatch        = 72020 // .conflict
pub const err_blocking_plan          = 72021 // .unsupported
```

## 2. Explicit Policies & Unified `PlanSemantics`

Every policy enum has `.unset` as its zero value and fails closed with
`err_invalid_config`:
- `NaNComparePolicy`: `.unset`, `.ieee_754`, `.total_order_nan_greatest`, `.reject_nan`
- `OverflowPolicy`: `.unset`, `.checked_error`
- `NullOrder`: `.unset`, `.nulls_first`, `.nulls_last`
- `SortDirection`: `.unset`, `.asc`, `.desc`
- `JoinKind`: `.unset`, `.inner`, `.left_outer`, `.right_outer`, `.full_outer`, `.left_semi`, `.left_anti`
- `NullMatchPolicy`: `.unset`, `.sql_null_ne_null`, `.null_equals_null`
- `SpillPolicy`: `.unset`, `.forbid_spill`, `.spill_memory_codec`, `.spill_to_dir`
- `OptimizerMode`: `.unset`, `.disabled`, `.enabled`
- `AggKind`: `.unset`, `.count_all`, `.count`, `.sum`, `.min`, `.max`, `.avg`, `.variance_pop`, `.variance_sample`
- `EngineTrustPolicy`: `.unset`, `.explicit_external_engine`
- `ChannelClosePolicy`: `.unset`, `.close_on_finish`, `.leave_open`

`PlanSemantics{ nan_policy, overflow_policy }` is bound **once** at `Plan`
construction (`PlanConfig`) and inherited identically by both `optimize()` and
`execute()`, preventing optimizer/executor policy divergence.

### Float Key, Comparison & Sort Rules

| Context | `.ieee_754` | `.total_order_nan_greatest` | `.reject_nan` |
|---|---|---|---|
| `Filter` / `eval_expr` | `NaN == NaN` is `false`, `NaN != NaN` is `true`, `<,<=,>,>=` are `false`; `-0.0 == +0.0` is `true` | `NaN == NaN` is `true`, `NaN > +Inf`; `-0.0 == +0.0` is `true` | Any `NaN`/`Inf` fails closed with `err_non_finite` |
| `Sort` | Deterministic total order: `-0.0 == +0.0`, canonical `NaN > +Inf`, NULL placement per `NullOrder` | Deterministic total order: `-0.0 == +0.0`, canonical `NaN > +Inf`, NULL placement per `NullOrder` | Fails closed with `err_non_finite` |
| `GroupBy` hash key | `-0.0` normalizes to `+0.0`; all `NaN`s canonicalize to one NaN group (equivalence relation); NULLs form one NULL group | Same canonical `-0.0 -> +0.0` and single NaN group | Fails closed with `err_non_finite` |
| `HashJoin` key | `-0.0` matches `+0.0`; `NaN` NEVER matches `NaN`; NULL matching per `NullMatchPolicy` | `-0.0` matches `+0.0`; any `NaN` matches any `NaN`; NULL matching per `NullMatchPolicy` | Fails closed with `err_non_finite` |

## 3. Scalars & Expressions (`expr.v`)

### `Scalar`

Zero value `Scalar{}` has `ScalarKind.unset` and fails closed (`err_invalid_expr`).
- Constructors (0 heap allocs): `scalar_null()`, `scalar_bool(bool)`,
  `scalar_i32(i32)`, `scalar_i64(i64)`, `scalar_u64(u64)`, `scalar_f32(f32)`,
  `scalar_f64(f64)`, `scalar_string(string)` (borrowed; `ExprBuilder.lit` copies
  retained string bytes into the builder's own pool).
- Accessors: `kind() ScalarKind`, `is_null() bool`, `is_owned() bool`,
  `as_bool() !bool`, `as_i32() !i32`, `as_i64() !i64`, `as_u64() !u64`,
  `as_f32() !f32`, `as_f64() !f64`, `as_string() !string` (borrowed view),
  `(mut s Scalar) destroy()`.

### `ExprBuilder`, `Expr` & `eval_expr`

- `ExprBuilderConfig{ max_nodes, max_depth }` (both `> 0`)
- `ExprId` carries `arena_id u64`; passing an `ExprId` from another builder
  fails closed with `err_invalid_expr`.
- Builder methods returning `!ExprId`: `col`, `lit`, `lit_null`, `lit_bool`,
  `lit_i32`, `lit_i64`, `lit_u64`, `lit_f32`, `lit_f64`, `lit_str`, `eq`, `ne`,
  `lt`, `le`, `gt`, `ge`, `and`, `or_expr`, `not`, `is_null`, `is_not_null`,
  `add`, `sub`, `mul`, `div`, `coalesce`, `cast(id, target)`.
- One-line constructors: `eq`, `ne`, `lt`, `le`, `gt`, `ge`, `is_null`,
  `is_not_null`, `col_eq`, `and_exprs`, `or_exprs`, `not_expr`.
- `eval_expr(expr &Expr, batch &columnar.Batch, semantics PlanSemantics) !columnar.Batch`
  evaluates `expr` row-by-row returning a 1-column batch (`"_expr"`).
- **Expression typing & coercion matrix:**
  - Binary comparisons (`eq..ge`), arithmetic (`add..div`), and `coalesce` require
    identical `FieldKind` on both operands (no silent implicit coercions; use
    explicit `cast`). A `null_val` literal adopts its counterpart's `FieldKind`
    (comparing two `null_val`s yields `bool_t` NULL).
  - Integer `div` truncates toward zero, rejecting `/ 0` (`err_division_by_zero`)
    and `min_i64 / -1` or `min_i32 / -1` (`err_overflow`). Float `div` by `0.0`
    rejects with `err_division_by_zero` under `.reject_nan` or follows IEEE 754
    under `.ieee_754`/`.total_order_nan_greatest`.
  - Explicit `cast` supports lossless widening (`i32 -> i64`, `i32 -> f64`,
    `i64 -> f64`, `f32 -> f64`), checked narrowing (`i64 -> i32`, `f64 -> i64`
    rejecting NaN/Inf/out-of-range with `err_non_finite`/`err_overflow`), and
    rejects unsupported conversions with `err_type_mismatch`.

## 4. Logical `Plan` & Separated `Optimizer` (`plan.v`, `optimizer.v`)

- `PlanConfig{ max_nodes, max_expr_nodes, semantics }`
- `scan_batch(&batch, cfg) !Plan` / `scan_batches(batches, cfg) !Plan` — retain
  O(columns) atomic refcount holds on immutable input batches (safe even if
  caller destroys input batches immediately).
- `scan_source(&schema, source, cfg) !Plan` — single-execution pull scan
  (`Plan.clone()` returns `err_unsupported`; second `execute()` or `execute_pull()` returns `err_closed`).
- `scan_schema(&schema, cfg) !Plan` — source-neutral logical Plan for lazy streaming
  via `Plan.open_pull(mut ctx, src, cfg)` (cloneable and optimizable; `execute()` / `execute_pull()` fail closed with `err_invalid_config`).
- Error-atomic transformations: `filter(&pred)`, `project(cols)`,
  `project_exprs(names, exprs)`, `group_by(keys, aggs)`, `join(&right, cfg)`
  (rejects mismatched `PlanSemantics` with `err_invalid_config` and duplicate
  output column names without prefixes with `err_duplicate_column`),
  `sort(keys)`, `limit(offset, count)`.
- All derived schemas (`project`, `project_exprs`, `group_by`, `join`) assign
  sequential 1-based field IDs `1..n` in exact output column order.
- Introspection: `is_valid()`, `is_optimized()`, `is_streaming()`, `semantics()`, `node_count()`,
  `output_schema()`, `explain()`, `descriptor() !PlanDescriptor`, `clone()`, `destroy()`.

### Separated `Optimizer`

- `OptimizerConfig{ mode, predicate_pushdown, projection_pushdown, filter_fusion, constant_folding, topn_pushdown }`
- `optimize(&plan, cfg) !Plan`, `optimize_with_report(&plan, cfg) !(Plan, OptimizerReport)`
- `OptimizerReport` counts: `predicates_pushed` (single-operator pushdown hops),
  `projections_pruned` (scan columns eliminated), `filters_fused` (adjacent
  filters merged), `constants_folded` (pure non-throwing constant subtrees folded),
  `topn_fused` (`Limit`-over-`Sort` pairs enabled for bounded stable Top-N heap execution without altering `PlanOpKind` or `explain()`).
- **Soundness barriers:**
  - Never pushes predicates below `Limit` or `FullOuter` join; never pushes
    right-side predicates below `LeftOuter`/`LeftSemi`/`LeftAnti` or left-side
    predicates below `RightOuter`; never pushes aggregate-output (`HAVING`)
    predicates below `Aggregate`.
  - Never pushes fallible predicates (`div`, checked arithmetic, `cast`, or
    `.reject_nan` float ops) below ANY row-reducing operator; never pushes any
    filter below `project_exprs` with fallible expressions or `Sort` under
    `.reject_nan`.
  - Fused filters evaluate left-to-right on surviving `true` rows only (skipping
    both `false` AND `NULL` rows).
  - Constant folding never folds expressions that raise runtime errors (`1 / 0`).
  - Projection pushdown preserves row cardinality for `COUNT(*)` even when 0
    input columns are referenced.

## 5. Vectorized Execution, `AggState`, Join, Spill, `flow` & External Adapter

- `ExecConfig{ batch_size, memory_budget_bytes, spill_policy, spill_dir, max_spill_bytes, hash_seed }`
- `(p &Plan) execute(mut ctx, cfg) !BatchCursor` / `(p &Plan) collect(mut ctx, cfg) !columnar.Batch`
- `(mut c BatchCursor) next(mut ctx) !(columnar.Batch, bool)` — returns
  `(Batch{}, false)` on clean EOS, `err_closed` (`72017`) after `close()`,
  `err_uninitialized` (`72002`) on zero-value cursor.
- **Lazy `PullCursor` & `SourceRef` (`pull.v`):**
  - `PullBatch{ batch columnar.Batch; has_batch bool }`, `PullFn = fn (mut bctx.Context, voidptr) !PullBatch`, `SourceCloseFn = fn (voidptr)`
  - `new_source_ref(pull_fn, close_fn, user_data) !SourceRef`, `(p &Plan) open_pull(mut ctx, src, cfg) !PullCursor`, `(p &Plan) execute_pull(mut ctx, cfg) !PullCursor`
  - `(mut c PullCursor) next(mut ctx) !PullBatch`, `output_schema() !schema.Schema`, `stats() ExecStats`, `is_closed() bool`, `close()`, `destroy()`
  - Rejects blocking plans (`Sort`/`Join`/`Aggregate`) with `err_blocking_plan` (`72021`) before pulling; invokes `close_fn` exactly once across EOF, `LIMIT 0`, cancellation, deadline, runtime error, `close()`, and `destroy()`.
- **Word-granular filter bitmasks & Top-N (`filter_vec.v`, `exec.v`):**
  - `Filter` evaluates predicates over `[]u64` masks (`kernels.bits` + CTZ) with strict Kleene 3-valued `NULL` logic, short-circuiting, and exact first-error precedence; `Filter -> Project` materializes only projected columns and surviving rows.
  - `Sort -> Limit` with `OptimizerConfig.topn_pushdown: true` executes an `O(N log K)` / `O(K)` stable max-heap preserving global multi-batch tie-break order and full `.reject_nan` validation across key and non-key float columns.
- **External k-way merge sort (`sort.v`, `exec.v`):**
  - When input fits within `memory_budget_bytes`, `Sort` runs zero-spill in-memory stable merge sort.
  - When `memory_budget_bytes` is exceeded and `spill_policy` permits spilling (`.spill_memory_codec` or `.spill_to_dir`), `Sort` streams non-blocking, limit-free child subplans (materializing blocking/limit children to preserve eager error semantics) into byte-bounded stably sorted CRC32C-framed runs, executes multi-pass tournament-tree k-way merges within `memory_budget_bytes` and `max_spill_bytes` (multi-pass merges keep old and new pass stores live concurrently, needing ~2x input frame headroom), and streams final sorted chunks lazily via `BatchCursor.next()` when `Sort` is the plan root (nested `Sort` materializes to its parent), with immediate temp-file cleanup and sticky `err_closed` on error/cancel. `.forbid_spill` fails closed with `err_memory_budget_exceeded` (`72014`).
- **Aggregation (`aggregate.v`):**
  - Global empty aggregation (0 keys, 0 rows) emits 1 row (`COUNT(*)=0`,
    `COUNT=0`, `SUM/MIN/MAX/AVG/VARIANCE=NULL`). Keyed `group_by` on 0 rows
    emits 0 rows.
  - Single bounded integer keys (`i32`, `i64`, `u64`) with unsigned span `<= 65536`
    (computed overflow-safely across `min_i64..max_i64`) automatically use
    direct-addressed `[]i32` indexing + flat `[]AggState` storage + dedicated
    `NULL` slot accounted in `base.resources.Budget`, falling back seamlessly
    to flat SipHash-2-4 buckets on sparse domains or tight budgets. Bucket growth reuses stored hashes and preserves first-seen group order.
  - `AggState`: `new_agg_state`, `update_i64`, `update_u64`, `update_f64`,
    `update_bool`, `update_string`, `update_null`, `merge(&other)`, `finalize()`,
    `count()`, `is_valid()`, `destroy()`.
  - `SUM(i64)` / `SUM(u64)` use widened exact 128-bit intermediate accumulators
    checked at `finalize()`, making `merge` exact and associative even around
    `max_i64`. `AVG` and `VARIANCE_*` delegate to `kernels.stats.Moments`
    (singleton `variance_sample == NULL`, `variance_pop == 0.0`).
- **Hash join (`join.v`):** `hash_join_batches(mut ctx, &left, &right, cfg, semantics, exec_cfg) !columnar.Batch` supports all 6 `JoinKind`s and both `NullMatchPolicy` modes with flat SipHash-2-4 buckets and a budgeted encoded-key arena for general keys. It uses an L2-compact register-blocked probe-side Bloom filter with adaptive selectivity auto-disable (`> 45%` pass rate) and adaptive multi-pass radix spill partitioning (`4..64` partitions/pass, 2-pass histogram scatter, direct unmatched/empty handling, zero-copy probe chunking across all 6 `JoinKind`s, and bounded depth `<= 6` heavy-hitter termination failing closed with `err_memory_budget_exceeded`).
- **Spill (`spill.v`):** `new_spill_store(policy, dir, max_bytes) !SpillStore`, `SpillStore.close() !` (retains failed paths for retry and returns `err_io_failed` on unlink failure), `SpillStore.destroy()` (idempotent leak-free final teardown), `encode_batch_frame`, `decode_batch_frame` (verifies CRC32C, exact full-frame consumption, and inner bounds before allocating).
- **`flow` bridge (`flow_bridge.v`):**
  - `new_channel_batch_source(ch &flow.Channel[columnar.Batch]) !ChannelBatchSource` (clones handle into address-stable heap state; `as_source_ref() !flow.SourceRef[columnar.Batch]`, `destroy()`).
  - `execute_to_channel(mut ctx, &plan, cfg, mut ch, close_policy) !ExecStats` (handles `.accepted`, `.drop_oldest` eviction, `.drop_newest` drop, and `.fail_fast`/cancel errors with 0 leaks).
  - `drain_and_destroy_channel(mut ch flow.Channel[columnar.Batch]) int`.
- **External Arrow engine adapter (`adapter.v`):**
  - `ExternalArrowExecFn = fn (mut bctx.Context, &PlanDescriptor, []&columnar.ArrowBatchExport, voidptr) !columnar.ArrowBatchExport`
  - `new_external_engine_ref(name, caps, trust, exec_fn, user_data) !ExternalEngineRef`
  - `execute_with_engine(mut ctx, &plan, eng, import_cfg) !columnar.Batch` (checks operator capabilities, passes versioned `PlanDescriptor` + borrowed Arrow inputs, adopts foreign result via `import_cfg`, validates output schema against `plan.output_schema()`, and releases all Arrow resources on both success and error).
