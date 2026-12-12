# Behaviour Contracts and DRIFT Assurance — `radoxv/query`

DRIFT schema `0.3` is the sole authoritative source for approved behavioural
contracts (pins in `tools/drift/cli-version` and `tools/drift/revision`).
`README.md` and `docs/modules/*.md` explain the API; they never override
approved contracts. `.drift/config.toml` and all 3 contracts require explicit
owner approval (`drift approve`) before release; agents never self-approve.

## Contract Plan (3 Contracts / 30 Cases)

All 3 contracts (10 cases each) use the typed `query-api@1` profile
(`.drift/profiles/query-api@1.toml`), where:
- Every case pins explicit inputs and concrete observable outputs (DRIFT 0.3
  canonical TOML forbids inline `#` comments: `DR-E004`);
- `then.error_code` records the stable local decimal error code as text (`""`
  on success) and `then.category` records the canonical `base.errors.Code` name
  — never fragile diagnostic prose;
- `query-plan` tests exercise ONLY `query.v`, `expr.v`, `plan.v`, `optimizer.v`,
  and `query.columnar` (pure `eval_expr` + `Plan` + `Optimizer`), while
  `query-exec` tests exercise full end-to-end execution across `exec.v`,
  `aggregate.v`, `join.v`, `spill.v`, `flow_bridge.v`, and `adapter.v`.

| Contract file | Surface | Code binding | Cases |
|---|---|---|---:|
| `.drift/contracts/query-columnar.toml` | `query.columnar` | `columnar/*.v`, `columnar/*.h` | 10 |
| `.drift/contracts/query-plan.toml` | `query.plan` | `query.v`, `expr.v`, `plan.v`, `optimizer.v`, `query_plan_test.v`, `query_plan_laws_test.v` | 10 |
| `.drift/contracts/query-exec.toml` | `query.exec` | `exec.v`, `aggregate.v`, `join.v`, `spill.v`, `flow_bridge.v`, `adapter.v`, `query_exec_test.v`, `query_exec_laws_test.v` | 10 |

## Case Scenario & Slot Mapping Registry (30 Cases)

### `query-columnar` (10 cases)

- **`batch-equal-length-typed-and-slice-survival`:** build 2-column `(id:1 i64, temp:2 f32)` batch from `when.samples = [10, 20, 30]`; `slice(1, 2)` and `project(['temp', 'id'])` (verifying derived sequential field IDs `text_output = "temp:1,id:2"`), destroy original `Batch`, then read sliced `id` values `items = [20, 30]` (`int_output = 3`, `bool_output = true` slice survived parent destroy); ragged `finish()` fails `int_secondary = 72105` (`err_length_mismatch`); wrong-type `column[i32]('temp')` fails `int_tertiary = 72104` (`err_type_mismatch`).
- **`column-null-zero-nan-bool-bytes`:** build `Column[f64]` under `.allow_nan` with `[0.0, NaN, NULL]` (`int_output = 3`, `int_secondary = 1`, `bool_output = (!is_null(0) && !is_null(1) && is_null(2) && is_nan(value(1)!))`); under `.reject_nan`, appending `NaN` fails `int_tertiary = 72106`; also verify bit-packed `BoolColumn` (`[false, true, NULL]` encoded `items = [0, 1, 2]`) and immutable `BytesColumn` (`memory.View[u8]`, `bool_secondary = true`).
- **`string-column-null-vs-empty-and-utf8`:** build `StringColumn` with `["", NULL, when.text_arg ("ok")]` -> `int_output = 3`, `int_secondary = 1`, `bool_output = (!is_null(0) && at(0).len() == 0 && is_null(1))`, `text_output = "ok"` via `TextSlice.clone_string()`; appending invalid UTF-8 `[0xff, 0xfe]` fails atomically with `int_tertiary = 72107` (`err_invalid_utf8`).
- **`selection-compact-preserves-order`:** build 5-row batch from `when.samples = [10, 20, 30, 40, 50]` with NULL at index 3; compact with ascending `[1, 3, 4]` under `.preserve_order` -> `int_output = 3`, `int_secondary = 1`, `items = [20, -1, 50]` (`-1` sentinel emitted by test only when `is_null(1) == true`, `bool_output = true`); unsorted `[3, 1]` under `.preserve_order` fails `int_tertiary = 72115`.
- **`selection-bitset-roundtrip-and-intersect`:** build `Selection` `[0, 2, 4]` over `when.int_limit (5)` rows, round-trip through `to_bitset()` / `selection_from_bitset`, and intersect with `[2, 3, 4]` -> `int_output = 2`, `bool_output = is_ordered (true)`, `items = [2, 4]`.
- **`dictionary-encode-decode-and-invalid-code`:** encode `StringColumn` `["b", NULL, "a", "b", ""]` into `StringDictionary`, decode back and serialize decoded rows as CSV `text_output = "b,,a,b,"` (`int_output = dict_len (3)`, `int_secondary = null_count (1)`); calling `string_dict_from_parts` with out-of-range code `9` fails `int_tertiary = 72111`.
- **`arrow-zero-copy-export-adopt-and-copy`:** export 3-row `(id: i64, tag: string)` (`[10, 20, 30]`, `["a", NULL, "b"]`) via `export_arrow_batch`, verify `exported_data_address(0) == batch_col_address` (`bool_output = true`), destroy original `Batch` BEFORE `import_arrow_export(..., .zero_copy_adopt, ...)` (`int_output = 3`, `items = [10, 20, 30]`, `text_output = "a,,b"`); also re-export and import via `.copy` (`int_secondary = 3`, `bool_secondary = true` double `release()` idempotent and wrapper invalidated after import).
- **`arrow-invalid-abi-and-released-fails-closed`:** `import_arrow_batch` with nil pointer fails `error_code = "72112"` (`corrupt`); unsupported format `"tdD"` fails `int_output = 72113` leaving caller's valid release pointers untouched (`bool_output = true`); already-released struct (`release == NULL`) fails `int_secondary = 72114` (`err_arrow_released`).
- **`batch-budget-rollback-and-single-lease-lifecycle`:** `BatchBuilder` against tight `base.resources.Budget` (`when.int_limit = 32` bytes) fails `error_code = "72109"` (`limit_exceeded`) leaving `int_output = budget.used() (0)`; second larger budget verifies `finish -> slice -> project -> export` charges once (`bool_output = true`) and returns `int_secondary = budget.used() (0)` only after the last owner is destroyed.
- **`columnar-unset-policy-and-zero-value-rejected`:** `BatchConfig` with `nan_policy: .unset` fails `error_code = "72101"` (`invalid_input`), and zero-value `Batch{}.column[i64]("x")` fails `int_output = 72102`.

### `query-plan` (10 cases)

- **`expr-kleene-three-valued-null-logic`:** evaluate `AND` (9 combos), `OR` (9 combos), `NOT` (3 inputs), and `NULL = NULL` (1 check) via `eval_expr` over `{false=0, true=1, NULL=2}` -> `int_output = 22` and exact 22-element encoded vector `items = [0,0,0, 0,1,2, 0,2,2, 0,1,2, 1,1,1, 2,1,2, 1,0,2, 2]`.
- **`expr-nan-policies-and-checked-overflow`:** evaluate `NaN == NaN` via `eval_expr` under `.ieee_754` (`bool_output = false`), `.total_order_nan_greatest` (`bool_secondary = true`), `.reject_nan` (`int_output = 72010`); evaluate `max_i64 + 1` (`int_secondary = 72008`), `10 / 0` (`int_tertiary = 72009`).
- **`expr-static-schema-type-mismatch-and-arena-id`:** `validate_against` rejects `eq('sensor', scalar_string('x'))` on `i64` with `error_code = "72004"` (`invalid_input`), rejects `'missing'` with `int_output = 72005`; cross-builder `ExprId` fails `int_secondary = 72003`; zero `Scalar{}` (`.unset`) fails `int_tertiary = 72003`.
- **`plan-error-atomic-derived-schema-and-explain`:** build `scan(id:1, temp:2) -> filter -> project(['temp', 'id'])`; invalid `filter` on missing column fails `int_output = 72005` leaving `node_count() == int_secondary (3)`; `output_schema()` has sequential IDs `text_output = "temp:1,id:2"`; `explain()` lists `Project`, `Filter`, `Scan` (`bool_output = true`).
- **`optimizer-predicate-pushdown-and-rewrite-counts`:** optimize `scan -> sort -> project -> filter(id > 2)` -> Filter hops across both `Project` and `Sort` (`int_output = report.predicates_pushed (2)`), `explain()` places `Filter` directly above `Scan` (`bool_output = true`).
- **`optimizer-projection-pushdown-fusion-folding-count-star`:** optimize 3-column `(a, b, c)` scan with `filter(a > 1) -> filter(a < 5) -> filter(1 + 1 == 2) -> project(['a'])` -> `int_output = filters_fused (2)`, `int_secondary = constants_folded (1)`, `int_tertiary = projections_pruned (2)` (`b` and `c` pruned); also verify `scan(a,b) -> group_by([], [COUNT(*)])` preserves cardinality flag (`bool_output = true`).
- **`optimizer-safety-barriers-outer-join-limit-having-fallible`:** verify `predicates_pushed == 0` across all 4 barriers: right-side filter over `LEFT OUTER JOIN` (`int_output = 0`), filter over `LIMIT` (`int_secondary = 0`), `HAVING` filter over `Aggregate` (`int_tertiary = 0`), fallible `10 / x > 1` filter over row-reducing `Filter` (`bool_output = true`), and non-folding of `1 / 0` constant (`bool_secondary = true`).
- **`plan-join-semantics-mismatch-and-duplicate-column`:** joining two plans with different `PlanSemantics` fails `error_code = "72001"` (`invalid_input`); joining two matching plans with overlapping column names and empty prefixes fails `int_output = 72006` (`err_duplicate_column`).
- **`plan-sort-and-limit-validation`:** `sort` with `.unset` direction fails `error_code = "72001"`, `limit(-1, 5)` fails `int_output = 72001`, valid `sort -> limit` preserves `node_count() == int_secondary (3)`.
- **`plan-unset-policy-and-zero-value-rejected`:** `optimize` with `OptimizerMode.unset` fails `error_code = "72001"` (`invalid_input`); zero-value `Plan{}.explain()` fails `int_output = 72002`.

### `query-exec` (10 cases)

- **`cursor-bounded-batches-eos-closed-sort-limit`:** execute scan of 7 rows `when.samples = [30, 10, 50, 20, 40, 60, 70]` with `batch_size = when.int_limit (3)` -> `items = [3, 3, 1]` (`int_output = 3`), clean EOS `bool_output = true`, calling `close()` then `next()` fails `int_secondary = 72017` (`err_closed`); also execute `sort(desc, nulls_first) -> limit(offset: 2, count: 3)` over `[30, NULL, 10, 50, 20, 40, NULL]` -> `text_output = "50,40,30"` (`bool_secondary = true` nulls placed first).
- **`exec-cooperative-context-cancel-and-deadline`:** canceled `base.context.Context` fails `error_code = "72011"` (`canceled`); expired deadline context fails `int_output = 72012` (`err_deadline_exceeded`); zero-value uninitialized context fails `int_secondary = 72013` (`err_invalid_context`).
- **`exec-optimizer-equivalence-and-short-circuit-barriers`:** execute unoptimized vs optimized on `when.samples = [0, 2, 5, 10]`: (a) `COUNT(*)` with projection pruning yields `int_output = 4` on both (`bool_output = true`); (b) fused `filter(x != 0) -> filter(10 / x >= 2)` skips `x = 0` without division-by-zero and yields `items = [2, 5]` (`int_secondary = 2`, `bool_secondary = true` matching `LEFT OUTER JOIN` & `LIMIT` barrier equivalence).
- **`hash-aggregate-group-by-null-and-signed-zero`:** group 6 rows with pinned keys `[1, 1, 2, NULL, NULL, 1]` and values `when.samples = [10, 20, 30, 40, 50, 60]` -> 3 sorted groups `text_output = "NULL:2:90,1:3:90,2:1:30"` (`int_output = 3`, `int_secondary = 90`); also group float keys `[-0.0, +0.0]` into `int_tertiary = 1` group and verify global empty `COUNT(*)=0` vs keyed empty `0` rows (`bool_output = true`).
- **`agg-state-associative-merge-including-extreme-i64`:** 3-way associative merge of `when.samples = [10, 20, 30, 40, 50, 60]` for `sum` (`int_output = 210`) and `avg` (`int_secondary = 35`); also merge `[max_i64]`, `[1]`, `[-1]` in both parenthesizations verifying exact 128-bit accumulator yields `max_i64` (`bool_output = true`), and singleton `variance_sample == NULL` vs `variance_pop == 0.0` (`bool_secondary = true`).
- **`hash-join-kinds-multiplicity-and-null-match`:** pinned left keys `[1, 1, 2, NULL]` and right keys `[1, 1, 3, NULL]` (right values `[10, 11, 12, 13]`): under `.sql_null_ne_null`, 6 join kinds produce row counts `items = [4, 6, 6, 8, 2, 2]` with exact inner join pairs `text_output = "1-10,1-11,1-10,1-11"`; under `.null_equals_null`, inner join matches NULL=NULL yielding `int_output = 5` (`bool_output = true`).
- **`spill-forbid-and-max-spill-bytes-exceeded`:** hash join under `.forbid_spill` with `memory_budget_bytes = when.int_limit (64)` fails `error_code = "72014"` (`limit_exceeded`); under `.spill_memory_codec` with `max_spill_bytes = 32` fails `int_output = 72007` (`err_limit_exceeded`).
- **`spill-codec-and-dir-roundtrip-corrupt-and-cleanup`:** execute 12-row hash join under `.spill_memory_codec` and `.spill_to_dir` (`int_output = 12`, results match in-memory `bool_output = true`, temp dir has 0 residual files after `close()`/`destroy()` `bool_secondary = true`); bit-flip at `when.int_arg (20)` fails `int_secondary = 72015` and appending trailing junk bytes to a valid frame fails `int_tertiary = 72015`.
- **`flow-channel-bridge-close-drop-and-fail-fast`:** (a) stream `when.samples = [1, 2, 3, 4, 5]` (`batch_size = when.int_limit (2)`) via `execute_to_channel(..., .close_on_finish)` into cap-4 channel, pull back via `ChannelBatchSource` into a second `Plan` -> `int_output = 5`, `items = [1, 2, 3, 4, 5]`; (b) `.drop_oldest` on cap-2 channel evicts `int_secondary = 1` batch with 0 leaks; (c) `.drop_newest` on cap-2 channel drops `int_tertiary = 1` batch with 0 leaks (`bool_output = true`); (d) `.fail_fast` on full cap-2 channel returns error and destroys unsent batch with 0 leaks (`bool_secondary = true`).
- **`external-engine-arrow-adapter-typed-plan-and-schema-check`:** delegate supported `Filter` plan over `when.samples = [10, 25, 30]` to an external callback that inspects typed `PlanDescriptor` (`bool_output = true`), borrows Arrow inputs, and returns foreign result via `adopt_raw_arrow_export` -> `int_output = 2`, `items = [25, 30]`; delegating unsupported `Join` fails `int_secondary = 72018` (`err_unsupported`); returning wrong schema fails `int_tertiary = 72020` (`err_schema_mismatch`).
