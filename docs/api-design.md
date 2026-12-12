# API Design Guidelines — `radoxv/query`

Concise design rules and review checklist for public APIs in `radoxv/query`,
aligned with **V Design Standard 0.2**. Approved behavioural guarantees live in
`.drift/contracts/query-*.toml`; this document governs naming, error contracts,
policies, and evolution.

## 1. Core Principles

1. **Native first & ecosystem reuse.** Reuse V native `[]T`, `string`, `?T`,
   `!T`, `IError` and published Phase-01/02/03 primitives (`base.errors`,
   `base.context`, `base.resources`, `memory.AlignedBuffer`, `memory.Buffer`,
   `memory.View`, `kernels.stats.Moments`, `kernels.bytes.validate_utf8`,
   `collections.bitset.BitSet`, `collections.hash.HashMap`/`HashSeed`,
   `codec.schema.Schema`, `codec` CRC32C framing, `flow.Channel`,
   `flow.SourceRef`) rather than duplicating parallel types.
2. **Concrete types before interfaces.** Avoid boxed V interfaces (which leak
   via `memdup` under `-gc none`). Use concrete tagged types (`Column[T]`,
   `Batch`, `Expr`, `Plan`, `AggState`) and zero-boxing callback structs
   (`flow.SourceRef[columnar.Batch]`, `ExternalEngineRef`).
3. **Mechanism over policy.** Zero hidden defaults. Every policy enum
   (`NaNPolicy`, `OrderPolicy`, `ArrowImportPolicy`, `NaNComparePolicy`,
   `OverflowPolicy`, `SortDirection`, `NullOrder`, `JoinKind`,
   `NullMatchPolicy`, `SpillPolicy`, `OptimizerMode`, `AggKind`,
   `EngineTrustPolicy`) has `.unset` as its zero value and fails closed.
4. **One wrapper per signature — explicit absence vs error.** Never invent
   `!?T`. Fallible indexed column access returns `!(T, bool)` where `false`
   means `NULL` and errors report out-of-bounds/uninitialized; ergonomic
   `value(i) ?T` returns `none` on `NULL` or OOB (while preserving valid `NaN`
   as `some(NaN)`). Fallible `BatchCursor.next(mut ctx)` returns
   `!(columnar.Batch, bool)` where `false` means clean EOS and errors are never
   conflated with EOS.
5. **Separated optimizer & honest boundaries.** Logical optimization
   (`query.optimize(&plan, cfg)`) never mutates the input plan. Zero-copy Arrow
   guarantees apply strictly when ABI, alignment, and lifetime checks pass.
   Memory budgets are application-level accounting; spill files are ephemeral
   CRC32C-checked scratch; external SQL engines plug in through
   `ExternalEngineRef` over Arrow C Data Interface.
6. **Error atomicity.** Validation precedes mutation in `BatchBuilder`,
   `ExprBuilder`, `Plan`, `Selection`, `Dictionary`, and `import_arrow_batch`.
7. **Minimal acyclic dependencies.** Depend directly ONLY on `radoxv/base`,
   `radoxv/memory`, `radoxv/kernels`, `radoxv/collections`, `radoxv/codec`,
   `radoxv/flow`, and audited V 0.5.3 `vlib`, verified by
   `python3 tools/check_imports.py`.

## 2. Public Naming Dictionary

Use English identifiers: `snake_case` for functions/fields and `PascalCase` for
types.

| Verb / Name | Meaning in `radoxv/query` | Avoid using for |
| --- | --- | --- |
| `new_*` | Construct an explicit-config local object (`new_column`, `new_batch_builder`, `new_selection`, `new_expr_builder`, `new_agg_state`) | Hidden threads or I/O |
| `scan_batch` / `scan_source` | Start a logical `Plan` over borrowed batches or a `flow.SourceRef` | Materializing inputs eagerly |
| `column[T]` / `at` / `value` | Typed column view lookup / checked `(T, bool)` access / ergonomic `?T` access | Conflating `NULL` with `0` or `NaN` |
| `slice` / `project` | Zero-copy ref-counted row slice or column projection | Hidden deep copy |
| `clone` / `compact` / `copy_at_into` | Explicit allocating copy or caller-buffer copy | Aliasing mutable memory |
| `encode_*` / `decode` | Dictionary encoding or CRC32C spill framing round-trip | Unvalidated raw casts |
| `export_arrow_batch` / `import_arrow_batch` | Zero-copy Arrow C Data Interface export / validated `.zero_copy_adopt` or `.copy` import | Unchecked raw pointer adoption |
| `filter` / `group_by` / `join` / `sort` / `limit` | Error-atomic logical plan operators | Executing eagerly during planning |
| `optimize` / `explain` | Separated logical optimization pass / canonical deterministic plan formatting | Mutating the input plan |
| `execute` / `collect` / `next` | Open bounded `BatchCursor` (in `0.1.0`, eagerly evaluates into `<= batch_size` chunks) / materialize single batch / pull next bounded batch | Unbounded buffering or silent EOS on error |
| `merge` / `finalize` | Associative partial aggregate merge / produce final `Scalar` | Mutating input states |
| `close` / `destroy` / `release` | Strictly idempotent manual-memory and Arrow/spill teardown | Destroying shallow copies |

## 3. Disjoint Error Codes

- `query` root: `72000..72099`
- `query.columnar`: `72100..72199`
- Every error carries a canonical `base.errors.Code` category via
  `errors.new_literal(...)`. Control flow and tests must inspect
  `errors.code_of(err)` and `errors.category_of(err)`, never diagnostic text.

## 4. API Review Checklist

- [ ] Native V/`vlib` and Phase-01..03 ecosystem primitives reused before adding new types.
- [ ] Every policy enum has `.unset` as zero value and fails closed; every config validates bounds before allocating.
- [ ] `NULL`, `0`, `""`, and `NaN` remain strictly distinct across columnar and expression APIs.
- [ ] Fallible cursors (`BatchCursor.next`) and checked column reads (`at`) never conflate errors with EOS or `NULL`.
- [ ] Zero-copy Arrow export/import, ref-counted slices, spill cleanup, and idempotent `destroy()` pass `make lsan` (0 leaks) and `make lint` (0 diagnostics).
- [ ] Import DAG stays strictly acyclic (`make check-imports`).
- [ ] Unit, negative, corruption, Arrow ABI, optimizer equivalence, monoid, join-oracle, module docs, and DRIFT contracts agree.
