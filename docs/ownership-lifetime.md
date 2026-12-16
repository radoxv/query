# Ownership, Lifetime, Concurrency, and Spill Semantics — `radoxv/query`

This document defines the normative memory-ownership, borrowing, Arrow C Data
Interface transfer, concurrency, and spill-durability rules for `radoxv/query`
under both default GC and `-gc none`.

## 1. Single Ownership & Reference-Counted Columnar Blocks

- **Owned types** MUST be released via their idempotent `destroy()` (or
  `close()` / `release()` alias) method under `-gc none`:
  - `query.columnar`: `Column[T]`, `BoolColumn`, `StringColumn`, `BytesColumn`,
    `BatchBuilder`, `Batch`, `Selection`, `StringDictionary`, `IntDictionary`,
    `ArrowBatchExport`.
  - `query`: `ExprBuilder`, `Expr`, `Plan`, `BatchCursor`, `PullCursor`, `AggState`,
    `SpillStore`, `Scalar` (only when `is_owned()` — literal scalars constructed
    via `scalar_*` allocate 0 heap bytes, while `AggState.finalize()` may return
    an owned string scalar whose `destroy()` frees it safely and idempotently).
  - `query.arrowstream`: `ArrowStreamExport`, `ArrowStreamReader`.
- **Idempotence invariant:** Calling `destroy()` / `close()` / `release()`
  repeatedly (`N >= 2` times) on any owned object or on a zero-valued struct
  must be a safe no-op with zero double-free or UAF.
- **Zero-value fail-closed:** Zero-valued structs (`Batch{}`, `Column[f64]{}`,
  `Selection{}`, `Scalar{}`, `Expr{}`, `Plan{}`, `BatchCursor{}`, `AggState{}`)
  report `is_valid() == false` (or `ScalarKind.unset`) and reject every
  operational method with `err_uninitialized` / `err_invalid_expr`
  (`72002` / `72003` / `72102`) without mutating state.
- **Reference-counted column blocks (`Batch.slice`, `Batch.project`,
  `export_arrow_batch`, `scan_batch`):**
  - Individual column backing buffers live in C-heap (`C.calloc`) atomically
    ref-counted (`sync.stdatomic`) blocks so `Batch.slice`, `Batch.project`,
    `scan_batch`, and `export_arrow_batch` share immutable 64-byte-aligned
    buffers with O(columns) cost and zero data copies — and remain invisible to
    premature collection under V's default Boehm GC even if C relocates an
    exported `ArrowArray` into foreign memory.
  - Each physical column block owns at most **one** `base.resources.Lease`;
    slicing, projecting, or exporting never duplicates the lease and releases
    the single reservation exactly once when the final atomic refcount hits 0.
  - Destroying the original `Batch` or `Plan` before a slice, derived `Plan`,
    open `BatchCursor`, or `ArrowBatchExport` is safe: underlying storage lives
    until the last holder drops its refcount to 0.
- **No shallow-copy double-destroy:** Outside explicit `slice()`, `project()`,
  `clone()`, or `export_arrow_batch()`, callers must not copy an owned struct
  by value and call `destroy()` on both copies. V does not enforce static move
  semantics or borrow checking.

## 2. Non-Owning Views & Invalidation Rules

The following types are **non-owning views** (zero heap allocations, no
`destroy()` method):

- `columnar.ColumnView[T]`, `columnar.BoolColumnView`,
  `columnar.StringColumnView`, `columnar.BytesColumnView`.
- `columnar.TextSlice` (read-only, length-bounded, non-NUL-terminated UTF-8
  slice returned by `StringColumnView.at(i)` / `value(i)`) and
  `memory.View[u8]` (read-only immutable byte slice returned by
  `BytesColumnView.at(i)` / `value(i)`). Neither permits mutating finalized
  shared buffers or passing raw pointers as NUL-terminated C strings.
- Borrowed `[]&columnar.ArrowBatchExport` inputs passed to
  `ExternalArrowExecFn` during `execute_with_engine`.

**Invalidation rule:** Every non-owning view becomes invalid immediately when
its owning `Batch`, `Column`, `StringColumn`, `BytesColumn`, or `Dictionary` is
destroyed. `is_valid()` on views checks construction validity, not live owner
liveness. Callers requiring data beyond the owner's lifetime must call
`clone()`, `clone_at()`, `copy_at_into(...)`, or `Selection.compact(...)`.

**Address-stable `ChannelBatchSource` & single-pass `scan_source`:**
- `new_channel_batch_source(&ch)` clones an owned ref-counted channel handle
  (`ch.clone_handle()`) into an address-stable heap state block, so moving
  `ChannelBatchSource` by value never invalidates `SourceRef`. Callers must
  keep `ChannelBatchSource` alive until all plans/cursors reading it finish,
  then call `destroy()` idempotently.
- `scan_source` plans are explicitly **single-execution**: `Plan.clone()`
  returns `err_unsupported` and a second `execute()` or `execute_pull()` returns
  `err_closed`.
- `scan_schema` plans are **source-neutral** (cloneable and optimizable) and
  bind a `query.SourceRef` per `Plan.open_pull(mut ctx, src, cfg)` call.
  `open_pull` rejects already-bound `scan_batch`/`scan_source` plans with
  `err_invalid_config` and rejects blocking plans (`Sort`/`Join`/`Aggregate`)
  with `err_blocking_plan` (`72021`) without pulling or closing `src`. Once
  `open_pull` succeeds, `PullCursor` owns `src` and invokes `close_fn` exactly
  once across EOF, `LIMIT 0`, cancellation, deadline, runtime error, `close()`,
  or `destroy()`.
- `query.arrowstream` (`ArrowStreamExport` / `ArrowStreamReader`): each exported
  or adopted `ArrowArray` owns independent atomic `ColBlock` refcounts, so
  releasing or destroying the `ArrowArrayStream` before reading and destroying
  already-yielded `Batch` handles is safe and race-free. `ArrowStreamReader.into_source_ref()`
  transfers stream ownership into a `query.SourceRef` whose `close_fn` releases
  the stream exactly once.

## 3. Arrow C Data Interface ABI & Lifetime Contract

`query.columnar` implements the Apache Arrow C Data Interface (`ArrowSchema`
and `ArrowArray` in `columnar/arrow_abi.h`):

- **Trusted in-process precondition:** Because `ArrowArray` carries raw pointers
  without allocation byte sizes, `import_arrow_batch` is strictly an in-process
  FFI boundary for trusted, live, sufficiently sized allocations. Untrusted wire
  payloads MUST use CRC32C length-delimited `decode_batch_frame`.
- **Zero-copy export (`export_arrow_batch`):**
  - Native `BatchBuilder` columns guarantee 64-byte alignment; `ColumnView.alignment()`
    reports actual verified alignment (64 for native un-sliced columns, shifted
    `gcd(align, byte_offset)` for slices, or verified natural alignment for
    adopted foreign Arrow arrays).
  - `ArrowBatchExport` tracks each root independently (`is_schema_released()`,
    `is_array_released()`, `is_valid()` requires both live). Calling the C
    `release` callback or `ArrowBatchExport.release()` is strictly idempotent.
- **Import (`import_arrow_batch`, `import_arrow_export`, `adopt_raw_arrow_export`):**
  - Requires explicit `ArrowImportConfig{ policy, nan_policy, max_rows, max_bytes, schema_limits }`.
  - Validation runs completely **before** taking ownership: nil pointers fail
    with `err_arrow_abi` (`72112`), already-released roots (`release == NULL`)
    fail with `err_arrow_released` (`72114`), unsupported formats/parent-nulls/
    dictionaries fail with `err_arrow_unsupported` (`72113`), and malformed
    offsets/UTF-8/alignment/limits fail closed — leaving BOTH caller `s` and
    `a` untouched and unreleased so the caller retains cleanup ownership.
  - Handles `null_count == -1` (computes exact null count), non-zero parent +
    child offsets (checked `i64` arithmetic), non-byte-aligned validity bitmap
    bit offsets, and skips payload UTF-8/NaN validation on slots marked NULL.
  - **On success:** `ArrowSchema` is always released immediately after building
    the derived sequential-ID `codec.schema.Schema`. Under `.copy`, unaligned
    foreign buffers are copied byte-safely into fresh 64-byte-aligned buffers
    and `ArrowArray` is released immediately. Under `.zero_copy_adopt`,
    primitive buffers must satisfy natural alignment `align_of[T]()`, and
    `ArrowArray` moves via `query_arrow_move_array` into a C-heap ref-counted
    foreign owner whose finalizer invokes the foreign `release` callback once
    when the last `Batch` handle is destroyed. `import_arrow_export` consumes
    the wrapper on success.

## 4. Error Atomicity & Rollback

- **Builders & planners (`BatchBuilder`, `ExprBuilder`, `Plan`):** Every
  validation check (schema lookup, type compatibility, capacity/depth limits,
  UTF-8, NaN policy, non-nullability) executes before mutating live state. A
  failed `append_*`, `filter`, `project`, `group_by`, `join`, `sort`, or
  `limit` leaves the builder or plan in its exact prior valid state.
- **Multi-step construction:** Internal allocations use `mut ok := false; defer { if !ok { ... } }`
  cleanup guards so partial failures release every intermediate buffer and
  `base.resources.Lease` with 0 leaks.
- **Execution (`BatchCursor`, `execute_to_channel`):** In `0.1.0`, `Plan.execute`
  eagerly evaluates operators into bounded output chunks (`<= cfg.batch_size`)
  served sequentially via `BatchCursor.next`. Streaming execution is NOT
  transactionally atomic across emitted batches: if a failure occurs (e.g.,
  division by zero, overflow, context cancellation, or memory budget
  exhaustion), batches already pulled by the caller or sent to `flow.Channel`
  are not rolled back. Within a single `next()` call, a failure never returns a
  half-constructed `Batch` and never leaks temporary state.
- **Channel send outcomes & cleanup (`flow_bridge.v`):** `execute_to_channel`
  requires explicit `ChannelClosePolicy` (`.close_on_finish` or `.leave_open`)
  and handles all send outcomes with 0 leaks: `.accepted` transfers ownership
  (destroying any `.drop_oldest` evicted batch), `.dropped_newest` destroys the
  unsent batch immediately, and any send error (`.fail_fast` full / closed /
  canceled / deadline) destroys the unsent batch before returning. Callers
  abandoning a non-empty channel should invoke `drain_and_destroy_channel(mut ch)`
  because `flow.Channel.destroy()` does not run item destructors.

## 5. Concurrency Model

- **Single-owner types:** `Column`, `BatchBuilder`, `Selection`, `Dictionary`,
  `ExprBuilder`, `Expr`, `Plan`, `BatchCursor`, `AggState`, and `SpillStore`
  are **not thread-safe** for concurrent mutation; they are single-owner or
  externally synchronized.
- **Immutable shared `Batch` & `ArrowBatchExport`:** Atomic refcount increments
  and decrements on finalized `Batch` backing blocks are thread-safe via
  `sync.stdatomic`, permitting safe concurrent read-only scans of immutable
  slices across threads when each thread owns its own `Batch` handle (created
  via `slice`/`project` on the owning thread before handoff) and calls
  `destroy()` on its own handle.
- **Zero hidden threads:** `radoxv/query` never spawns background worker
  threads. Parallelism and concurrent pipelines are explicitly composed by the
  caller using `flow.Channel[columnar.Batch]` or `radoxv/tasks`.

## 6. Memory Budgets, Controlled Spill & Honest Boundaries

- **Application-level budget accounting:** `ExecConfig.memory_budget_bytes` is
  enforced via `base.resources.Budget` for `Aggregate` group states (direct-addressed
  slot table, keys, and string accumulators) and checked arithmetic accounting for
  `Join` (build-side size + optional Bloom filter + pair index array) and `Sort`
  (run buffers, row index arrays, and k-way merge chunk buffers + output chunk).
  Under `.spill_memory_codec` and `.spill_to_dir`, `Join` uses adaptive multi-pass
  radix partitioning (`4..64` partitions/pass with bounded depth and heavy-hitter
  termination; note that concatenated join inputs remain resident during initial
  partitioning), and `Sort` uses byte-bounded run-generation plus multi-pass
  tournament-tree k-way merge (streaming input on non-blocking limit-free child
  chains and streaming output lazily through `BatchCursor.next()` when `Sort` is
  the plan root; multi-pass merges keep old and new pass stores concurrently live
  during a pass, requiring ~2x input frame bytes in `max_spill_bytes`), while
  `Aggregate` operates within `memory_budget_bytes` (failing closed with
  `err_memory_budget_exceeded` if exceeded). This is application-level accounting,
  not OS cgroup or RSS isolation.
- **Spill policies:**
  - `.forbid_spill`: zero temporary files or spill frames; fails closed with
    `err_memory_budget_exceeded` (`72014`) whenever tracked operator memory
    would exceed `memory_budget_bytes`.
  - `.spill_memory_codec`: serializes partitioned spill batches into bounded
    CRC32C-framed byte buffers via `codec.encode_frame_into` (capped by
    `max_spill_bytes`), enabling deterministic offline testing and fault
    injection. Note: frames remain in process RAM bounded by `max_spill_bytes`,
    separate from in-flight operator `memory_budget_bytes`.
  - `.spill_to_dir`: writes CRC32C-framed per-cursor temporary spill files
    inside caller-supplied `spill_dir` (capped by `max_spill_bytes`), verifies
    CRC32C + exact full-frame consumption + inner bounds before allocating on
    read-back (corrupted bytes or trailing junk fail closed with
    `err_corrupt_spill`), closes file descriptors before unlinking (Windows-safe),
    and removes all temporary files in `close()` / `destroy()`. If a skewed
    hot-key partition still exceeds `memory_budget_bytes`, execution fails
    closed cleanly with `err_memory_budget_exceeded` (bounded termination).
    Spill files are ephemeral scratch data, NOT durable crash-recoverable storage.
- **V 0.5.3 `-gc none` & `vlint` invariants:**
  - Zero V interface boxing (`mem-interface-box-leak`).
  - Caught `IError` values are released with `base.errors.destroy_error(err)`.
  - Avoid `os.stat`, `os.mmap_open`, `vlib/log`, and narrow-scalar Result
    unwraps mixed with stack-owned structs (`vlang/v#33658`).
