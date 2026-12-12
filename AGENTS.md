# AGENTS.md — radoxv/query

Explicit-lifetime V 0.5.3 columnar storage and vectorized query library (pin:
`tools/v-commit`). Support default GC and `-gc none`. `query.v` is the root
module; `columnar/` is the `query.columnar` submodule.

## Read only what the change needs

1. Start with `README.md`, the target module, and its nearby tests. When DRIFT
   is active, query `drift recall query` to locate the relevant seam. Do not
   bulk-read `docs/` or all contracts.
2. Public API → `docs/api-design.md` and `docs/modules/<module>.md`.
3. Manual memory (`-gc none`), Arrow ABI, or spill semantics → `docs/ownership-lifetime.md`.
4. Covered behaviour → only the affected `.drift/contracts/query-*.toml` and
   `docs/contract.md`.
5. V compiler or `vlib` bugs → follow the [upstream V guide](https://github.com/radoxv/.github/blob/main/docs/upstream-v.md).

## Hard invariants

- Keep imports acyclic and strictly within Phase 03: `radoxv/base`,
  `radoxv/memory`, `radoxv/kernels`, `radoxv/collections`, `radoxv/codec`, and
  `radoxv/flow` (+ transitive `tasks`/`storage` pinned in CI) are the **only**
  permitted runtime dependencies. Forbidden in production: `check`, `bench`,
  `observe`, `wire`, `security`, `iot`, `ai`, `drift_v`, `net`, `syncdata`,
  `search`, `state`, `cpu`, `data`, `geometry`, `db`, `sql`, `log`. Always use
  qualified imports (`import query.columnar`). Run `make check-imports`.
- Fail closed on `.unset` policies, zero values, out-of-bounds indices, ragged
  batches, disallowed NULLs, invalid UTF-8, rejected NaN/Inf, invalid
  dictionary codes, invalid Arrow ABI/alignment/offsets, type mismatches,
  checked integer overflow, division by zero, memory budget exhaustion, and
  corrupt CRC32C spill frames; never partially mutate live state on rejection.
- Keep claims honest: `NULL != 0 != "" != NaN`; zero-copy Arrow interop holds
  only when ABI/alignment/lifetime checks pass; `memory_budget_bytes` is
  application-level accounting (not OS cgroup isolation); spill files are
  ephemeral scratch, not durable storage; external engines (such as DuckDB)
  plug in through `ExternalEngineRef` rather than bundling C engines in core.
- Keep unsafe code confined (`columnar/arrow.v`, `columnar/arrow_abi.h`, raw
  buffer views) and avoid interface boxing (`mem-interface-box-leak`). Under
  `-gc none`, make `destroy()`/`close()`/`release()` strictly idempotent on all
  owning types, release caught `IError` with `errors.destroy_error(err)`,
  isolate narrow-scalar Result unwraps (`vlang/v#33658`), and avoid `os.stat`,
  `os.mmap_open`, `vlib/log`, and fixed-size arrays in generic structs. Set
  `V_C_ERROR_BUG_REPORT_DISABLED=1` for V checks.
- Never weaken checks or oracles. Preserve negative, corruption, optimizer
  equivalence, Arrow ABI, and failing-seed tests; report missing or blocked
  evidence. Never fabricate observations, edit trust roots/workflows without
  explicit owner approval, or run `drift approve` on the owner's behalf.
- Update `CHANGELOG.md` under `## [Unreleased]` or use the `skip-changelog`
  label. On green code PRs, consider a
  [Countergreen](https://github.com/rad-ox/countergreen) test-adequacy review
  before merge and an [Assertide](https://github.com/rad-ox/assertide)
  evidence-bound check on completion/release handoffs.

## Verify

- Targeted: `make check-imports`, `make check-docs`, `make ext-probe`,
  `make fmt`, `make vet`, `make test`, `make lsan`, `make lint`.
- Full: `make check` runs all checks plus `drift-check`, `drift-gate`, and
  `bridge-provenance`. Report exactly what passed, failed, or was not run.
