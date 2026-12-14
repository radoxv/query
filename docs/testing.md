# Testing and Verification Strategy — `radoxv/query`

Verification separates fast native tests, deterministic law/differential tests,
manual-memory sanitizer checks, static policy linting, external consumer
probes, and DRIFT behavioural contracts.

## Test Suites

| Suite | Command | Scope & Oracles |
|---|---|---|
| Native unit & negative tests | `make test` | `columnar/columnar_test.v`, `query_plan_test.v`, `query_exec_test.v`, `examples/basic/main.v` — boundary inputs, `.unset`/zero-value rejections, UTF-8/NaN/null-vs-zero invariants, Arrow ABI negative tests, spill corruption, context cancellation |
| Law & differential suites | `make test` | `columnar/columnar_laws_test.v`, `query_plan_laws_test.v`, `query_exec_laws_test.v` — fixed-seed Kleene truth tables, optimizer equivalence, outer-join/limit barriers, associative `AggState` monoid laws, O(N*M) nested-loop join oracle, CRC32C spill bit-flip oracle |
| Manual memory (`-gc none`) | `make lsan` | Every `*_test.v` binary AND `examples/*/main.v` compiled directly with `-nocache -gc none -cc gcc -cflags '-O0 -fsanitize=address,leak,undefined'` — requires 0 leaks, 0 UAF, 0 UB |
| Concurrency & atomic refcounts | `make tsan` | `columnar/columnar_test.v` and `query_plan_test.v` compiled under `-gc none -cc gcc -cflags '-O0 -fsanitize=thread'` (`setarch -R`) — verifies 0 data races (enabled in CI via `run_tsan: true`) |
| External consumer probe | `make ext-probe` | Compiles and runs an out-of-tree `VMODULES` consumer importing `query` + `query.columnar` under both default GC and `-gc none` + ASan/LSan/UBSan, verifying zero `vlib` shadowing and V 0.5.3 `-skip-unused` codegen |
| Import DAG & doc hygiene | `make check-imports`, `make check-docs` | Strict Phase-03 runtime allow-list, bare-submodule rejection, forbidden-prefix rejection, link integrity, version parity, and `README.md` Quick Start `-W -gc none -check` compilation |
| Formatting, vet & static lint | `make fmt`, `make vet`, `make lint` | `v fmt -verify`, `v vet` over every `.v` file (including `*_test.v`), and `vlint --config vlint.toml .` (0 diagnostics) |
| DRIFT behavioural gate | `make drift-check`, `make drift-gate`, `make bridge-provenance` | Verifies vendored `drift_v` SHA-256 provenance, runs 30 cases across 3 contracts with contract mutants under `-W -gc none`, and evaluates `drift gate --explain` |

## Local vs Linux CI Parity (`make check` vs `make check-ci`)

`make check` intentionally omits `tsan` so contributors without Linux GCC TSan
experience zero drift, while shared CI runs `make tsan` (`run_tsan: true` in
`.github/workflows/ci.yml`). For full Linux CI parity locally, run:

```sh
V_C_ERROR_BUG_REPORT_DISABLED=1 make check-ci
```

`make check-ci` is equivalent to `make check && make tsan`.

## Cross-Platform & File-Backed Tests

- File-backed spill tests create temporary directories recursively under
  `os.temp_dir()` or `.build/` via `os.mkdir_all` so clean CI checkouts on
  Linux and Windows pass without pre-existing `.build/` directories.
- Cross-compilation syntax check `v -os windows -check` is run pre-push and
  native Windows CI runs on every PR and push to `main`.
- `make lsan` runs on Linux GCC; unavailable checks on other platforms are
  reported explicitly rather than silently skipped.
