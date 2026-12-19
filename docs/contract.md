# Behaviour Contracts and DRIFT Assurance — `radoxv/query`

DRIFT schema `0.3` is the sole authoritative source for approved behavioural
contracts (pins in `tools/drift/cli-version` and `tools/drift/revision`).
`README.md` and `docs/modules/*.md` explain the API; they never override
approved contracts. `.drift/config.toml` and all 3 contracts require explicit
owner approval (`drift approve`) before release; agents never self-approve.

## Contract Plan (4 Contracts / 43 Cases)

All 4 contracts use the typed `query-api@1` profile
(`.drift/profiles/query-api@1.toml`), where:
- Every case pins explicit inputs and concrete observable outputs (DRIFT 0.3
  canonical TOML forbids inline `#` comments: `DR-E004`);
- `then.error_code` records the stable local decimal error code as text (`""`
  on success) and `then.category` records the canonical `base.errors.Code` name
  — never fragile diagnostic prose;
- `query-plan` tests exercise ONLY `query.v`, `expr.v`, `plan.v`, `optimizer.v`,
  and `query.columnar` (pure `eval_expr` + `Plan` + `Optimizer`), `query-exec`
  tests exercise end-to-end execution across `exec.v`, `sort.v`, `filter_vec.v`,
  `pull.v`, `aggregate.v`, `join.v`, `spill.v`, `flow_bridge.v`, and `adapter.v`,
  and `query-arrowstream` tests exercise the Apache Arrow C Stream Interface in
  `arrowstream/`.

| Contract file | Surface | Code binding | Cases |
|---|---|---|---:|
| `.drift/contracts/query-columnar.toml` | `query.columnar` | `columnar/*.v`, `columnar/*.h` | 12 |
| `.drift/contracts/query-plan.toml` | `query.plan` | `query.v`, `expr.v`, `plan.v`, `optimizer.v`, `query_plan_test.v`, `query_plan_laws_test.v` | 11 |
| `.drift/contracts/query-exec.toml` | `query.exec` | `exec.v`, `sort.v`, `filter_vec.v`, `pull.v`, `aggregate.v`, `join.v`, `spill.v`, `flow_bridge.v`, `adapter.v`, `query_exec_test.v`, `query_exec_laws_test.v`, `query_pull_test.v` | 17 |
| `.drift/contracts/query-arrowstream.toml` | `query.arrowstream` | `arrowstream/*.v`, `arrowstream/*.h` | 3 |

## Case Definitions

Individual case scenarios, inputs, and expected observations live exclusively in
`.drift/contracts/*.toml` and are verified via `make drift-check` and
`make drift-gate`. They are intentionally not duplicated in Markdown to avoid drift.
