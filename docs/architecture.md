# Architecture and Acyclic Import DAG — `radoxv/query`

`radoxv/query` sits in **Phase 03 (Core / Infrastructure)** of the V6 industrial
ecosystem DAG. It provides two composable, explicit-lifetime data surfaces —
`query.columnar` (V6 `columnar`) and `query` (V6 `query`) — built directly over
the published upstream V6 stack (`radoxv/base`, `radoxv/memory`,
`radoxv/kernels`, `radoxv/collections`, `radoxv/codec`, `radoxv/flow`) plus
audited V 0.5.3 `vlib`, with zero network transport or bundled C database
engines and a strictly acyclic import DAG.

## 1. Repository Layout & Surface Mapping

Root-level V module layout (`v.mod` with `name: 'query'` at repository root
alongside `query.v` and submodule `columnar/`) guarantees identical import
paths (`import query`, `import query.columnar`) both inside the repository and
from external `VMODULES` consumers (verified by `make ext-probe`), with zero
`vlib` name shadowing (`build-submodule-vlib-conflict` in `vlint.toml`).

```text
query.v                         # Layer 1: root module `query` (version, error codes, policies, Scalar, RecordBatch)
expr.v                          # Layer 1: arena-backed ExprBuilder, flat Expr AST, Kleene 3-valued logic, typing
plan.v                          # Layer 1: error-atomic logical Plan builder, explain(), schema derivation
optimizer.v                     # Layer 1: separated logical Optimizer (pushdown, fusion, folding, safety barriers)
exec.v                          # Layer 1: vectorized bounded-batch execution engine & fallible BatchCursor
aggregate.v                     # Layer 1: SipHash-2-4 hash aggregation & associative AggState (kernels.stats.Moments)
join.v                          # Layer 1: 6-kind vectorized hash join (inner/left/right/full/semi/anti) & spill
spill.v                         # Layer 1: CRC32C-framed batch serialization (codec) & bounded SpillStore
flow_bridge.v                   # Layer 1: flow.Channel[columnar.Batch] & flow.SourceRef[columnar.Batch] bridges
adapter.v                       # Layer 1: zero-boxing ExternalEngineRef Arrow C Data Interface delegation boundary
columnar/
  columnar.v                    # Layer 0: `query.columnar` error codes, policies, config validation, bit helpers
  column.v                      # Layer 0: 64-byte-aligned Column[T], BoolColumn, StringColumn, BytesColumn & views
  batch.v                       # Layer 0: ref-counted equal-length Batch & BatchBuilder over codec.schema.Schema
  selection.v                   # Layer 0: Selection vector, collections.bitset interop, order-preserving compaction
  dictionary.v                  # Layer 0: StringDictionary & IntDictionary (collections.hash SipHash-2-4)
  arrow_abi.h                   # Layer 0: Apache Arrow C Data Interface (ArrowSchema, ArrowArray) C99 ABI header
  arrow.v                       # Layer 0: zero-copy Arrow export & fail-closed .zero_copy_adopt/.copy import
docs/
  architecture.md               # This document
  api-design.md                 # Design Standard 0.2 rules and API review checklist
  ownership-lifetime.md         # GC default & -gc none ownership, Arrow transfer, concurrency, spill semantics
  laws.md                       # Mathematical laws and independent reference oracles
  contract.md                   # DRIFT 0.3 assurance boundary and 30-case scenario registry
  testing.md                    # Verification gates (unit, laws, corruption, Arrow ABI, LSan, vlint, DRIFT)
  governance.md                 # Owner-controlled DRIFT governance activation
  evidence.md                   # Evidence capture and reproducibility
  release.md                    # Release and packaging checklist
  modules/                      # Per-module public API & invariant specs (columnar.md, query.md)
.drift/
  config.toml                   # Area configuration (owner approval required)
  profiles/query-api@1.toml     # Typed domain profile
  contracts/query-*.toml        # 3 behavioural contracts (10 cases each = 30 cases)
vlint.toml                      # Fail-closed schema v2 policy (gc_none = true, v_version = "0.5.3")
examples/basic/                 # Compilable runnable tour across query.columnar and query
tools/                          # Dev-only scripts, tools/v-commit, and tools/drift/ (bridge, tests, runners)
```

## 2. Strictly Acyclic DAG (External & Internal)

Production runtime imports flow strictly downward and are audited by an
explicit per-module allow-list, `v.mod` direct-dependency allow-list,
bare-submodule rejection (`columnar`), and forbidden-prefix list (`check`,
`bench`, `observe`, `wire`, `security`, `iot`, `ai`, `drift_v`, `net`,
`syncdata`, `search`, `state`, `cpu`, `data`, `geometry`, `db`, `sql`, `log`)
in `python3 tools/check_imports.py`:

```text
radoxv/query (Phase 03 — Core / Infra, Layer 3d):
  Layer 1:  query            ──► query.columnar,
                                 base.{errors,context,resources}, memory,
                                 kernels, kernels.stats,
                                 collections.{bitset,hash},
                                 codec, codec.schema,
                                 flow,
                                 vlib:{math,os,sync.stdatomic}
  Layer 0:  query.columnar   ──► base.{errors,resources}, memory,
                                 kernels.bytes,
                                 collections.{bitset,hash},
                                 codec.schema,
                                 vlib:{math,sync.stdatomic}

Direct external runtime dependencies declared in v.mod (zero cycles):
  radoxv/flow        (v0.1.0) ──► base, memory, kernels, collections, tasks, storage (transitive codec)
  radoxv/codec       (v0.1.1) ──► base, memory, kernels
  radoxv/collections (v0.1.1) ──► base, memory
  radoxv/kernels     (v0.2.0) ──► base, memory
  radoxv/memory      (v0.1.0) ──► base
  radoxv/base        (v0.2.2) ──► vlib only
```

> **Note on transitive dependencies (`tasks`, `storage`):** `query` production
> code does not import `tasks` or `storage` directly. Because `radoxv/flow`
> imports `radoxv/tasks` and `radoxv/storage`, `.github/workflows/ci.yml`
> installs all 8 pinned Phase-01..03 repos in `v_deps`, while `v.mod` declares
> only `query`'s 6 direct external runtime dependencies.

### Runtime vs Dev Import Separation

| Relation kind | Modules / artifacts | Enters runtime DAG? |
|---|---|---|
| `runtime_import` | Edges shown above (`query`, `query.columnar`, `base.*`, `memory`, `kernels*`, `collections.{bitset,hash}`, `codec*`, `flow`, audited `vlib`) | Yes |
| `test_import` | `*_test.v` and `*_laws_test.v` across root and `columnar/` | No (test build only) |
| `tool` | `tools/*.py`, `vlint`, `drift`, `tools/drift/bridges/drift_v` | No |
| `provider` | Future external engine adapters (e.g., DuckDB C-API provider plugging into `ExternalEngineRef`) | External repo only |

## 3. Disjoint Local Error Code Ranges

Across the V6 stack (`base` `1000..8999`, `memory` `10000..10999`,
`collections`/`kernels` `20000..21199`, `codec`/`tasks` `30000..30999`,
`storage` `40000..40599`, `flow` `50000..50299`, `tensor` `60000..60199`,
`state` `70000..70999`), `radoxv/query` reserves `72000..72199` (100 codes per
module within `72000..72999`), always paired with canonical `base.errors.Code`
categories via `errors.new_literal(...)`:

| Module | Range | Spec |
| --- | --- | --- |
| `query` | `72000..72099` | [docs/modules/query.md](modules/query.md) |
| `query.columnar` | `72100..72199` | [docs/modules/columnar.md](modules/columnar.md) |

## 4. Key Architectural Decisions

### A. Progressive Dogfooding of Published Lower Layers
- **`codec.schema.Schema`** is the sole schema descriptor of `columnar.Batch`
  (canonical ascending `FieldSpec.id` ordering, SHA-256 schema fingerprinting,
  `.required`/`.optional` nullability).
- **`memory.AlignedBuffer`** (64-byte alignment) backs every column data buffer,
  string offset array, and LSB validity bitmap for zero-copy Arrow C Data
  Interface export.
- **`collections.bitset.BitSet`** powers selection bitmap algebra and validity
  mask extraction; **`collections.hash.HashMap`** (keyed SipHash-2-4) powers
  dictionary deduplication, hash aggregation, and hash joins against
  adversarial hash-flooding inputs.
- **`kernels.stats.Moments`** powers parallel-mergeable `AVG` and `VARIANCE`
  aggregates; **`kernels.bytes.validate_utf8`** enforces UTF-8 on string
  columns.
- **`codec` CRC32C framing** backs controlled batch spill partitions;
  **`base.resources.Budget`** tracks operator memory ceilings;
  **`base.context.Context`** drives cooperative cancellation; **`flow.Channel`**
  and **`flow.SourceRef`** integrate vectorized queries with bounded streaming
  pipelines.

### B. Arena-Backed `ExprBuilder` & Zero-Leak Flat AST
Under `-gc none`, nested expression construction (`and(gt(col('a'), 1), lt(...))`)
would leak intermediate allocations if every leaf allocated an independent heap
tree. `ExprBuilder` allocates nodes in a bounded flat arena and returns
zero-heap `ExprId` handles, producing a flat immutable `Expr` whose `destroy()`
frees all buffers in one loop with zero recursion.

### C. Separated Optimizer with Explicit Soundness Barriers
Logical optimization (`query.optimize(&plan, cfg)`) is strictly separated from
plan construction and execution, preserving the original `Plan` intact so
metamorphic equivalence (`execute(plan) == execute(optimize(plan))`) can be
verified directly. Pushdown rules enforce strict relational barriers across
outer joins, `Limit`, `Aggregate` (`HAVING`), and error-inducing expressions.

### D. Arrow C Data Interface & External Engine Boundary
Rather than bundling a heavy external C++ SQL engine inside a Phase-03 core
library, `query.columnar` implements the standard Apache Arrow C Data Interface
(`ArrowSchema`/`ArrowArray`) with ref-counted zero-copy export and validated
import, and `query.ExternalEngineRef` provides a zero-boxing Arrow execution
hook so an external DuckDB (or Arrow Flight/DataFusion) provider can execute
pushed plans with zero core coupling.
