# query

[![CI](https://github.com/radoxv/query/actions/workflows/ci.yml/badge.svg)](https://github.com/radoxv/query/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
![V 0.5.3](https://img.shields.io/badge/V-0.5.3-5d87bf.svg)
[![GitHub Sponsors](https://img.shields.io/badge/Sponsor-rad--ox-ea4aaa?logo=githubsponsors)](https://github.com/sponsors/rad-ox)

Explicit-lifetime columnar storage and vectorized query primitives for **V**:
64-byte-aligned typed columns and equal-length record batches over
`codec.schema.Schema`, Arrow C Data Interface zero-copy interoperability,
selection vectors with order-preserving compaction, dictionary encoding,
Kleene 3-valued expressions, a separated logical query optimizer, bounded-batch
vectorized execution, associative hash aggregation, multi-kind hash joins,
controlled CRC32C spill, `flow.Channel` streaming bridges, and a zero-boxing
external Arrow engine adapter boundary.

- **Explicit lifecycle (`-gc none` & default GC):** owning types (`Batch`,
  `BatchBuilder`, `Column[T]`, `BoolColumn`, `StringColumn`, `BytesColumn`,
  `Selection`, `StringDictionary`, `IntDictionary`, `ArrowBatchExport`, `Expr`,
  `ExprBuilder`, `Plan`, `BatchCursor`, `AggState`, `SpillStore`) release heap
  memory and temporary spill files idempotently via `destroy()` / `close()` /
  `release()`. Finalized `Batch` buffers use atomic refcounts so `slice()`,
  `project()`, and `export_arrow_batch()` share aligned storage safely with
  zero data copies.
- **Mechanism separated from policy:** `NaNPolicy`, `OrderPolicy`,
  `ArrowImportPolicy`, `NaNComparePolicy`, `OverflowPolicy`, `SortDirection`,
  `NullOrder`, `JoinKind`, `NullMatchPolicy`, `SpillPolicy`, `OptimizerMode`,
  `AggKind`, and `EngineTrustPolicy` are always supplied explicitly. Zero
  values and `.unset` enums fail closed.
- **Honest guarantee boundaries:**
  - `NULL`, `0`, `""`, and `NaN` are strictly distinct across all columnar and
    expression boundaries.
  - Zero-copy Arrow C Data Interface export and `.zero_copy_adopt` import are
    claimed **only** when trusted in-process allocations satisfy ABI,
    natural-element alignment, buffer-count, offset, and release-callback
    invariants (untrusted wire payloads use CRC32C-framed
    `decode_batch_frame`).
  - `ExecConfig.memory_budget_bytes` enforces application-level accounting via
    `base.resources.Budget` (not OS cgroup or RSS isolation). Spill files under
    `.spill_to_dir` are CRC32C-checked ephemeral scratch partitions, not
    durable crash-recoverable storage.
  - Core `radoxv/query` bundles **no** external C database binary (such as
    DuckDB); external engines integrate cleanly through `ExternalEngineRef`
    over the Arrow C Data Interface.
- **Minimal acyclic DAG:** direct runtime dependencies are exclusively
  [`radoxv/base`](https://github.com/radoxv/base),
  [`radoxv/memory`](https://github.com/radoxv/memory),
  [`radoxv/kernels`](https://github.com/radoxv/kernels),
  [`radoxv/collections`](https://github.com/radoxv/collections),
  [`radoxv/codec`](https://github.com/radoxv/codec), and
  [`radoxv/flow`](https://github.com/radoxv/flow) (plus transitive lower-layer
  pins in [`.github/workflows/ci.yml`](.github/workflows/ci.yml)).

## Installation

Add `query` and its runtime dependencies to your `v.mod`:

```v
Module {
	name: 'my_app'
	version: '0.1.0'
	dependencies: [
		'https://github.com/radoxv/query',
		'https://github.com/radoxv/base',
		'https://github.com/radoxv/memory',
		'https://github.com/radoxv/kernels',
		'https://github.com/radoxv/collections',
		'https://github.com/radoxv/codec',
		'https://github.com/radoxv/flow',
	]
}
```

## Quick Start

Build an equal-length columnar `Batch` with `codec.schema.Schema`, filter with
Kleene 3-valued null semantics, run the separated optimizer, and collect
bounded results under `-gc none`.

```v
module main

import base.context as bctx
import base.errors
import codec.schema
import collections.hash
import query
import query.columnar

fn run() ! {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'sensor'
			kind:        .i64_t
			requirement: .required
		},
		schema.FieldSpec{
			id:          2
			name:        'temp'
			kind:        .f64_t
			requirement: .optional
		},
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('readings', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{
		max_fields:     8
		max_name_bytes: 32
	})!
	defer {
		s.destroy()
	}

	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:   8
		nan_policy: .allow_nan
	})!
	defer {
		bb.destroy()
	}
	bb.append_i64(0, 1)!
	bb.append_f64(1, 24.5)!
	bb.append_i64(0, 2)!
	bb.append_null(1)!
	bb.append_i64(0, 3)!
	bb.append_f64(1, 18.0)!
	mut batch := bb.finish()!
	defer {
		batch.destroy()
	}

	mut pred := query.gt('temp', query.scalar_f64(20.0))!
	defer {
		pred.destroy()
	}
	mut plan := query.scan_batch(&batch, query.PlanConfig{
		max_nodes:      16
		max_expr_nodes: 32
		semantics:      query.PlanSemantics{
			nan_policy:      .ieee_754
			overflow_policy: .checked_error
		}
	})!
	defer {
		plan.destroy()
	}
	plan.filter(&pred)!
	proj_cols := ['sensor', 'temp']
	defer {
		unsafe { proj_cols.free() }
	}
	plan.project(proj_cols)!

	mut opt := query.optimize(&plan, query.OptimizerConfig{
		mode:                .enabled
		predicate_pushdown:  true
		projection_pushdown: true
		filter_fusion:       true
		constant_folding:    true
	})!
	defer {
		opt.destroy()
	}

	mut ctx := bctx.background()
	mut res := opt.collect(mut ctx, query.ExecConfig{
		batch_size:          4
		memory_budget_bytes: 1 << 20
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{
			k0: 0x0102030405060708
			k1: 0x090a0b0c0d0e0f10
		}
	})!
	defer {
		res.destroy()
	}
	assert res.row_count() == 1
	temps := res.column[f64]('temp')!
	val, ok := temps.at(0)!
	assert ok && val == 24.5
}

fn main() {
	run() or {
		errors.destroy_error(err)
		eprintln('query quick start failed')
		exit(1)
	}
}
```

See the [example entrypoint](examples/basic/main.v) exercising both
`query.columnar` and `query`.

## Modules

| Module | Import | V6 Surface | Use it for |
| --- | --- | --- | --- |
| [Columnar](docs/modules/columnar.md) | `import query.columnar` | `columnar` | 64-byte-aligned `Column[T]`/`BoolColumn`/`StringColumn`/`BytesColumn`, equal-length `Batch`, `Selection` compaction, `StringDictionary`/`IntDictionary`, and zero-copy Arrow C Data Interface export/import |
| [Query](docs/modules/query.md) | `import query` | `query` | Kleene 3-valued `Expr`/`ExprBuilder`, logical `Plan` with `explain()`, separated `Optimizer`, bounded-batch `BatchCursor`, associative `AggState`/hash aggregation, 6-kind hash join, CRC32C spill, `flow.Channel` bridge, and `ExternalEngineRef` |

## Documentation

- [Architecture and import DAG](docs/architecture.md) · [API design](docs/api-design.md)
- [Ownership, lifetime, concurrency, and spill](docs/ownership-lifetime.md) · [Mathematical laws](docs/laws.md)
- [DRIFT contracts](docs/contract.md) · [Testing](docs/testing.md) · [Governance](docs/governance.md) · [Evidence](docs/evidence.md)
- [Release checklist](docs/release.md)

## Verification & Development

Pinned toolchain baselines live in machine-readable files: compiler baseline in
[`.v-version`](.v-version) and [`tools/v-commit`](tools/v-commit), static
policy schema in [`vlint.toml`](vlint.toml), and DRIFT CLI/source pins in
[`tools/drift/cli-version`](tools/drift/cli-version) and
[`tools/drift/revision`](tools/drift/revision) (3 contracts / 30 cases).

Install the pinned runtime dependencies declared in
[`.github/workflows/ci.yml`](.github/workflows/ci.yml) into `~/.vmodules/` or
check them out as sibling directories (`base`, `memory`, `kernels`,
`collections`, `codec`, `tasks`, `storage`, `flow`).

```sh
make check   # imports, docs and Quick Start, external probe, fmt, vet, tests,
             # ASan/LSan/UBSan, lint, DRIFT with mutants, bridge provenance
make package # reproducible source archive and SHA256SUMS in .build/dist
```

[Organization CI](https://github.com/radoxv/.github) runs documentation checks,
native Linux and Windows tests, and Linux sanitizer, external-probe, and static
lint checks. The local DRIFT gate is separate from ordinary CI; see
[docs/governance.md](docs/governance.md) and [docs/evidence.md](docs/evidence.md).

## Community & Support

- [Contributing](https://github.com/radoxv/.github/blob/main/CONTRIBUTING.md) · [Code of Conduct](https://github.com/radoxv/.github/blob/main/CODE_OF_CONDUCT.md)
- [Support](https://github.com/radoxv/.github/blob/main/SUPPORT.md) · [Security reporting](.github/SECURITY.md) · [Changelog](CHANGELOG.md)
- Sponsor development on GitHub Sponsors: [rad-ox](https://github.com/sponsors/rad-ox)

Released under the [MIT License](LICENSE).
