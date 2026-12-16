# query

[![CI](https://img.shields.io/github/actions/workflow/status/radoxv/query/ci.yml?branch=main&label=CI&style=flat-square)](https://github.com/radoxv/query/actions/workflows/ci.yml)
![V 0.5.3](https://img.shields.io/badge/V-0.5.3-5D87BF?style=flat-square)
[![License: MIT](https://img.shields.io/badge/license-MIT-455A64?style=flat-square)](LICENSE)
[![Sponsor](https://img.shields.io/badge/sponsor-rad--ox-EA4AAA?style=flat-square&logo=githubsponsors)](https://github.com/sponsors/rad-ox)

Columnar batches and vectorized query execution for V: 64-byte-aligned columns
over `codec.schema.Schema`, Arrow C Data Interface interop, Kleene 3-valued
expressions, logical optimization, hash joins/aggregations, CRC32C spill, and
`flow.Channel` streaming bridges.

- **Shared aligned storage:** finalized `Batch` buffers are atomically refcounted so `slice()`, `project()`, and Arrow exports share memory without copying.
- **Explicit semantics:** `NULL`, `0`, `""`, and `NaN` stay distinct; NaN handling, overflow, join null-matching, and spill policies are passed in.
- **GC and `-gc none`:** owning types release buffers and scratch files via `destroy()`/`close()`/`release()`; Linux CI runs ASan/LSan/UBSan and TSan.

## Installation

Add `query` and its direct dependencies to your `v.mod` (exact tested refs including transitive `tasks`/`storage` live in [`.github/workflows/ci.yml`](.github/workflows/ci.yml)):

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

For verified multi-module installation from pinned release tarballs, see the
[organization distribution guide](https://github.com/radoxv/.github/blob/main/README.md#ecosystem-bill-of-materials-bom-and-clean-room-smoke-test)
([`ecosystem/versions.json`](https://github.com/radoxv/.github/blob/main/ecosystem/versions.json)
and [`tools/bootstrap_vmodules.py`](https://github.com/radoxv/.github/blob/main/tools/bootstrap_vmodules.py)).

## Quick Start

Build a columnar `Batch`, filter nullable floats with Kleene 3-valued logic,
optimize the plan, and collect the matching rows:

```v
module main

import base.context as bctx
import base.errors
import codec.schema
import collections.hash
import query
import query.columnar

fn run() ! {
	mut s := schema.new_schema('readings', schema.SchemaVersion{ major: 1 }, [
		schema.FieldSpec{ id: 1, name: 'sensor', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 2, name: 'temp', kind: .f64_t, requirement: .optional },
	], schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })!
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
		semantics:      query.PlanSemantics{ nan_policy: .ieee_754, overflow_policy: .checked_error }
	})!
	defer {
		plan.destroy()
	}
	plan.filter(&pred)!

	mut opt := query.optimize(&plan, query.OptimizerConfig{
		mode:               .enabled
		predicate_pushdown: true
		filter_fusion:      true
	})!
	defer {
		opt.destroy()
	}
	mut ctx := bctx.background()
	mut res := opt.collect(mut ctx, query.ExecConfig{
		batch_size:          4
		memory_budget_bytes: 1 << 20
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
	})!
	defer {
		res.destroy()
	}
	val, ok := res.column[f64]('temp')!.at(0)!
	assert res.row_count() == 1 && ok && val == 24.5
}

fn main() {
	run() or {
		errors.destroy_error(err)
		eprintln('query quick start failed')
		exit(1)
	}
}
```

See [`examples/basic/main.v`](examples/basic/main.v) for a full tour across
`query.columnar` and `query` (verified leak-free under `-gc none` with `make lsan`).

## Modules

| Module | Import | Summary |
| :--- | :--- | :--- |
| [Columnar](docs/modules/columnar.md) | `import query.columnar` | 64-byte-aligned `Column[T]`/`BoolColumn`/`StringColumn`/`BytesColumn`, `Batch`, `Selection`, `compact_mask`, dictionary-coded predicates/compaction/remap (`StringDictionary`/`IntDictionary`/`DictRemap`), Arrow C Data Interface with `radoxv.field_id.v1` metadata |
| [Query](docs/modules/query.md) | `import query` | Kleene 3-valued `Expr`/`ExprBuilder`, word-granular `[]u64` filter bitmasks & late materialization, `Plan`, `Optimizer` (incl. opt-in stable Top-N), `BatchCursor`, lazy `PullCursor`/`SourceRef`, external k-way merge sort, direct-addressed integer & SipHash aggregation, Bloom-filtered & adaptive radix spill joins, CRC32C spill, `flow` bridge, `ExternalEngineRef` |
| [Arrow Stream](docs/modules/arrowstream.md) | `import query.arrowstream` | Apache Arrow C Stream Interface (`ArrowArrayStream`) export/import over `PullCursor`, `SourceRef`, and `Batch` with independent ref-counted array lifetimes |

## Scope & Limits

- **Arrow zero-copy:** `.zero_copy_adopt` applies only to trusted in-process buffers that pass ABI, alignment, and release-callback checks; untrusted payloads should use CRC32C-framed `decode_batch_frame`.
- **Memory & spill:** `memory_budget_bytes` tracks allocations in-process via `base.resources.Budget` (not OS cgroups), and spill files are ephemeral CRC32C scratch partitions, not durable storage.
- **No bundled C engine:** core `query` contains no embedded database engine (such as DuckDB); external engines connect through `ExternalEngineRef`.

## Documentation

- [Architecture & Import DAG](docs/architecture.md) · [API Design](docs/api-design.md)
- [Ownership, Lifetime, Concurrency & Spill](docs/ownership-lifetime.md) · [Mathematical Laws](docs/laws.md)
- [Behaviour Contracts (DRIFT)](docs/contract.md) · [Testing](docs/testing.md) · [Governance](docs/governance.md) · [Evidence](docs/evidence.md) · [Release Checklist](docs/release.md)

## Verification & Development

Pins live in [`.v-version`](.v-version), [`tools/v-commit`](tools/v-commit),
[`vlint.toml`](vlint.toml), [`tools/drift/cli-version`](tools/drift/cli-version),
and [`.github/workflows/ci.yml`](.github/workflows/ci.yml) (4 contracts / 43
cases). Install dependencies in `~/.vmodules` or as sibling checkouts.

```sh
V_C_ERROR_BUG_REPORT_DISABLED=1 make check     # local verification gate (excludes TSan)
V_C_ERROR_BUG_REPORT_DISABLED=1 make check-ci  # Linux CI parity (runs make check && make tsan)
make tsan                                      # ThreadSanitizer suite (also enabled in CI)
make package                                   # reproducible source archive and SHA256SUMS in .build/dist
```

<details>
<summary>Individual verification targets</summary>

`make check-imports`, `make check-docs`, `make ext-probe`, `make fmt`, `make vet`, `make test`, `make lsan`, `make tsan`, `make check-ci`, `make lint`, `make drift-check`, `make drift-gate`, and `make bridge-provenance`.

</details>

Shared CI in [`radoxv/.github`](https://github.com/radoxv/.github) runs docs
checks, native Linux/Windows tests, Linux ASan/LSan/UBSan and TSan checks,
`vlint`, and DRIFT schema validation. The mutation-backed DRIFT gate runs
locally and on protected releases.

## Community & Support

- [Contributing](https://github.com/radoxv/.github/blob/main/CONTRIBUTING.md) · [Code of Conduct](https://github.com/radoxv/.github/blob/main/CODE_OF_CONDUCT.md)
- [Support](https://github.com/radoxv/.github/blob/main/SUPPORT.md) · [Security reporting](.github/SECURITY.md) · [Changelog](CHANGELOG.md)
- Sponsor development on GitHub Sponsors: [rad-ox](https://github.com/sponsors/rad-ox)

## License

MIT — see [`LICENSE`](LICENSE).
