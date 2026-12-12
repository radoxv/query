# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.1.x` | Yes |

## Reporting a Vulnerability

Do not disclose vulnerabilities in public issues, discussions, or pull requests.
Use one of these private channels:

1. [GitHub Private Vulnerability Reporting](https://github.com/radoxv/query/security/advisories/new).
2. Email `rad-ox@users.noreply.github.com` with `[SECURITY] query` in the subject.

Include the affected version, OS and architecture, V version (`v version`),
a minimal reproduction, and the impact and conditions needed to trigger it.
Sanitize batch dumps and spill files before sharing.

## Security Model and Verification

- **Minimal acyclic dependencies.** Both modules (`query`, `query.columnar`)
  depend directly ONLY on `radoxv/base`, `radoxv/memory`, `radoxv/kernels`,
  `radoxv/collections`, `radoxv/codec`, `radoxv/flow`, and audited V 0.5.3
  `vlib`, enforced by `python3 tools/check_imports.py`. Network transport and
  bundled C database engines are excluded from this repository.
- **Fail-closed defaults and policy separation.** Zero values (`Struct{}`,
  `.unset`), ragged batches, invalid UTF-8, rejected NaN/Inf, out-of-range
  dictionary codes, invalid Arrow C Data Interface structs, type mismatches,
  integer overflow, division by zero, memory budget exhaustion, and corrupt
  CRC32C spill frames fail closed.
- **Integrity vs cryptographic authentication.** Controlled spill frames inherit
  Castagnoli CRC32C framing from `codec`; CRC32C detects accidental corruption
  and truncation, not an active attacker with write access to spill directories.
- **Manual-memory safety.** `make lsan` compiles and runs every module test
  suite and example under `-gc none` with ASan, LSan, and UBSan (`0` leaks),
  and `vlint` enforces the schema v2 policy in [`vlint.toml`](../vlint.toml).
- **Offline verification.** The Makefile exports
  `V_C_ERROR_BUG_REPORT_DISABLED=1` so V compiler checks do not send compile
  snippets externally. `make bridge-provenance` checks the vendored MIT DRIFT V
  bridge against `tools/drift/bridges/drift_v/PROVENANCE.sha256`.

See the [release checklist](../docs/release.md) and
[governance guide](../docs/governance.md) for repository controls.
