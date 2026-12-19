# Evidence & Reproducibility — `radoxv/query`

## Local & CI Evidence

- `tools/drift/run-drift.sh` allocates a fresh `.drift-work/run.*` directory per invocation with resolved contract views, observation shards, toolchain metadata, commit SHA, and exit status.
- Never mix or reuse stale shards across commits or fabricate observations.
- Verify vendored bridge integrity via `make bridge-provenance` (`sha256sum -c tools/drift/bridges/drift_v/PROVENANCE.sha256`).
- Run the repository verification targets (`make check` or individual `make` gates) and attach the current HEAD output to PRs and release handoffs.

## Claim Integrity

- Passing checks prove only the exercised cases, fixtures, and platforms; missing evidence is a blocker, not a waiver.
- Release closeout and scoped completion claims should be verified against current HEAD Git, CI, and DRIFT receipts (for example with [Assertide](https://github.com/rad-ox/assertide), which carries no approval authority).
