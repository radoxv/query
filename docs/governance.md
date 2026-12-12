# DRIFT Governance — Owner Activation (`radoxv/query`)

Pinned upstream: https://github.com/rad-ox/drift/tree/2d527eae15e500cf60a4269af2bfd74d0adc1a34.
Schema `0.3`; CLI version pinned in `tools/drift/cli-version`.

1. Review `.drift/config.toml`, `.drift/profiles/query-api@1.toml`, and the 3
   contracts in `.drift/contracts/query-*.toml` (`query-columnar`,
   `query-plan`, `query-exec`).
2. Run `make drift-check` and `make drift-gate` locally to inspect fresh
   verification and mutant-killing evidence.
3. Only the repository owner runs `drift approve` to seal `.drift/config.toml`
   and `.drift/contracts/query-*.toml`. Never self-approve contracts on the
   owner's behalf.
4. Keep `tools/drift/bridges/drift_v/PROVENANCE.sha256`, `tools/drift/cli-version`,
   `tools/drift/revision`, `tools/v-commit`, `tools/verify_drift.py`, and
   `tools/test.py` within the owner-reviewed perimeter.
5. For release qualification, run `bash tools/drift/run-drift.sh release` after
   owner authentication of `tools/drift/cli.sha256`. Missing evidence is a
   blocker, never a waiver.
