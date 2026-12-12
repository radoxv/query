# DRIFT Tooling & Bridge (`radoxv/query`)

- `.drift/config.toml`, `.drift/profiles/query-api@1.toml`, and `.drift/contracts/query-*.toml` define the authoritative behavioural contracts (3 contracts / 30 cases).
- `tools/drift/bridges/drift_v/` contains the vendored DRIFT V bridge verified by `tools/drift/bridges/drift_v/PROVENANCE.sha256`.
- `tools/drift/tests/` executes real SUT scenarios under `-W -gc none` using qualified imports (`import query`, `import query.columnar`) and emits fresh observation and mutation events.
- Do not self-approve contracts or fabricate evidence. Only the repository owner runs `drift approve`.
