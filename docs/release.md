# Release Checklist — `radoxv/query`

1. Pin V compiler baseline (`.v-version`, `tools/v-commit`), runtime
   dependencies (`.github/workflows/ci.yml`), static lint schema
   (`vlint.toml`), and DRIFT revision (`tools/drift/cli-version`,
   `tools/drift/revision`).
2. Run `V_C_ERROR_BUG_REPORT_DISABLED=1 make check` locally and verify CI green
   on Linux and Windows (`v-library-ci.yml`).
3. Ensure owner review and explicit `drift approve` on `.drift/config.toml` and
   all `.drift/contracts/query-*.toml` contracts; never self-approve.
4. Run a pre-push test-adequacy pass ([Countergreen](https://github.com/rad-ox/countergreen))
   and verify final completion/release claims against current HEAD evidence with
   [Assertide](https://github.com/rad-ox/assertide).
5. Build reproducible release archives with `make package` (`tools/package.sh`)
   and verify both inner and outer `SHA256SUMS` manifests.
6. Harden repository settings and rulesets via
   `tools/harden-github-repo.sh --repo radoxv/query --ci-check "ci / ci-gate" --topics "vlang,library,gc-none,query,columnar,analytics" --discussions`
   before publishing the annotated release tag and GitHub Release.
