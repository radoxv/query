# Governance — `radoxv/query`

- **Owner-controlled DRIFT approvals:** `.drift/config.toml` and all `.drift/contracts/*.toml` contracts require explicit repository-owner review and sealing via `drift approve`. Automation and agents never self-approve contracts or modify trust roots.
- **Pinned toolchain & trust roots:** `.v-version`, `tools/v-commit`, `tools/drift/cli-version`, `tools/drift/revision`, `tools/drift/bridges/drift_v/PROVENANCE.sha256`, and workflow definitions under `.github/workflows/` are owner-governed pins and must only be updated with explicit owner consent.
- **Repository hardening:** Branch protection, required status checks, signed tag rulesets, secret scanning, and push protection are managed via `tools/harden-github-repo.sh`.
- **Security disclosures:** Report vulnerabilities privately according to [`.github/SECURITY.md`](../.github/SECURITY.md).
