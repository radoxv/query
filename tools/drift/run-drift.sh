#!/usr/bin/env bash
set -euo pipefail
export V_C_ERROR_BUG_REPORT_DISABLED=1
cd "$(dirname "$0")/../.."
phase=${1:-pilot}
[[ $# -le 1 && ( "$phase" == pilot || "$phase" == release ) ]] || { echo "Usage: $0 [pilot|release]" >&2; exit 2; }
rev=$(cat tools/drift/revision)
sha256sum -c --quiet tools/drift/bridges/drift_v/PROVENANCE.sha256
cli=$(python3 tools/verify_drift.py)
test -d .drift/contracts
test -n "$(find .drift/contracts -maxdepth 1 -type f -name 'query-*.toml' -print -quit)"
test -d tools/drift/tests
make vmod-shim
mkdir -p .drift-work
work="$PWD/.drift-work/run.$(date -u +%Y%m%dT%H%M%SZ).$$"
(umask 077; mkdir "$work")
export DRIFT_CLI="$cli"
export DRIFT_RESOLVED="$work/resolved" DRIFT_EVENTS="$work/events"
export DRIFT_MUTANTS="$work/mutants.json" DRIFT_MUTATION_EVENTS="$work/mut-events"
mkdir -p "$DRIFT_RESOLVED" "$DRIFT_EVENTS" "$DRIFT_MUTATION_EVENTS"
trap 'rc=$?; printf "%s\n" "$rc" > "$work/exit-code.txt"; echo "Evidence retained: $work (exit $rc)"' EXIT
exec > >(tee "$work/runner.log") 2>&1
printf '%s\n' "$phase" > "$work/phase.txt"
printf '%s\n' "$rev" > "$work/drift-source.txt"
git rev-parse HEAD > "$work/project-revision.txt" 2>/dev/null || echo uncommitted > "$work/project-revision.txt"
v version > "$work/v-version.txt"
"$cli" check .drift
"$cli" show .drift/contracts --as json --out "$DRIFT_RESOLVED" >/dev/null
"$cli" mutants .drift/contracts --out "$DRIFT_MUTANTS" >/dev/null
VJOBS=1 VMODULES="$PWD/.build/vmodules:$(dirname "$PWD"):$HOME/.vmodules:$PWD/tools/drift/bridges" \
    v -W -gc none test tools/drift/tests
test -n "$(find "$DRIFT_EVENTS" -type f -name '*.jsonl' -print -quit)"
gate=(gate .drift/contracts --events "$DRIFT_EVENTS"
      --mutants "$DRIFT_MUTANTS" --mutation-events "$DRIFT_MUTATION_EVENTS" --explain)
if [[ "$phase" == release ]]; then gate+=(--phase release); fi
"$cli" "${gate[@]}"
