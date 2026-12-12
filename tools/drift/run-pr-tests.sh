#!/usr/bin/env bash
# Candidate upstream hook. Runner must install pinned V and DRIFT first.
set -euo pipefail
export V_C_ERROR_BUG_REPORT_DISABLED=1
cd "$(dirname "$0")/../.."
: "${DRIFT_EVENTS_DIR:?trusted runner must set events directory}"
: "${DRIFT_RESOLVED:?trusted runner must export resolved views}"
sha256sum -c --quiet tools/drift/bridges/drift_v/PROVENANCE.sha256
make vmod-shim
if [[ -n "${DRIFT_MUTANTS:-}${DRIFT_MUTATION_EVENTS:-}" ]]; then
    : "${DRIFT_MUTANTS:?trusted runner must provide the mutant plan}"
    : "${DRIFT_MUTATION_EVENTS:?trusted runner must set mutation events directory}"
fi
export DRIFT_EVENTS="$DRIFT_EVENTS_DIR"
VJOBS=1 VMODULES="$PWD/.build/vmodules:$(dirname "$PWD"):$HOME/.vmodules:$PWD/tools/drift/bridges" \
    v -W -gc none test tools/drift/tests
