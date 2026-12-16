#!/usr/bin/env bash
# Run a harness script inside tickbench-client:1 without a QuestDB container (for work on the input files only).
# Mounts: /scripts (ro), /import = the volume in QDB_IMPORT (ro), /results.
# Usage: QDB_IMPORT=tickbench-sim bash scripts/client_nodb.sh SCRIPT.py [args...]
set -euo pipefail
export MSYS_NO_PATHCONV=1
root="$(cd "$(dirname "$0")/.." && (pwd -W 2>/dev/null || pwd))"
script="$1"; shift
exec docker run --rm -v "$root/scripts:/scripts:ro" -v "${QDB_IMPORT:?QDB_IMPORT}:/import:ro" -v "$root/results:/results" \
  tickbench-client:1 python -I "/scripts/$script" "$@"
