#!/usr/bin/env bash
# Run a harness script inside tickbench-client:1 with the standard mounts:
#   /scripts (ro), /import = data/normalized or the volume in QDB_IMPORT (ro), /results, /qdbvol = the QuestDB volume (ro),
#   and the QuestDB container's PID namespace (to read the JVM's memory).
# Usage: [QDB_NAME=questdb QDB_VOLUME=qdb-data] bash scripts/client.sh SCRIPT.py [args...]
set -euo pipefail
export MSYS_NO_PATHCONV=1
name="${QDB_NAME:-questdb}"; volume="${QDB_VOLUME:-qdb-data}"
root="$(cd "$(dirname "$0")/.." && (pwd -W 2>/dev/null || pwd))"
script="$1"; shift
exec docker run --rm --network tickbench --pid "container:$name" \
  -v "$volume:/qdbvol:ro" -v "$root/scripts:/scripts:ro" -v "${QDB_IMPORT:-$root/data/normalized}:/import:ro" \
  -v "$root/results:/results" tickbench-client:1 python -I "/scripts/$script" --host "$name" "$@"
