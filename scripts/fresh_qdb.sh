#!/usr/bin/env bash
# Start a brand-new, empty QuestDB 10.2.0: new container, new named volume, nothing loaded.
# Usage: [QDB_NAME=questdb QDB_PORT=9000 QDB_VOLUME=qdb-data] bash scripts/fresh_qdb.sh [TABLE ...]
#   Each TABLE is created empty from sql/10_create_table.sql.
# The inputs are mounted read-only at /import (the COPY root): data/normalized, or the Docker volume named by
# QDB_IMPORT (e.g. tickbench-inputs, a copy inside the VM, so reads avoid the Windows 9p mount).
set -euo pipefail
export MSYS_NO_PATHCONV=1
name="${QDB_NAME:-questdb}"; port="${QDB_PORT:-9000}"; volume="${QDB_VOLUME:-qdb-data}"
export QDB_URL="http://127.0.0.1:$port"
root="$(cd "$(dirname "$0")/.." && (pwd -W 2>/dev/null || pwd))"
image="questdb/questdb:10.2.0@sha256:bbf5b3cb0dfb08ad667a008dbcc48794bf942d18d1ad832cb6ecb7ff87314694"
docker rm -f "$name" >/dev/null 2>&1 || true
docker volume rm "$volume" >/dev/null 2>&1 || true
docker network create tickbench >/dev/null 2>&1 || true
docker run -d --name "$name" --network tickbench -p "127.0.0.1:$port:9000" \
  -v "$volume:/var/lib/questdb" -v "${QDB_IMPORT:-$root/data/normalized}:/import:ro" \
  -e QDB_CAIRO_SQL_COPY_ROOT=/import ${QDB_ENV:-} "$image" >/dev/null
for _ in $(seq 1 60); do curl -fsS -G "$QDB_URL/exec" --data-urlencode "query=SELECT 1" >/dev/null 2>&1 && break; sleep 1; done
for t in "$@"; do bash "$(dirname "$0")/run_sql.sh" "$(dirname "$0")/../sql/${QDB_CREATE_SQL:-10_create_table.sql}" TABLE="$t" >/dev/null; done
echo "fresh $name on port $port, volume $volume, tables: ${*:-none}"
