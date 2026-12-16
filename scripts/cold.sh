#!/usr/bin/env bash
# Make the next query a cold run: restart the QuestDB container (empties its in-process caches) and drop the
# Docker VM's page cache (needs a privileged helper container). Waits until QuestDB answers again.
# Usage: [QDB_NAME=questdb QDB_PORT=9000] bash scripts/cold.sh
set -euo pipefail
name="${QDB_NAME:-questdb}"; port="${QDB_PORT:-9000}"
docker restart "$name" >/dev/null
docker run --rm --privileged python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 \
  sh -c 'sync; echo 3 > /proc/sys/vm/drop_caches'
for _ in $(seq 1 120); do curl -fsS -G "http://127.0.0.1:$port/exec" --data-urlencode "query=SELECT 1" >/dev/null 2>&1 && exit 0; sleep 0.5; done
echo "cold.sh: QuestDB did not come back" >&2; exit 1
