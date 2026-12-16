#!/usr/bin/env bash
# Run one saved SQL file against QuestDB's HTTP API and print the JSON response.
# Usage: scripts/run_sql.sh FILE.sql [NAME=value ...]
#   Each NAME=value replaces {{NAME}} in the SQL, e.g.
#   scripts/run_sql.sh sql/02_copy_trades.sql FILE=2026-11-24-btc/trades.csv
# QDB_URL defaults to http://127.0.0.1:9000.
set -euo pipefail
file="${1:?usage: run_sql.sh FILE.sql [NAME=value ...]}"
shift
url="${QDB_URL:-http://127.0.0.1:9000}"
# Drop full-line comments.
query="$(grep -v '^[[:space:]]*--' "$file")"
for pair in "$@"; do
  name="${pair%%=*}"
  value="${pair#*=}"
  query="${query//\{\{$name\}\}/$value}"
done
if [[ "$query" == *"{{"* ]]; then
  echo "run_sql.sh: unfilled placeholder in $file" >&2
  exit 2
fi
curl -sS -G "$url/exec" --data-urlencode "query=$query"
echo
