#!/usr/bin/env bash
# Capture the small examples the article shows, after a run has finished. Nothing here is timed.
# Loads the first day on its own (default table definition, native format) into a new QuestDB and records:
#   csv-head.txt     the header and first five rows of the joined CSV
#   bars.txt         three one-minute bars of S0001 from QuestDB and from the CSV
#   tie.txt          S0001 trades that share a timestamp and are stored out of trade-ID order, and what ASOF JOIN returns
#   timeout.txt      the error QuestDB returns when a query passes the query timeout (set to 1 second here)
# Usage, on the instance:  sudo bash aws/capture_examples.sh RUN_NAME DAYS
set -uo pipefail
run="${1:?RUN_NAME}"; days="${2:?DAYS}"
proj=/mnt/bench/tickbench; data="/mnt/bench/data-$run"; out="$proj/results/$run/examples"
cd "$proj"; mkdir -p "$out"
day="$(ls "$data" | grep '^daily-' | sort | head -1)"; csv="$data/$day/trades.csv"
url=http://127.0.0.1:9000
q(){ curl -sS -G "$url/exec" --data-urlencode "query=$1"; echo; }

head -6 "$data/d$days/trades.csv" > "$out/csv-head.txt"

export QDB_IMPORT="$data" QDB_ENV="-e QDB_QUERY_TIMEOUT=30m" QDB_CREATE_SQL=10_create_table.sql
bash scripts/fresh_qdb.sh trades
want=$(( $(wc -l < "$csv") - 1 ))
q "COPY trades FROM '$day/trades.csv' WITH HEADER true TIMESTAMP 'ts' FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUZ' PARTITION BY DAY ON ERROR ABORT;" > /dev/null
for _ in $(seq 1 360); do
  got="$(q "SELECT count() FROM trades" | python3 -c 'import json,sys; print(json.load(sys.stdin)["dataset"][0][0])' 2>/dev/null || echo 0)"
  [ "$got" = "$want" ] && break; sleep 5
done
echo "loaded $got of $want rows of $day"

{
  echo "# QuestDB: first three one-minute bars of S0001"
  q "SELECT ts, symbol, first(price) AS open, max(price) AS high, min(price) AS low, last(price) AS close FROM trades WHERE symbol = 'S0001' SAMPLE BY 1m ALIGN TO CALENDAR LIMIT 3"
  echo "# The same three bars from the CSV (open and close by timestamp, then trade ID)"
  awk -F, 'substr($1, 12, 5) >= "14:33" { exit } $2 == "S0001"' "$csv" | python3 -c '
import sys
bars = {}
for line in sys.stdin:
    ts, _, tid, price, _, _ = line.rstrip().split(",")
    bars.setdefault(ts[:16], []).append((ts, int(tid), int(price)))
for minute in sorted(bars)[:3]:
    r = sorted(bars[minute]); p = [x[2] for x in r]
    print(minute + ":00.000000Z", "S0001", r[0][2], max(p), min(p), r[-1][2])
'
} > "$out/bars.txt"

curl -sS -G "$url/exp" --data-urlencode "query=SELECT ts, trade_id, price FROM trades WHERE symbol = 'S0001'" > /mnt/bench/s0001-stored.csv
tie_ts="$(python3 - /mnt/bench/s0001-stored.csv "$out/tie.txt" <<'PY'
import csv, sys
rows = list(csv.reader(open(sys.argv[1])))[1:]
places = [i for i in range(1, len(rows)) if rows[i][0] == rows[i - 1][0] and int(rows[i][1]) < int(rows[i - 1][1])]
with open(sys.argv[2], "w") as f:
    f.write(f"# {len(rows)} stored S0001 trades; places where equal timestamps are stored out of trade-ID order: {len(places)}\n")
    if places:
        ts = rows[places[0]][0]
        f.write("# stored order of the S0001 trades at the first such timestamp (ts, trade_id, price)\n")
        for r in rows:
            if r[0] == ts:
                f.write(",".join(r) + "\n")
if places:
    print(rows[places[0]][0].strip('"'))
PY
)"
if [ -n "$tie_ts" ]; then
  {
    echo "# what ASOF JOIN returns for the first trade of another symbol that matches that timestamp"
    q "SELECT * FROM (SELECT a.ts AS ts, a.symbol AS symbol, b.ts AS s0001_ts, b.trade_id AS s0001_trade_id, b.price AS s0001_price FROM (SELECT ts, symbol FROM trades WHERE symbol <> 'S0001') a ASOF JOIN (SELECT ts, trade_id, price FROM trades WHERE symbol = 'S0001') b) WHERE s0001_ts = '$tie_ts' LIMIT 1"
  } >> "$out/tie.txt"
fi
rm -f /mnt/bench/s0001-stored.csv

# Same volume, new container with a 1-second query timeout, to record the error text.
docker rm -f questdb >/dev/null
docker run -d --name questdb --network tickbench -p 127.0.0.1:9000:9000 -v qdb-data:/var/lib/questdb -v "$data:/import:ro" \
  -e QDB_CAIRO_SQL_COPY_ROOT=/import -e QDB_QUERY_TIMEOUT=1s \
  questdb/questdb:10.2.0@sha256:bbf5b3cb0dfb08ad667a008dbcc48794bf942d18d1ad832cb6ecb7ff87314694 >/dev/null
for _ in $(seq 1 60); do curl -fsS -G "$url/exec" --data-urlencode "query=SELECT 1" >/dev/null 2>&1 && break; sleep 1; done
{
  echo "# QDB_QUERY_TIMEOUT=1s; the query is the per-symbol check over one day"
  q "SELECT symbol, count(), min(trade_id), max(trade_id), sum(qty) FROM trades ORDER BY symbol"
} > "$out/timeout.txt"
docker rm -f questdb >/dev/null; docker volume rm qdb-data >/dev/null
tar -czf "/mnt/bench/$run.tar.gz" -C "$proj/results" "$run"
echo "examples in $out; archive repacked"
