#!/usr/bin/env bash
# Capture the small examples the article shows, after a version-3 run has finished. Nothing here is timed.
# Loads the basket symbols and S0001 for the basket day into a new QuestDB and records:
#   csv-head.txt   the header and first eight rows of the joined CSV
#   bars.txt       the first one-minute bars the basket query returns, and the first three of S0050
#   asof.txt       the as-of join's result
# Usage, on the instance:  sudo bash aws/capture_examples3.sh RUN_NAME DAYS BASKET_DAY
set -uo pipefail
run="${1:?RUN_NAME}"; days="${2:?DAYS}"; day="${3:?BASKET_DAY, e.g. 2026-11-16}"
proj=/mnt/bench/tickbench; data="/mnt/bench/data-$run"; out="$proj/results/$run/examples"; cap=/mnt/bench/cap3
cd "$proj"; mkdir -p "$out" "$cap/day"
next="$(date -u -d "$day + 1 day" +%F)"
names="$(seq 50 150 7400 | xargs printf "S%04d\n")"
alt="$(echo "$names" | paste -sd'|')"; inlist="$(echo "$names" | sed "s/.*/'&'/" | paste -sd,)"
url=http://127.0.0.1:9000
q(){ curl -sS -G "$url/exec" --data-urlencode "query=$1"; echo; }

head -9 "$data/d$days/trades.csv" > "$out/csv-head.txt"
{ head -1 "$data/d$days/trades.csv"; LC_ALL=C grep -E "^${day}T[^,]*,(S0001|$alt)," "$data/d$days/trades.csv"; } > "$cap/day/trades.csv"
want=$(( $(wc -l < "$cap/day/trades.csv") - 1 ))

export QDB_IMPORT="$cap" QDB_ENV="-e QDB_QUERY_TIMEOUT=30m" QDB_CREATE_SQL=13_create_table_exchange.sql
bash scripts/fresh_qdb.sh trades
q "COPY trades FROM 'day/trades.csv' WITH HEADER true TIMESTAMP 'ts' FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUZ' PARTITION BY DAY ON ERROR ABORT;" > /dev/null
for _ in $(seq 1 360); do
  got="$(q "SELECT count() FROM trades" | python3 -c 'import json,sys; print(json.load(sys.stdin)["dataset"][0][0])' 2>/dev/null || echo 0)"
  [ "$got" = "$want" ] && break; sleep 5
done
echo "loaded $got of $want rows"
w="symbol IN ($inlist) AND ts >= '${day}T00:00:00.000000Z' AND ts < '${next}T00:00:00.000000Z'"
bars="SELECT ts AS minute, symbol, first(price) AS open, max(price) AS high, min(price) AS low, last(price) AS close, sum(qty) AS volume, count() AS trades FROM trades"
{
  echo "# basket query, first five rows"
  q "$bars WHERE $w SAMPLE BY 1m ALIGN TO CALENDAR LIMIT 5"
  echo "# first three and last two bars of S0050"
  q "$bars WHERE symbol = 'S0050' SAMPLE BY 1m ALIGN TO CALENDAR LIMIT 3"
  q "$bars WHERE symbol = 'S0050' SAMPLE BY 1m ALIGN TO CALENDAR LIMIT -2"
  echo "# row count of the basket query"
  q "SELECT count() FROM ($bars WHERE $w SAMPLE BY 1m ALIGN TO CALENDAR)"
} > "$out/bars.txt"
{
  q "SELECT a.symbol AS symbol, count() AS n, count(b.trade_id) AS matched, sum(cast(a.ts AS LONG) - cast(b.ts AS LONG)) AS sum_lag_us, sum(b.trade_id) AS sum_trade_id, sum(b.price / 1000000) AS sum_price_ticks FROM (SELECT ts, symbol FROM trades WHERE $w) a ASOF JOIN (SELECT ts, trade_id, price FROM trades WHERE symbol = 'S0001' AND ts >= '${day}T00:00:00.000000Z' AND ts < '${next}T00:00:00.000000Z') b ORDER BY symbol"
  echo "# S0001 trades that day, and how many timestamps hold more than one"
  q "SELECT count() AS trades, count_distinct(ts) AS timestamps FROM trades WHERE symbol = 'S0001'"
} > "$out/asof.txt"
docker rm -f questdb >/dev/null; docker volume rm qdb-data >/dev/null; rm -rf "$cap"
echo CAPDONE
