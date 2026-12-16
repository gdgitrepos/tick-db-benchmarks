#!/usr/bin/env bash
# Two follow-up checks on the loaded month, after a run has finished. Results go to results/RUN_NAME/investigation/.
#   1. Equal timestamps: export the stored S0001 trades of the month table (after the Parquet conversion, the layout
#      the queries ran on) and count, per day, the timestamps whose last stored trade is not the highest trade ID.
#   2. Cold and warm: time the as-of join after (a) a restart with the page cache dropped, (b) straight after,
#      (c) the page cache dropped with no restart, (d) a restart with the page cache kept, and (e) straight after
#      two runs of the bars query, which is where the warm join sat in the run. Memory is recorded before each.
# Usage, on the instance:  sudo bash aws/investigate.sh RUN_NAME DAYS
set -uo pipefail
run="${1:?RUN_NAME}"; days="${2:?DAYS}"
proj=/mnt/bench/tickbench; data="/mnt/bench/data-$run"; set_name="d$days"; out="results/$run/investigation"
cd "$proj"; mkdir -p "$out"
export QDB_IMPORT="$data" QDB_ENV="-e QDB_QUERY_TIMEOUT=30m" QDB_CREATE_SQL=12_create_table_capacity.sql MSYS_NO_PATHCONV=1
url=http://127.0.0.1:9000
log(){ echo "=== $(date -u +%FT%TZ) $*"; }
drop(){ sync; echo 3 > /proc/sys/vm/drop_caches; }
wait_up(){ for _ in $(seq 1 240); do curl -fsS -G "$url/exec" --data-urlencode "query=SELECT 1" >/dev/null 2>&1 && return 0; sleep 0.5; done; return 1; }
mem(){ echo "{\"label\": \"$1\", \"utc\": \"$(date -u +%FT%TZ)\", \"meminfo_kb\": {$(grep -E '^(MemFree|MemAvailable|Cached|Mapped):' /proc/meminfo | awk '{printf "%s\"%s\": %s", (NR>1?", ":""), substr($1,1,length($1)-1), $2}')}, \"questdb\": \"$(docker stats --no-stream --format '{{.MemUsage}}' questdb)\"}" >> "$out/cache-test-memory.jsonl"; }
asof(){ mem "$1"; bash scripts/client.sh big_queries2.py --ref "/results/$run/reference.json" --only asof --runs 1 --label "$1" --out "/$out/cache-test.jsonl"; log "asof $1 done"; }

log "load start"
bash scripts/fresh_qdb.sh trades
bash scripts/client.sh load_copy.py --set "$set_name" --table trades --convert --quiet 30 --out "/$out/load.json" | tail -c 300; echo
log "load end"

log "tie export start"
curl -sS -G "$url/exp" --data-urlencode "query=SELECT ts, trade_id FROM trades WHERE symbol = 'S0001'" > /mnt/bench/s0001-month.csv
log "tie export end: $(wc -l < /mnt/bench/s0001-month.csv) lines"
tr -d '"' < /mnt/bench/s0001-month.csv | awk -F, '
  NR == 1 { next }
  function close_group() { if (n > 1) { ties[day]++; if (last != max) bad[day]++ } }
  $1 != ts { close_group(); ts = $1; day = substr($1, 1, 10); n = 0; max = -1 }
  { n++; rows[day]++; last = $2 + 0; if (last > max) max = last }
  END { close_group()
        print "day,s0001_trades,timestamps_with_several_trades,of_those_last_stored_is_not_highest_id"
        for (d in rows) print d "," rows[d] "," ties[d] + 0 "," bad[d] + 0 }' | (read -r h; echo "$h"; sort) > "$out/ties-month.csv"
rm -f /mnt/bench/s0001-month.csv
cat "$out/ties-month.csv"

log "cache test start"
sleep 60
docker restart questdb >/dev/null; drop; wait_up; asof "a-restart-cache-dropped"
asof "b-straight-after"
drop; asof "c-cache-dropped-no-restart"
docker restart questdb >/dev/null; wait_up; asof "d-restart-cache-kept"
mem "before-bars"
bash scripts/client.sh big_queries2.py --ref "/results/$run/reference.json" --only ohlc --runs 2 --label "bars-before-e" --out "/$out/cache-test.jsonl"
asof "e-after-two-bars-queries"
asof "f-straight-after-e"
log "cache test end"

docker rm -f questdb >/dev/null; docker volume rm qdb-data >/dev/null
tar -czf "/mnt/bench/$run.tar.gz" -C "$proj/results" "$run"
log "investigation done; archive repacked"
