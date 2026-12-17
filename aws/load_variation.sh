#!/usr/bin/env bash
# Why does the same load take different times? Load the same file several times, with a disk trim before every
# other load, and record disk and CPU activity every 10 seconds. Results go to results/RUN_NAME/load-variation/.
# Each load: new container and volume, optional fstrim, COPY to the full row count (no Parquet conversion).
# Usage, on the instance:  sudo bash aws/load_variation.sh RUN_NAME DAYS [LOADS=4]
set -uo pipefail
run="${1:?RUN_NAME}"; days="${2:?DAYS}"; loads="${3:-4}"
proj=/mnt/bench/tickbench; data="/mnt/bench/data-$run"; set_name="d$days"; out="results/$run/load-variation"
cd "$proj"; mkdir -p "$out"
export QDB_IMPORT="$data" QDB_ENV="-e QDB_QUERY_TIMEOUT=30m" QDB_CREATE_SQL=12_create_table_capacity.sql MSYS_NO_PATHCONV=1
dev="$(basename "$(findmnt -no SOURCE /mnt/bench)")"
log(){ echo "=== $(date -u +%FT%TZ) $*"; }
sample(){  # one line every 10 s: load average, CPU counters, the data disk's counters, the busiest processes
  while :; do
    busy="$(top -b -n 2 -d 10 -o %CPU -w 200 | awk '/^top - /{n++} n==2' | sed -n '8,12p' | awk '{printf "%s %s; ", $9, $12}')"
    echo "{\"utc\": \"$(date -u +%FT%TZ)\", \"loadavg\": \"$(cut -d' ' -f1-3 /proc/loadavg)\", \"cpu\": \"$(head -1 /proc/stat)\", \"disk\": \"$(grep " $dev " /proc/diskstats | xargs)\", \"busy\": \"$busy\"}" >> "$1"
  done
}

for i in $(seq 1 "$loads"); do
  docker rm -f questdb >/dev/null 2>&1; docker volume rm qdb-data >/dev/null 2>&1
  trim=no
  if [ $((i % 2)) -eq 1 ]; then
    trim=yes; t0=$(date +%s); log "load $i: fstrim start"
    fstrim -v /mnt/bench > "$out/load-$i.fstrim.txt" 2>&1
    echo "seconds: $(( $(date +%s) - t0 ))" >> "$out/load-$i.fstrim.txt"
  fi
  sync; echo 3 > /proc/sys/vm/drop_caches
  log "load $i start (trim before: $trim)"
  sample "$out/load-$i.activity.jsonl" & spid=$!
  bash scripts/fresh_qdb.sh trades
  bash scripts/client.sh load_copy.py --set "$set_name" --table trades --quiet 30 --out "/$out/load-$i.json" | tail -c 200; echo
  kill "$spid" 2>/dev/null; pkill -P "$spid" 2>/dev/null
  log "load $i end"
done
docker rm -f questdb >/dev/null 2>&1; docker volume rm qdb-data >/dev/null 2>&1
log "ALLDONE"
