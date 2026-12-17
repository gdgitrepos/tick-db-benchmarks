#!/usr/bin/env bash
# The four standard questions on the version-3 simulated data, in one run: load once, time each query once cold and
# WARM times warm, check a partial reload, then the arrival-rate test replaying from the session open.
# Unattended; a failed stage is logged and the run continues.
# Usage: bash scripts/run_sim3.sh OUT SET FIRST_DAY MIDDLE_DAY LAST_DAY "SPEEDS"
#   e.g. bash scripts/run_sim3.sh aws-2day d2 2026-11-02 2026-11-02 2026-11-03 "1 5 20 50"
# MIDDLE_DAY is the day of the two basket queries and the first day of the reload check.
# Environment: QDB_IMPORT  the inputs (a folder or a Docker volume) holding SET/ and daily-*/
#              WALL        seconds per arrival-rate step (default 30)
#              RELOAD_ROWS rows of each day re-sent in the reload check (default 5000000; 0 = whole day)
#              WARM        warm runs per query (default 3)        QDB_ENV  extra "-e NAME=value" for the QuestDB container
set -uo pipefail
here="$(dirname "$0")"
export QDB_IMPORT="${QDB_IMPORT:?QDB_IMPORT}" MSYS_NO_PATHCONV=1
out=$1 set=$2 first=$3 pq_day=$4 last=$5 speeds=$6 t_first=1 t_last=1
wall="${WALL:-30}"; warm="${WARM:-3}"
res="$here/../results/$out"; mkdir -p "$res"
log(){ echo "=== $(date -u +%FT%TZ) $*"; }
cleanup(){ docker rm -f questdb >/dev/null 2>&1; }
[ -s "$res/reference.json" ] || { log "reference start"; bash "$here/client_nodb.sh" sim_reference3.py --set "$set" --basket-day "$pq_day" --out "/results/$out/reference.json"; log "reference end rc=$?"; }
for t in $(seq "$t_first" "$t_last"); do
  o="$out/trial-$t"; mkdir -p "$here/../results/$o"

  log "trial $t load start"
  bash "$here/fresh_qdb.sh" trades
  bash "$here/vm_state.sh" "load" "$o/vm-state.jsonl" >/dev/null
  bash "$here/client.sh" load_copy.py --set "$set" --table trades --convert --quiet 30 --out "/results/$o/load.json" | tail -c 500; echo
  log "trial $t load end rc=$?"

  log "trial $t queries start"
  sleep 60                                # past the 30 s WAL purge interval; no background work left
  for q in ohlc_basket asof_basket ohlc; do
    bash "$here/cold.sh"
    bash "$here/vm_state.sh" "cold-$q" "$o/vm-state.jsonl" >/dev/null       # records the cache state after the drop
    bash "$here/client.sh" big_queries3.py --ref "/results/$out/reference.json" --only $q --runs 1 --label cold --out "/results/$o/queries.jsonl"
  done
  bash "$here/client.sh" big_queries3.py --ref "/results/$out/reference.json" --runs "$warm" --label warm --out "/results/$o/queries.jsonl"
  log "trial $t queries end rc=$?"

  log "trial $t reload start"
  bash "$here/client.sh" reload_check.py --set "$set" --days "$pq_day" "$last" --max-rows "${RELOAD_ROWS:-5000000}" --out "/results/$o/reload.json"
  log "trial $t reload end rc=$?"
  cleanup

  log "trial $t velocity start"
  tables=""; for s in $speeds; do tables="$tables v_${s//./_}"; done
  bash "$here/fresh_qdb.sh" $tables
  bash "$here/vm_state.sh" "velocity" "$o/vm-state.jsonl" >/dev/null
  for s in $speeds; do
    minutes=$(awk -v s="$s" -v w="$wall" 'BEGIN { printf "%.4f", s * w / 60 }')
    bash "$here/client.sh" replay.py --set "$set" --file "/import/daily-$first/trades.csv" --start "${first}T14:30:00Z" \
      --minutes "$minutes" --speed "$s" --batch 100000000 --flush-ms 100 --table "v_${s//./_}" \
      --out "/results/$o/velocity-${s}x.json" | head -c 1200; echo
    log "trial $t velocity ${s}x rc=$?"
  done
  log "trial $t velocity end"
  cleanup
done
log "run_sim3 done"
