#!/usr/bin/env bash
# The many-symbol benchmark on an AWS instance: Ubuntu 24.04, x86_64, with a local NVMe instance store.
# Prepares the machine if needed, generates the trades, runs scripts/run_sim2.sh, gathers
# the results and packs them.
#
# Usage, on the instance, from the unpacked bundle's folder:
#   sudo bash aws/bootstrap2.sh RUN_NAME DAYS TRIALS JOBS
#   e.g. sudo bash aws/bootstrap2.sh aws-21day 21 3 8        (JOBS = days generated at once; about 5 GB of memory each)
# Environment (all optional):
#   SPEEDS          arrival-rate steps as multiples of real time from the 14:30 open (default below)
#   WALL            seconds per arrival-rate step (default 60)
#   QDB_ENV         extra settings for the QuestDB container (default: a 30-minute query timeout)
#   SIM_ARGS        extra generator arguments, e.g. "--symbols 200 --trades-per-day 2e6" for a small test
#   TRIM_ROWS       for a disk that cannot hold the daily files and the joined file together: join the days after
#                   the reference answers are computed and keep only this many rows of each daily file (the first
#                   day is kept whole); the reload check then sends that many rows per day
#   QDB_CREATE_SQL  table definition in sql/ (default 10_create_table.sql; 12_create_table_capacity.sql declares
#                   the symbol capacity)
# Everything lives on the instance store at /mnt/bench, which is erased when the instance stops: copy
# /mnt/bench/RUN_NAME.tar.gz off the machine before terminating it. Finished steps are skipped on a rerun.
set -euo pipefail
run="${1:?RUN_NAME}"; days="${2:?DAYS}"; trials="${3:-3}"; jobs="${4:-1}"
src="$(cd "$(dirname "$0")/.." && pwd)"
py=python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016
log(){ echo "### $(date -u +%FT%TZ) $*"; }

if ! mountpoint -q /mnt/bench; then
  disk="$(lsblk -dno NAME,MODEL | awk '/Instance Storage/{print $1; exit}')"
  mkdir -p /mnt/bench
  if [ -n "$disk" ]; then
    log "formatting /dev/$disk as the benchmark disk"
    mkfs.ext4 -q -F -E nodiscard "/dev/$disk"
    mount -o noatime "/dev/$disk" /mnt/bench
  else
    log "WARNING: no instance-store disk found; using the root disk at /mnt/bench"
  fi
fi
if ! command -v docker >/dev/null; then
  log "installing docker"
  mkdir -p /etc/docker /mnt/bench/docker
  echo '{"data-root": "/mnt/bench/docker"}' > /etc/docker/daemon.json
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -q && apt-get install -y -q docker.io curl gawk >/dev/null
  systemctl enable --now docker
fi
proj=/mnt/bench/tickbench
mkdir -p "$proj/results"
[ "$src" = "$proj" ] || cp -r "$src/scripts" "$src/sql" "$src/docker" "$src/aws" "$proj/"
cd "$proj"
docker image inspect tickbench-client:1 >/dev/null 2>&1 || { log "building the client image"; docker build -q -t tickbench-client:1 -f docker/client.Dockerfile docker/; }

data="/mnt/bench/data-$run"; set_name="d$days"; trim="${TRIM_ROWS:-}"
if [ ! -s "$data/$set_name/manifest.json" ]; then
  log "generating $days trading days, $jobs at a time"
  rm -rf "$data"
  concat="--concat"; [ -z "$trim" ] || concat=""
  docker run --rm -v "$proj/scripts:/scripts:ro" -v "$data:/out" tickbench-client:1 \
    python -I /scripts/simulate2.py --out /out --days "$days" --jobs "$jobs" --set "$set_name" $concat ${SIM_ARGS:-}
fi
mkdir -p "results/$run"
if [ -n "$trim" ] && [ ! -s "$data/$set_name/trades.csv" ]; then
  # Tight disk: the reference answers need the whole daily files, so compute them first; then join the days into
  # the one file COPY needs, cutting each daily file to its first TRIM_ROWS rows as it is appended.
  [ -s "results/$run/reference.json" ] || { log "reference answers"; QDB_IMPORT="$data" bash scripts/client_nodb.sh sim_reference2.py --set "$set_name" --out "/results/$run/reference.json"; }
  log "joining the days and trimming the daily files to $trim rows"
  docker run --rm -v "$proj/scripts:/scripts:ro" -v "$data:/out" tickbench-client:1 \
    python -I /scripts/concat_trim.py --dir /out --set "$set_name" --keep-rows "$trim"
fi
[ -z "$trim" ] || export RELOAD_ROWS="$trim"
read -r first mid last rows bytes < <(python3 - "$data/$set_name/manifest.json" <<'PY'
import json, sys
m = json.load(open(sys.argv[1])); f = m["csv"]["files"]
print(f[0]["day"], f[max(0, len(f) // 2 - 1)]["day"], f[-1]["day"], m["csv"]["rows"], m["csv"]["bytes"])
PY
)
log "set $set_name: $rows rows, $bytes bytes, days $first to $last"

export QDB_IMPORT="$data" WALL="${WALL:-60}" QDB_ENV="${QDB_ENV:--e QDB_QUERY_TIMEOUT=30m}"
if [ ! -e "results/$run/run.log" ]; then
  QDB_IMPORT="$data" bash aws/env_record_linux.sh "$run" > /dev/null
  python3 - "$data/$set_name/manifest.json" "results/$run/input-manifest-without-symbols.json" <<'PY'
import json, sys
m = json.load(open(sys.argv[1])); m["symbols"] = {"count": len(m["symbols"])}
json.dump(m, open(sys.argv[2], "w"), indent=1)
PY
  log "running the benchmark ($trials trials); log: $proj/results/$run/run.log"
  bash scripts/run_sim2.sh "$run" "$set_name" "$first" "$mid" "$last" "${SPEEDS:-1 10 50 100 150 200 250 300 400 500 600}" 1 "$trials" \
    > "results/$run/run.log" 2>&1
else
  log "results/$run/run.log already exists; not rerunning the benchmark"
fi
docker run --rm -v "$proj/scripts:/scripts:ro" -v "$proj/results:/results" "$py" python -I /scripts/gather_sim.py "/results/$run"
tar -czf "/mnt/bench/$run.tar.gz" -C "$proj/results" "$run"
log "done: /mnt/bench/$run.tar.gz ($(du -h "/mnt/bench/$run.tar.gz" | cut -f1)). Copy it off, then terminate the instance."
