#!/usr/bin/env bash
# Start-of-stage state: drop the Docker VM's page cache, then append the VM's memory state as one JSON line.
# Usage: bash scripts/vm_state.sh LABEL OUT_JSONL      (OUT_JSONL under results/, e.g. final/trial-1/vm-state.jsonl)
set -euo pipefail
export MSYS_NO_PATHCONV=1
root="$(cd "$(dirname "$0")/.." && (pwd -W 2>/dev/null || pwd))"
mkdir -p "$(dirname "$root/results/$2")"
docker run --rm --privileged -v "$root/results:/results" python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 \
  python -I -c '
import json, sys, time, subprocess
subprocess.run(["sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches"], check=True)
m = {l.split(":")[0]: int(l.split()[1]) * 1024 for l in open("/proc/meminfo") if l.split(":")[0] in ("MemTotal", "MemFree", "MemAvailable", "Cached", "SwapTotal")}
rec = {"label": sys.argv[1], "utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "loadavg": open("/proc/loadavg").read().split()[:3], **m}
open("/results/" + sys.argv[2], "a").write(json.dumps(rec) + "\n"); print(json.dumps(rec))' "$1" "$2"
