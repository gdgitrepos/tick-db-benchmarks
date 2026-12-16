#!/usr/bin/env bash
# Environment record for a run on a Linux host (the AWS counterpart of scripts/env_record.sh): instance type, CPU,
# memory, disks, kernel, Docker, image digests, client packages and QuestDB's effective settings.
# Usage, from the project root: bash aws/env_record_linux.sh RUN_NAME      -> results/RUN_NAME/environment/
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"; root="$(cd "$here/.." && pwd)"
d="$root/results/$1/environment"; mkdir -p "$d"
qdb=questdb/questdb:10.2.0@sha256:bbf5b3cb0dfb08ad667a008dbcc48794bf942d18d1ad832cb6ecb7ff87314694
date -u +%Y-%m-%dT%H:%M:%SZ > "$d/recorded_at.txt"
# Instance metadata (IMDSv2). Only non-identifying fields: type, region, zone, image. No instance or account IDs.
tok="$(curl -fsS -m 2 -X PUT -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' http://169.254.169.254/latest/api/token || true)"
for k in instance-type placement/region placement/availability-zone ami-id; do
  echo "$k: $(curl -fsS -m 2 -H "X-aws-ec2-metadata-token: $tok" "http://169.254.169.254/latest/meta-data/$k" || echo unknown)"
done > "$d/instance.txt"
{ uname -a; echo; lscpu; echo; free -b; echo; cat /etc/os-release; } | sed "s/$(hostname)/redacted-host/g" > "$d/host.txt"
{ lsblk -o NAME,MODEL,SIZE,TYPE,FSTYPE,MOUNTPOINT; echo; df -h / /mnt/bench; echo; grep -E ' / | /mnt/bench ' /proc/mounts; } > "$d/disks.txt"
docker version --format '{{json .}}' > "$d/docker-version.json"
docker info --format '{{json .}}' | sed "s/$(hostname)/redacted-host/g" > "$d/docker-info.json"
docker pull -q "$qdb" >/dev/null
for i in "$qdb" tickbench-client:1; do docker image inspect --format '{{json .RepoDigests}} {{.Id}} {{.Created}}' "$i" | sed "s|^|$i |"; done > "$d/images.txt"
docker run --rm tickbench-client:1 sh -c 'python --version; pip freeze' > "$d/client-packages.txt"
# QuestDB effective settings, on a throwaway instance.
export QDB_NAME=qdb-env QDB_PORT=9002 QDB_VOLUME=qdb-env QDB_IMPORT="${QDB_IMPORT:-tickbench-sim}"
bash "$root/scripts/fresh_qdb.sh" >/dev/null
curl -fsS -G "http://127.0.0.1:9002/exec" --data-urlencode "query=SELECT build()" > "$d/questdb-build.json"
curl -fsS -G "http://127.0.0.1:9002/exec" --data-urlencode "query=(SHOW PARAMETERS) WHERE sensitive = false" > "$d/questdb-parameters.json"
docker rm -f qdb-env >/dev/null; docker volume rm qdb-env >/dev/null
ls -l "$d"
