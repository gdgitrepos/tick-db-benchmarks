#!/usr/bin/env bash
# Drive a run on an AWS instance from this machine (Git Bash): upload the scripts, start the run, check it, fetch results.
# Usage: bash aws/remote.sh HOST KEY_FILE COMMAND [RUN_NAME] [DAYS] [TRIALS] [JOBS]
#   HOST      the instance's public DNS name or IP      KEY_FILE  the .pem private key for user "ubuntu"
#   start     upload the bundle and start aws/bootstrap2.sh in the background on the instance
#   push      copy the current scripts into the project folder on the instance
#   status    show the last lines of the bootstrap log and the run log
#   fetch     copy RUN_NAME.tar.gz back and unpack it into results/RUN_NAME
# Nothing here creates or terminates AWS resources; the instance is launched and terminated in the AWS console.
set -euo pipefail
host="${1:?HOST}"; key="${2:?KEY_FILE}"; cmd="${3:?start|push|status|fetch}"; run="${4:-aws-21day}"; days="${5:-21}"; trials="${6:-3}"; jobs="${7:-1}"
root="$(cd "$(dirname "$0")/.." && pwd)"
opts=(-i "$key" -o StrictHostKeyChecking=accept-new -o ServerAliveInterval=30)
case "$cmd" in
  start)
    tar -czf "$root/aws/bundle.tar.gz" --exclude=.venv --exclude=__pycache__ -C "$root" scripts sql docker aws/bootstrap2.sh aws/env_record_linux.sh
    scp "${opts[@]}" "$root/aws/bundle.tar.gz" "ubuntu@$host:bundle.tar.gz"
    ssh "${opts[@]}" "ubuntu@$host" "mkdir -p bundle && tar -xzf bundle.tar.gz -C bundle && \
      nohup sudo bash bundle/aws/bootstrap2.sh '$run' '$days' '$trials' '$jobs' > bootstrap.log 2>&1 & sleep 2; tail -3 bootstrap.log"
    ;;
  push)       # copy the current scripts into the project folder on the instance (after bootstrap has run once)
    tar -czf "$root/aws/bundle.tar.gz" --exclude=.venv --exclude=__pycache__ -C "$root" scripts sql docker aws/bootstrap2.sh aws/env_record_linux.sh
    scp "${opts[@]}" "$root/aws/bundle.tar.gz" "ubuntu@$host:bundle.tar.gz"
    ssh "${opts[@]}" "ubuntu@$host" "sudo tar -xzf bundle.tar.gz -C /mnt/bench/tickbench --no-same-owner && echo pushed"
    ;;
  status)
    ssh "${opts[@]}" "ubuntu@$host" "tail -6 bootstrap.log; echo ---; sudo grep '===' /mnt/bench/tickbench/results/$run/run.log 2>/dev/null | tail -4; ls -la /mnt/bench/$run.tar.gz 2>/dev/null || true"
    ;;
  fetch)
    scp "${opts[@]}" "ubuntu@$host:/mnt/bench/$run.tar.gz" "$root/results/$run.tar.gz"
    [ -e "$root/results/$run" ] && { echo "results/$run already exists; left the archive at results/$run.tar.gz"; exit 1; }
    tar -xzf "$root/results/$run.tar.gz" -C "$root/results" && echo "unpacked into results/$run"
    ;;
  *) echo "unknown command $cmd" >&2; exit 2;;
esac
