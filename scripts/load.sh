#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo "Usage: $0 TARGET_RPS DURATION_SECONDS LABEL" >&2
  exit 64
fi

target_rps=$1
duration=$2
label=$3
users=${LOAD_USERS:-100}
spawn_rate=${SPAWN_RATE:-100}
warmup=${WARMUP_SECONDS:-10}
project_dir=$(cd "$(dirname "$0")/.." && pwd)
evidence_dir=${EVIDENCE_DIR:-"$project_dir/.state/evidence"}
image=${LOCUST_IMAGE:-go-stream-locust:2.48.0}
network=${LOAD_NETWORK:-kind}
host=${LOAD_HOST:-http://stream-lab-20261206-control-plane}
container="stream-load-$label"

[[ "$target_rps" =~ ^[0-9]+([.][0-9]+)?$ ]] &&
  awk "BEGIN {exit !($target_rps > 0)}" || { echo "TARGET_RPS must be positive" >&2; exit 64; }
[[ "$duration" =~ ^[1-9][0-9]*$ ]] || { echo "DURATION_SECONDS must be a positive integer" >&2; exit 64; }
[[ "$users" =~ ^[1-9][0-9]*$ ]] || { echo "LOAD_USERS must be a positive integer" >&2; exit 64; }
[[ "$spawn_rate" =~ ^[1-9][0-9]*$ ]] || { echo "SPAWN_RATE must be a positive integer" >&2; exit 64; }
[[ "$warmup" =~ ^[0-9]+$ ]] || { echo "WARMUP_SECONDS must be a nonnegative integer" >&2; exit 64; }
[[ "$label" =~ ^[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}$ ]] || {
  echo "LABEL: 1–48 letters, digits, '_' or '-', starting with a letter or digit" >&2
  exit 64
}
command -v docker >/dev/null || { echo "Docker is required" >&2; exit 1; }
docker image inspect "$image" >/dev/null
if docker container inspect "$container" >/dev/null 2>&1; then
  echo "Container already exists: $container; choose a new LABEL" >&2
  exit 1
fi
mkdir -p "$evidence_dir"
if [[ -e "$evidence_dir/$label.log" || -e "$evidence_dir/$label.json" ]]; then
  echo "Evidence already exists for $label; choose a new LABEL" >&2
  exit 1
fi

collect_and_remove() {
  local status=$?
  trap - EXIT INT TERM
  if docker container inspect "$container" >/dev/null 2>&1; then
    if [[ $(docker inspect --format '{{.State.Running}}' "$container") == true ]]; then
      docker stop --time 5 "$container" >/dev/null || status=1
    fi
    docker logs "$container" >"$evidence_dir/$label.log" 2>&1 || status=1
    if ! docker cp "$container:/tmp/result.json" "$evidence_dir/$label.json"; then
      echo "No completed measurement JSON; inspect $evidence_dir/$label.log" >&2
      status=1
    fi
    docker rm "$container" >/dev/null || status=1
  else
    echo "Load container was not created; no measurement was recorded" >&2
    status=1
  fi
  echo "Evidence: $evidence_dir/$label.log and $evidence_dir/$label.json"
  exit "$status"
}
trap collect_and_remove EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

docker run --name "$container" --network "$network" \
  -e "TARGET_RPS=$target_rps" -e "LOAD_USERS=$users" \
  -e "MEASURE_SECONDS=$duration" -e "WARMUP_SECONDS=$warmup" \
  -e "DEVICE_PREFIX=$label" -e RESULT_JSON=/tmp/result.json \
  "$image" -f /mnt/locust/locustfile.py --headless \
  -u "$users" -r "$spawn_rate" --host "$host" --only-summary
