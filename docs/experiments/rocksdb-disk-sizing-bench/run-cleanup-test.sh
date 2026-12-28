#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR"

JM_URL="http://localhost:18081"
KEYS="${KEYS:-240000}"
VALUE_BYTES="${VALUE_BYTES:-1024}"

cleanup() {
  echo "[cleanup] Stopping Docker Compose cluster..."
  docker compose -f docker-compose.yml -f docker-compose.cleanup.yml down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

wait_for_slots() {
  local expected="$1"
  for _ in $(seq 1 60); do
    local slots
    slots=$(curl -sf "$JM_URL/overview" | jq -r '.["slots-available"] // 0' 2>/dev/null || echo 0)
    if [[ "$slots" -ge "$expected" ]]; then
      return 0
    fi
    sleep 1
  done
  echo "ERROR: timed out waiting for $expected available slots" >&2
  return 1
}

start_cluster() {
  local num_tms="$1"
  local use_cleanup="${2:-false}"
  local expected_slots=$((num_tms * 2))
  docker compose -f docker-compose.yml -f docker-compose.cleanup.yml down -v --remove-orphans >/dev/null 2>&1 || true
  if [[ "$use_cleanup" == "true" ]]; then
    docker compose -f docker-compose.yml -f docker-compose.cleanup.yml up -d --scale "taskmanager=$num_tms" >/dev/null
  else
    docker compose -f docker-compose.yml up -d --scale "taskmanager=$num_tms" >/dev/null
  fi
  wait_for_slots "$expected_slots"
}

tm_containers() {
  docker compose ps -q taskmanager
}

measure_tms() {
  local max_kb=0
  local sum_kb=0
  local list=""
  local cid kb mb
  for cid in $(tm_containers); do
    kb=$(docker exec "$cid" sh -c 'du -sk /tmp/flink-rocksdb 2>/dev/null | awk "{print \$1}"' 2>/dev/null || echo 0)
    kb=${kb:-0}
    sum_kb=$((sum_kb + kb))
    if [[ "$kb" -gt "$max_kb" ]]; then
      max_kb="$kb"
    fi
    mb=$(awk -v k="$kb" 'BEGIN { printf "%.1f", k/1024 }')
    list="${list:+$list,}${mb}"
  done
  local max_mb sum_mb
  max_mb=$(awk -v k="$max_kb" 'BEGIN { printf "%.1f", k/1024 }')
  sum_mb=$(awk -v k="$sum_kb" 'BEGIN { printf "%.1f", k/1024 }')
  echo "$max_mb $sum_mb [$list]"
}

start_peak_sampler() {
  local out_file="$1"
  local pid_file="$2"
  echo "0 0" > "$out_file"
  (
    local peak_max=0
    local peak_sum=0
    local cids
    cids=$(tm_containers)
    while true; do
      local cur_max=0
      local cur_sum=0
      local cid kb
      for cid in $cids; do
        kb=$(docker exec "$cid" sh -c 'du -sk /tmp/flink-rocksdb 2>/dev/null | awk "{print \$1}"' 2>/dev/null || echo 0)
        kb=${kb:-0}
        cur_sum=$((cur_sum + kb))
        if [[ "$kb" -gt "$cur_max" ]]; then
          cur_max="$kb"
        fi
      done
      if [[ "$cur_max" -gt "$peak_max" ]]; then
        peak_max="$cur_max"
      fi
      if [[ "$cur_sum" -gt "$peak_sum" ]]; then
        peak_sum="$cur_sum"
      fi
      echo "$peak_max $peak_sum" > "$out_file"
      sleep 0.25
    done
  ) >/dev/null 2>&1 &
  echo $! > "$pid_file"
}

stop_peak_sampler() {
  local pid_file="$1"
  local out_file="$2"
  local pid
  pid=$(cat "$pid_file" 2>/dev/null || true)
  if [[ -n "$pid" ]]; then
    kill "$pid" >/dev/null 2>&1 || true
    wait "$pid" >/dev/null 2>&1 || true
  fi
  local peak_max_kb peak_sum_kb
  read -r peak_max_kb peak_sum_kb < "$out_file"
  awk -v m="$peak_max_kb" -v s="$peak_sum_kb" 'BEGIN { printf "%.1f %.1f\n", m/1024, s/1024 }'
}

submit_job() {
  local parallelism="$1"
  local mode="$2"
  local savepoint="${3:-}"
  local sp_args=""
  if [[ -n "$savepoint" ]]; then
    sp_args="-s $savepoint"
  fi
  local out
  # shellcheck disable=SC2086
  out=$(docker exec rocksdb-bench-jm flink run -d $sp_args /job/bench.jar \
    --parallelism "$parallelism" --maxParallelism 128 --keys "$KEYS" --valueBytes "$VALUE_BYTES" --mode "$mode" 2>&1)
  echo "$out" | awk '/Job has been submitted with JobID/ {print $NF}'
}

wait_for_log_count() {
  local token="$1"
  local expected="$2"
  for _ in $(seq 1 120); do
    local count
    count=$(docker compose logs taskmanager 2>/dev/null | grep -c "$token" || true)
    if [[ "$count" -ge "$expected" ]]; then
      return 0
    fi
    sleep 0.5
  done
  echo "ERROR: timed out waiting for $expected x $token" >&2
  return 1
}

trigger_checkpoint() {
  local job_id="$1"
  local req_id
  req_id=$(curl -sf -X POST -H "Content-Type: application/json" \
    -d '{"checkpointType":"INCREMENTAL"}' \
    "$JM_URL/jobs/$job_id/checkpoints" | jq -r '.["request-id"]')
  for _ in $(seq 1 120); do
    local status
    status=$(curl -sf "$JM_URL/jobs/$job_id/checkpoints/trigger/$req_id" | jq -r '.status.id')
    if [[ "$status" == "COMPLETED" ]]; then
      break
    fi
    sleep 1
  done
  local info
  info=$(curl -sf "$JM_URL/jobs/$job_id/checkpoints")
  local full_bytes delta_bytes ext_path
  full_bytes=$(echo "$info" | jq -r '.latest.completed.state_size')
  delta_bytes=$(echo "$info" | jq -r '.latest.completed.checkpointed_size')
  ext_path=$(echo "$info" | jq -r '.latest.completed.external_path')
  local full_mb delta_mb
  full_mb=$(awk -v b="$full_bytes" 'BEGIN { printf "%.1f", b/1048576 }')
  delta_mb=$(awk -v b="$delta_bytes" 'BEGIN { printf "%.1f", b/1048576 }')
  echo "$full_mb $delta_mb $ext_path"
}

cancel_job() {
  local job_id="$1"
  curl -sf -X PATCH "$JM_URL/jobs/$job_id?mode=cancel" >/dev/null || true
  sleep 2
}

rm -rf "$DIR/shared/checkpoints/"* "$DIR/shared/savepoints/"*

echo "========================================================================"
echo " RocksDB 6 -> 12 Cleanup Flags Test (Flink 1.20)"
echo " use-delete-files-in-range=true + incremental-restore-async-compact=true"
echo "========================================================================"

echo ""
echo "[1/2] Loading P=6 (3 TMs x 2 slots)..."
start_cluster 3 false
JOB_P6=$(submit_job 6 load)
wait_for_log_count "LOAD_DONE" 6
sleep 4
read -r FULL_P6 DELTA_P6 CKPT_P6 <<< "$(trigger_checkpoint "$JOB_P6")"
read -r MAX_P6 SUM_P6 LIST_P6 <<< "$(measure_tms)"
echo "  P=6 Baseline | Full CP=${FULL_P6} MB | TM Max=${MAX_P6} MB | TM Sum=${SUM_P6} MB | Per-TM=${LIST_P6}"
cancel_job "$JOB_P6"

echo ""
echo "[2/2] Restoring 6 -> 12 (6 TMs x 2 slots) WITH cleanup flags..."
start_cluster 6 true
PEAK_FILE="/tmp/rocksdb_peak_6_12_cleanup"
PID_FILE="/tmp/rocksdb_pid_6_12_cleanup"
start_peak_sampler "$PEAK_FILE" "$PID_FILE"
T0=$(date +%s)
JOB_12=$(submit_job 12 idle "$CKPT_P6")
wait_for_log_count "IDLE_READY" 12
T_READY=$(date +%s)
echo "  IDLE_READY reached in $((T_READY - T0))s"

echo "  Timeline (post-IDLE_READY):"
for sec in 0 2 4 6 8 10 15 20 25 30; do
  if [[ "$sec" -gt 0 ]]; then
    sleep $((sec - prev_sec))
  fi
  prev_sec="$sec"
  read -r CUR_MAX CUR_SUM CUR_LIST <<< "$(measure_tms)"
  printf "    t=+%2ds | TM Max=%6s MB | All 6 TMs=%6s MB | Per-TM=%s\n" "$sec" "$CUR_MAX" "$CUR_SUM" "$CUR_LIST"
done

read -r PEAK_MAX PEAK_SUM <<< "$(stop_peak_sampler "$PID_FILE" "$PEAK_FILE")"
read -r FULL_P12 DELTA_P12 CKPT_P12 <<< "$(trigger_checkpoint "$JOB_12")"
read -r FINAL_MAX FINAL_SUM FINAL_LIST <<< "$(measure_tms)"

echo ""
echo "  Async-compact log evidence:"
docker compose logs taskmanager 2>/dev/null | grep -iE "async-compact|use-delete-files-in-range|compactRange|clip|deleteFilesInRange|async.*compact" | head -n 12 || true

echo ""
echo "========================================================================"
echo " RESULT: 6 -> 12 WITH CLEANUP FLAGS vs DEFAULTS"
echo "========================================================================"
echo "  P=6 Source CP       : Full CP=${FULL_P6} MB | TM Max=${MAX_P6} MB | All 3 TMs=${SUM_P6} MB"
echo "  6->12 (Cleanup=ON)  : Peak TM=${PEAK_MAX} MB (All=${PEAK_SUM} MB) -> Final TM=${FINAL_MAX} MB (All=${FINAL_SUM} MB)"
echo "  6->12 Post-Compact CP: Full CP=${FULL_P12} MB (delta=${DELTA_P12} MB)"
cancel_job "$JOB_12"
