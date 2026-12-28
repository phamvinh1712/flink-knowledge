#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR"

JM_URL="http://localhost:18081"
KEYS="${KEYS:-240000}"
VALUE_BYTES="${VALUE_BYTES:-1024}"

cleanup() {
  echo "[cleanup] Stopping Docker Compose cluster..."
  docker compose down -v --remove-orphans >/dev/null 2>&1 || true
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
  local expected_slots=$((num_tms * 2))
  docker compose down -v --remove-orphans >/dev/null 2>&1 || true
  docker compose up -d --scale "taskmanager=$num_tms" >/dev/null
  wait_for_slots "$expected_slots"
}

tm_containers() {
  docker compose ps -q taskmanager
}

# Measure current /tmp/flink-rocksdb usage (in MB) across all TMs: prints "max_mb sum_mb per_tm_csv"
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

# Start background 0.25s peak sampler across all TMs; writes peak_max_kb and peak_sum_kb to file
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
  local extra="${4:-}"
  local sp_args=""
  if [[ -n "$savepoint" ]]; then
    sp_args="-s $savepoint"
  fi
  local out
  # shellcheck disable=SC2086
  out=$(docker exec rocksdb-bench-jm flink run -d $sp_args /job/bench.jar \
    --parallelism "$parallelism" --maxParallelism 128 --keys "$KEYS" --valueBytes "$VALUE_BYTES" --mode "$mode" $extra 2>&1)
  echo "$out" | awk '/Job has been submitted with JobID/ {print $NF}'
}

wait_for_load_done() {
  local parallelism="$1"
  for _ in $(seq 1 120); do
    local count
    count=$(docker compose logs taskmanager 2>/dev/null | grep -c "LOAD_DONE" || true)
    if [[ "$count" -ge "$parallelism" ]]; then
      sleep 4
      return 0
    fi
    sleep 1
  done
  echo "ERROR: timed out waiting for $parallelism LOAD_DONE messages" >&2
  return 1
}

wait_for_idle_ready() {
  local parallelism="$1"
  for _ in $(seq 1 120); do
    local count
    count=$(docker compose logs taskmanager 2>/dev/null | grep -c "IDLE_READY" || true)
    if [[ "$count" -ge "$parallelism" ]]; then
      return 0
    fi
    sleep 0.5
  done
  echo "ERROR: timed out waiting for $parallelism IDLE_READY messages" >&2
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

trigger_savepoint() {
  local job_id="$1"
  local fmt="$2"
  local req_id
  req_id=$(curl -sf -X POST -H "Content-Type: application/json" \
    -d "{\"target-directory\":\"file:///shared/savepoints\",\"cancel-job\":false,\"formatType\":\"$fmt\"}" \
    "$JM_URL/jobs/$job_id/savepoints" | jq -r '.["request-id"]')
  for _ in $(seq 1 180); do
    local status
    status=$(curl -sf "$JM_URL/jobs/$job_id/savepoints/$req_id" | jq -r '.status.id')
    if [[ "$status" == "COMPLETED" ]]; then
      return 0
    fi
    sleep 1
  done
  echo "ERROR: savepoint $fmt timed out" >&2
  return 1
}

cancel_job() {
  local job_id="$1"
  curl -sf -X PATCH "$JM_URL/jobs/$job_id?mode=cancel" >/dev/null || true
  sleep 2
}

rm -rf "$DIR/shared/checkpoints/"* "$DIR/shared/savepoints/"*

echo "================================================================"
echo " RocksDB Disk Sizing Live Docker Benchmark (Flink 1.20)"
echo " Keys=$KEYS x ${VALUE_BYTES}B incompressible random payloads | 2 slots/TM"
echo "================================================================"

# --- 1. Normal Ops P=6 (3 TMs x 2 slots) ---
echo ""
echo "[1/5] Loading P=6 (3 TMs x 2 slots)..."
start_cluster 3
JOB_P6=$(submit_job 6 load)
wait_for_load_done 6
read -r FULL_P6 DELTA_P6 CKPT_P6 <<< "$(trigger_checkpoint "$JOB_P6")"
read -r MAX_P6 SUM_P6 LIST_P6 <<< "$(measure_tms)"
echo "  P=6 Load Complete | Full CP=${FULL_P6} MB (delta=${DELTA_P6} MB) | TM Max=${MAX_P6} MB | TM Sum=${SUM_P6} MB | Per-TM=${LIST_P6}"
echo "  Retained CP: $CKPT_P6"
cancel_job "$JOB_P6"

# --- 1b. Normal Ops Churn + Native & Canonical Savepoint at P=6 ---
echo ""
echo "[1b/5] Testing P=6 live churn + Native & Canonical Savepoint disk spikes..."
start_cluster 3
PEAK_FILE="/tmp/rocksdb_peak_p6_churn"
PID_FILE="/tmp/rocksdb_pid_p6_churn"
start_peak_sampler "$PEAK_FILE" "$PID_FILE"
JOB_CHURN=$(submit_job 6 churn "$CKPT_P6" "--churnPerSec 4000")
sleep 6
trigger_savepoint "$JOB_CHURN" "NATIVE"
read -r NATIVE_MAX NATIVE_SUM NATIVE_LIST <<< "$(measure_tms)"
trigger_savepoint "$JOB_CHURN" "CANONICAL"
read -r CANON_MAX CANON_SUM CANON_LIST <<< "$(measure_tms)"
read -r CHURN_PEAK_MAX CHURN_PEAK_SUM <<< "$(stop_peak_sampler "$PID_FILE" "$PEAK_FILE")"
echo "  P=6 Churn+Savepoints | Peak TM Max=${CHURN_PEAK_MAX} MB | Peak TM Sum=${CHURN_PEAK_SUM} MB | Post-Native=${NATIVE_MAX} MB | Post-Canon=${CANON_MAX} MB"
cancel_job "$JOB_CHURN"

# --- 2. Clean Scale-Up 6 -> 12 (6 TMs x 2 slots) ---
echo ""
echo "[2/5] Clean Scale-Up 6 -> 12 (6 TMs x 2 slots) from P=6 CP..."
start_cluster 6
PEAK_FILE="/tmp/rocksdb_peak_6_to_12"
PID_FILE="/tmp/rocksdb_pid_6_to_12"
start_peak_sampler "$PEAK_FILE" "$PID_FILE"
JOB_6_12=$(submit_job 12 idle "$CKPT_P6")
wait_for_idle_ready 12
sleep 2
read -r S612_PEAK_MAX S612_PEAK_SUM <<< "$(stop_peak_sampler "$PID_FILE" "$PEAK_FILE")"
read -r S612_POST_MAX S612_POST_SUM S612_LIST <<< "$(measure_tms)"
echo "  6->12 | Peak TM Max=${S612_PEAK_MAX} MB (Sum=${S612_PEAK_SUM} MB) | Post-Restore TM Max=${S612_POST_MAX} MB (Sum=${S612_POST_SUM} MB) | Per-TM=${S612_LIST}"
cancel_job "$JOB_6_12"

# --- 3. Messy Scale-Up 6 -> 8 (4 TMs x 2 slots) ---
echo ""
echo "[3/5] Messy Scale-Up 6 -> 8 (4 TMs x 2 slots) from P=6 CP..."
start_cluster 4
PEAK_FILE="/tmp/rocksdb_peak_6_to_8"
PID_FILE="/tmp/rocksdb_pid_6_to_8"
start_peak_sampler "$PEAK_FILE" "$PID_FILE"
JOB_6_8=$(submit_job 8 idle "$CKPT_P6")
wait_for_idle_ready 8
sleep 2
read -r S68_PEAK_MAX S68_PEAK_SUM <<< "$(stop_peak_sampler "$PID_FILE" "$PEAK_FILE")"
read -r S68_POST_MAX S68_POST_SUM S68_LIST <<< "$(measure_tms)"
echo "  6->8  | Peak TM Max=${S68_PEAK_MAX} MB (Sum=${S68_PEAK_SUM} MB) | Post-Restore TM Max=${S68_POST_MAX} MB (Sum=${S68_POST_SUM} MB) | Per-TM=${S68_LIST}"
cancel_job "$JOB_6_8"

# --- 4. Clean Scale-Down 12 -> 6 (fresh P=12 CP -> 3 TMs x 2 slots) ---
echo ""
echo "[4/5] Creating fresh P=12 CP (6 TMs), then Clean Scale-Down 12 -> 6 (3 TMs)..."
start_cluster 6
JOB_P12=$(submit_job 12 load)
wait_for_load_done 12
read -r FULL_P12 DELTA_P12 CKPT_P12 <<< "$(trigger_checkpoint "$JOB_P12")"
echo "  Fresh P=12 CP | Full CP=${FULL_P12} MB"
cancel_job "$JOB_P12"

start_cluster 3
PEAK_FILE="/tmp/rocksdb_peak_12_to_6"
PID_FILE="/tmp/rocksdb_pid_12_to_6"
start_peak_sampler "$PEAK_FILE" "$PID_FILE"
JOB_12_6=$(submit_job 6 idle "$CKPT_P12")
wait_for_idle_ready 6
sleep 2
read -r S126_PEAK_MAX S126_PEAK_SUM <<< "$(stop_peak_sampler "$PID_FILE" "$PEAK_FILE")"
read -r S126_POST_MAX S126_POST_SUM S126_LIST <<< "$(measure_tms)"
echo "  12->6 | Peak TM Max=${S126_PEAK_MAX} MB (Sum=${S126_PEAK_SUM} MB) | Post-Restore TM Max=${S126_POST_MAX} MB (Sum=${S126_POST_SUM} MB) | Per-TM=${S126_LIST}"
cancel_job "$JOB_12_6"

# --- 5. Messy Scale-Down 8 -> 6 (fresh P=8 CP -> 3 TMs x 2 slots) ---
echo ""
echo "[5/5] Creating fresh P=8 CP (4 TMs), then Messy Scale-Down 8 -> 6 (3 TMs)..."
start_cluster 4
JOB_P8=$(submit_job 8 load)
wait_for_load_done 8
read -r FULL_P8 DELTA_P8 CKPT_P8 <<< "$(trigger_checkpoint "$JOB_P8")"
echo "  Fresh P=8 CP  | Full CP=${FULL_P8} MB"
cancel_job "$JOB_P8"

start_cluster 3
PEAK_FILE="/tmp/rocksdb_peak_8_to_6"
PID_FILE="/tmp/rocksdb_pid_8_to_6"
start_peak_sampler "$PEAK_FILE" "$PID_FILE"
JOB_8_6=$(submit_job 6 idle "$CKPT_P8")
wait_for_idle_ready 6
sleep 2
read -r S86_PEAK_MAX S86_PEAK_SUM <<< "$(stop_peak_sampler "$PID_FILE" "$PEAK_FILE")"
read -r S86_POST_MAX S86_POST_SUM S86_LIST <<< "$(measure_tms)"
echo "  8->6  | Peak TM Max=${S86_PEAK_MAX} MB (Sum=${S86_PEAK_SUM} MB) | Post-Restore TM Max=${S86_POST_MAX} MB (Sum=${S86_POST_SUM} MB) | Per-TM=${S86_LIST}"
cancel_job "$JOB_8_6"

echo ""
echo "================================================================"
echo " SUMMARY (Measured Live RocksDB Local Disk vs Full Checkpoint)"
echo "================================================================"
printf "%-24s | %8s | %5s | %10s | %10s | %12s\n" "Scenario" "Full CP" "TMs" "Peak/TM" "Steady/TM" "Steady All"
printf "%-24s | %6sMB | %5s | %8sMB | %8sMB | %10sMB\n" "Normal ops (P=6 steady)" "$FULL_P6" "3" "$MAX_P6" "$MAX_P6" "$SUM_P6"
printf "%-24s | %6sMB | %5s | %8sMB | %8sMB | %10sMB\n" "Normal ops (P=6+SP)" "$FULL_P6" "3" "$CHURN_PEAK_MAX" "$CANON_MAX" "$CHURN_PEAK_SUM"
printf "%-24s | %6sMB | %5s | %8sMB | %8sMB | %10sMB\n" "Clean up (6->12)" "$FULL_P6" "6" "$S612_PEAK_MAX" "$S612_POST_MAX" "$S612_POST_SUM"
printf "%-24s | %6sMB | %5s | %8sMB | %8sMB | %10sMB\n" "Messy up (6->8)" "$FULL_P6" "4" "$S68_PEAK_MAX" "$S68_POST_MAX" "$S68_POST_SUM"
printf "%-24s | %6sMB | %5s | %8sMB | %8sMB | %10sMB\n" "Clean down (12->6)" "$FULL_P12" "3" "$S126_PEAK_MAX" "$S126_POST_MAX" "$S126_POST_SUM"
printf "%-24s | %6sMB | %5s | %8sMB | %8sMB | %10sMB\n" "Messy down (8->6)" "$FULL_P8" "3" "$S86_PEAK_MAX" "$S86_POST_MAX" "$S86_POST_SUM"
