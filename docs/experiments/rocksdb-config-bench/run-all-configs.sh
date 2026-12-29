#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR"

JM_URL="http://localhost:18082"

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
  echo "ERROR: timed out waiting for $expected slots" >&2
  return 1
}

start_cluster() {
  local num_tms="$1"
  local extra_props="${2:-}"
  local img="${3:-flink:2.0-java17}"
  local is_v1="${4:-false}"

  local ckpt_keys
  if [[ "$is_v1" == "true" ]]; then
    ckpt_keys="state.backend.incremental: true
state.checkpoints.dir: file:///shared/checkpoints
state.savepoints.dir: file:///shared/savepoints"
  else
    ckpt_keys="execution.checkpointing.incremental: true
execution.checkpointing.dir: file:///shared/checkpoints
execution.checkpointing.savepoint-dir: file:///shared/savepoints"
  fi

  export FLINK_IMAGE="$img"
  export JM_FLINK_PROPERTIES="jobmanager.rpc.address: jobmanager
jobmanager.memory.process.size: 768m
jobmanager.memory.jvm-metaspace.size: 128m
state.backend.type: rocksdb
${ckpt_keys}
state.backend.rocksdb.localdir: /tmp/flink-rocksdb
execution.checkpointing.externalized-checkpoint-retention: RETAIN_ON_CANCELLATION
cluster.evenly-spread-out-slots: true
${extra_props}"

  export TM_FLINK_PROPERTIES="jobmanager.rpc.address: jobmanager
taskmanager.numberOfTaskSlots: 2
taskmanager.memory.process.size: 896m
taskmanager.memory.jvm-metaspace.size: 128m
taskmanager.memory.jvm-overhead.min: 96m
taskmanager.memory.jvm-overhead.max: 128m
taskmanager.memory.managed.size: 128m
state.backend.type: rocksdb
${ckpt_keys}
state.backend.rocksdb.localdir: /tmp/flink-rocksdb
execution.checkpointing.externalized-checkpoint-retention: RETAIN_ON_CANCELLATION
cluster.evenly-spread-out-slots: true
${extra_props}"

  docker compose down -v --remove-orphans >/dev/null 2>&1 || true
  docker compose up -d --scale "taskmanager=$num_tms" >/dev/null
  wait_for_slots $((num_tms * 2))
}

reset_env_knobs() {
  export BENCH_BOTTOMMOST_ZSTD=false
  export BENCH_MAX_COMPACTION_BYTES=""
  export BENCH_OPT_FILTERS_HITS=false
  export BENCH_MANIFEST_SMALL=false
  export BENCH_PERIODIC_COMPACT_SEC=""
  export BENCH_SST_PARTITIONER_PREFIX=""
}

tm_containers() {
  docker compose ps -q taskmanager
}

# Prints: max_mb sum_mb sst_count manifest_kb
measure_tms_detail() {
  local max_kb=0 sum_kb=0 sst_cnt=0 man_kb=0
  local cid kb sc mk
  for cid in $(tm_containers); do
    kb=$(docker exec "$cid" sh -c 'du -sk /tmp/flink-rocksdb 2>/dev/null | awk "{print \$1}"' 2>/dev/null || echo 0)
    sc=$(docker exec "$cid" sh -c 'find /tmp/flink-rocksdb -name "*.sst" 2>/dev/null | wc -l' 2>/dev/null || echo 0)
    mk=$(docker exec "$cid" sh -c 'find /tmp/flink-rocksdb -name "MANIFEST-*" -exec du -sk {} + 2>/dev/null | awk "{s+=\$1} END{print s+0}"' 2>/dev/null || echo 0)
    kb=${kb:-0}; sc=${sc:-0}; mk=${mk:-0}
    sum_kb=$((sum_kb + kb))
    sst_cnt=$((sst_cnt + sc))
    man_kb=$((man_kb + mk))
    if [[ "$kb" -gt "$max_kb" ]]; then max_kb="$kb"; fi
  done
  awk -v m="$max_kb" -v s="$sum_kb" -v c="$sst_cnt" -v mk="$man_kb" \
    'BEGIN { printf "%.1f %.1f %d %d\n", m/1024, s/1024, c, mk }'
}

start_peak_sampler() {
  local out_file="$1"
  local pid_file="$2"
  echo "0 0" > "$out_file"
  (
    local peak_max=0 peak_sum=0 cids
    cids=$(tm_containers)
    while true; do
      local cur_max=0 cur_sum=0 cid kb
      for cid in $cids; do
        kb=$(docker exec "$cid" sh -c 'du -sk /tmp/flink-rocksdb 2>/dev/null | awk "{print \$1}"' 2>/dev/null || echo 0)
        kb=${kb:-0}
        cur_sum=$((cur_sum + kb))
        if [[ "$kb" -gt "$cur_max" ]]; then cur_max="$kb"; fi
      done
      if [[ "$cur_max" -gt "$peak_max" ]]; then peak_max="$cur_max"; fi
      if [[ "$cur_sum" -gt "$peak_sum" ]]; then peak_sum="$cur_sum"; fi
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

submit_v2() {
  local p="$1" mode="$2" sp="${3:-}" keys="${4:-120000}" passes="${5:-3}" misses="${6:-20000}"
  local sp_args=""
  if [[ -n "$sp" ]]; then sp_args="-n -s $sp"; fi
  local out
  # shellcheck disable=SC2086
  out=$(docker exec rocksdb-cfg-jm flink run -d $sp_args /job/bench-v2.jar \
    --parallelism "$p" --maxParallelism 128 --keys "$keys" --passes "$passes" --missReads "$misses" --mode "$mode" 2>&1)
  echo "$out" | awk '/Job has been submitted with JobID/ {print $NF}'
}

submit_v1() {
  local p="$1" mode="$2" sp="${3:-}" keys="${4:-240000}"
  local sp_args=""
  if [[ -n "$sp" ]]; then sp_args="-s $sp"; fi
  local out
  # shellcheck disable=SC2086
  out=$(docker exec rocksdb-cfg-jm flink run -d $sp_args /job/bench-v1.jar \
    --parallelism "$p" --maxParallelism 128 --keys "$keys" --valueBytes 1024 --mode "$mode" 2>&1)
  echo "$out" | awk '/Job has been submitted with JobID/ {print $NF}'
}

wait_log_count() {
  local token="$1" expected="$2"
  for _ in $(seq 1 180); do
    local c
    c=$(docker compose logs taskmanager 2>/dev/null | grep -c "$token" || true)
    if [[ "$c" -ge "$expected" ]]; then return 0; fi
    sleep 0.5
  done
  echo "ERROR: timed out waiting for $expected x $token" >&2
  return 1
}

trigger_checkpoint() {
  local job_id="$1"
  local ckpt_type="${2:-CONFIGURED}"
  local prev_id cur_id
  prev_id=$(curl -sf "$JM_URL/jobs/$job_id/checkpoints" | jq -r '.latest.completed.id // 0' 2>/dev/null || echo 0)
  curl -sf -X POST -H "Content-Type: application/json" \
    -d "{\"checkpointType\":\"${ckpt_type}\"}" \
    "$JM_URL/jobs/$job_id/checkpoints" >/dev/null
  for _ in $(seq 1 60); do
    cur_id=$(curl -sf "$JM_URL/jobs/$job_id/checkpoints" | jq -r '.latest.completed.id // 0' 2>/dev/null || echo 0)
    if [[ "$cur_id" -gt "$prev_id" ]]; then break; fi
    sleep 0.5
  done
  local info full_b delta_b path
  info=$(curl -sf "$JM_URL/jobs/$job_id/checkpoints")
  full_b=$(echo "$info" | jq -r '.latest.completed.state_size')
  delta_b=$(echo "$info" | jq -r '.latest.completed.checkpointed_size')
  path=$(echo "$info" | jq -r '.latest.completed.external_path')
  awk -v f="$full_b" -v d="$delta_b" -v p="$path" 'BEGIN { printf "%.1f %.1f %s\n", f/1048576, d/1048576, p }'
}

cancel_job() {
  curl -sf -X PATCH "$JM_URL/jobs/$1?mode=cancel" >/dev/null || true
  sleep 1
}

# Run one Suite A normal-ops test (1 TM x 2 slots, P=2, 120k JSON keys x 3 write passes + 20k miss reads)
run_suite_a() {
  local label="$1"
  local extra_props="$2"
  local post_wait="${3:-2}"

  local base_props="state.backend.rocksdb.options-factory: BenchOptionsFactory
state.backend.rocksdb.writebuffer.size: 4mb
state.backend.rocksdb.writebuffer.count: 2
state.backend.rocksdb.compaction.level.target-file-size-base: 8mb
state.backend.rocksdb.compaction.level.max-size-level-base: 16mb
state.backend.rocksdb.use-bloom-filter: true
${extra_props}"

  start_cluster 1 "$base_props" "flink:2.0-java17" "false"
  local pf="/tmp/rcb_peak_${label}" pidf="/tmp/rcb_pid_${label}"
  start_peak_sampler "$pf" "$pidf"
  local jid
  jid=$(submit_v2 2 normal "" 120000 3 20000)
  wait_log_count "OP_BENCH_DONE" 2
  sleep 3
  read -r cp1_full cp1_delta _ <<< "$(trigger_checkpoint "$jid")"
  sleep "$post_wait"
  read -r cp2_full cp2_delta _ <<< "$(trigger_checkpoint "$jid")"
  read -r peak_max _ <<< "$(stop_peak_sampler "$pidf" "$pf")"
  read -r final_max _ ssts man_kb <<< "$(measure_tms_detail)"

  local write_ms miss_ms
  write_ms=$(docker compose logs taskmanager 2>/dev/null | grep "OP_BENCH_DONE" | sed -E 's/.*writeMs=([0-9]+).*/\1/' | awk '{if($1>m)m=$1} END{print m+0}')
  miss_ms=$(docker compose logs taskmanager 2>/dev/null | grep "OP_BENCH_DONE" | sed -E 's/.*missMs=([0-9.]+).*/\1/' | awk '{s+=$1} END{printf "%.1f", s+0}')

  printf "  %-28s | Final=%5sMB | Peak=%5sMB | CP=%5sMB (d2=%5sMB) | SSTs=%3d | Man=%4dKB | Write=%5dms | 20kMiss=%6sms\n" \
    "$label" "$final_max" "$peak_max" "$cp2_full" "$cp2_delta" "$ssts" "$man_kb" "$write_ms" "$miss_ms"
  cancel_job "$jid"
}

rm -rf "$DIR/shared/checkpoints/"* "$DIR/shared/savepoints/"*

echo "============================================================================================================="
echo " SUITE A: Normal-Ops Configs Isolated (Flink 2.0, P=2, 1 TM, 120k x 1KB JSON x 3 passes + 20k Miss Reads)"
echo "============================================================================================================="

reset_env_knobs
run_suite_a "A0_Baseline_Defaults" "" 2

reset_env_knobs
run_suite_a "A1_DynamicLevelSize_ON" "state.backend.rocksdb.compaction.level.use-dynamic-size: true" 2

reset_env_knobs
export BENCH_BOTTOMMOST_ZSTD=true
run_suite_a "A2_Bottommost_ZSTD" "" 2

reset_env_knobs
export BENCH_PERIODIC_COMPACT_SEC=8
run_suite_a "A3_PeriodicCompact_8s" "" 11

reset_env_knobs
export BENCH_MAX_COMPACTION_BYTES=16777216
run_suite_a "A4_MaxCompactionBytes_16MB" "" 2

reset_env_knobs
export BENCH_OPT_FILTERS_HITS=true
run_suite_a "A5_OptimizeFiltersForHits" "" 2

reset_env_knobs
export BENCH_MANIFEST_SMALL=true
run_suite_a "A6_SmallManifest_1MB_64KB" "" 2

echo ""
echo "============================================================================================================="
echo " SUITE B: Rescale Configs Isolated (6 -> 12 Scale-Up & 12 -> 6 Scale-Down, 2 slots/TM)"
echo "============================================================================================================="

# Create one shared clean P=6 checkpoint on Flink 2.0 (180k JSON keys -> multi-SST per subtask with 8mb target)
reset_env_knobs
LOAD_PROPS_B="state.backend.rocksdb.options-factory: BenchOptionsFactory
state.backend.rocksdb.writebuffer.size: 4mb
state.backend.rocksdb.writebuffer.count: 2
state.backend.rocksdb.compaction.level.target-file-size-base: 8mb
state.backend.rocksdb.compaction.level.max-size-level-base: 16mb"

start_cluster 3 "$LOAD_PROPS_B" "flink:2.0-java17" "false"
J_LOAD6=$(submit_v2 6 load "" 180000 1 0)
wait_log_count "SOURCE_DONE" 6
sleep 3
read -r CP6_FULL _ CP6_PATH <<< "$(trigger_checkpoint "$J_LOAD6")"
read -r B6_MAX B6_SUM B6_SSTS _ <<< "$(measure_tms_detail)"
echo "  P=6 Baseline (8MB target SSTs) | Full CP=${CP6_FULL}MB | TM Max=${B6_MAX}MB | All 3 TMs=${B6_SUM}MB | SSTs=${B6_SSTS}"
cancel_job "$J_LOAD6"

run_rescale_6_12() {
  local label="$1"
  local extra_props="$2"
  local cp_path="$3"
  local wait_s="${4:-5}"
  start_cluster 6 "${LOAD_PROPS_B}
${extra_props}" "flink:2.0-java17" "false"
  local pf="/tmp/rcb_peak_${label}" pidf="/tmp/rcb_pid_${label}"
  start_peak_sampler "$pf" "$pidf"
  local t0 t1
  t0=$(date +%s)
  local jid
  jid=$(submit_v2 12 idle "$cp_path" 180000 1 0)
  wait_log_count "IDLE_READY" 12
  t1=$(date +%s)
  sleep "$wait_s"
  read -r peak_max peak_sum <<< "$(stop_peak_sampler "$pidf" "$pf")"
  read -r final_max final_sum ssts _ <<< "$(measure_tms_detail)"
  printf "  %-30s | Restore=%2ds | Peak/TM=%5sMB | Final/TM=%5sMB | FinalAll=%6sMB | SSTs=%3d\n" \
    "$label" "$((t1 - t0))" "$peak_max" "$final_max" "$final_sum" "$ssts"
  cancel_job "$jid"
}

reset_env_knobs
run_rescale_6_12 "B0_6to12_Defaults" "" "$CP6_PATH" 4

reset_env_knobs
run_rescale_6_12 "B1_6to12_DeleteFilesInRange" "state.backend.rocksdb.rescaling.use-delete-files-in-range: true" "$CP6_PATH" 4

reset_env_knobs
run_rescale_6_12 "B2_6to12_DeleteFiles+AsyncComp" "state.backend.rocksdb.rescaling.use-delete-files-in-range: true
state.backend.rocksdb.incremental-restore-async-compact-after-rescale: true" "$CP6_PATH" 6

# B3: Smaller target-file-size-base (2MB) loaded + DeleteFilesInRange
reset_env_knobs
SMALL_SST_PROPS="state.backend.rocksdb.options-factory: BenchOptionsFactory
state.backend.rocksdb.writebuffer.size: 2mb
state.backend.rocksdb.writebuffer.count: 2
state.backend.rocksdb.compaction.level.target-file-size-base: 2mb
state.backend.rocksdb.compaction.level.max-size-level-base: 4mb"
start_cluster 3 "$SMALL_SST_PROPS" "flink:2.0-java17" "false"
J_L6S=$(submit_v2 6 load "" 180000 1 0)
wait_log_count "SOURCE_DONE" 6
sleep 3
read -r CP6S_FULL _ CP6S_PATH <<< "$(trigger_checkpoint "$J_L6S")"
read -r _ _ B6S_SSTS _ <<< "$(measure_tms_detail)"
echo "  P=6 Small-SST Source (2MB)     | Full CP=${CP6S_FULL}MB | SSTs=${B6S_SSTS}"
cancel_job "$J_L6S"

start_cluster 6 "${SMALL_SST_PROPS}
state.backend.rocksdb.rescaling.use-delete-files-in-range: true" "flink:2.0-java17" "false"
start_peak_sampler "/tmp/rcb_peak_B3" "/tmp/rcb_pid_B3"
T0=$(date +%s)
J_B3=$(submit_v2 12 idle "$CP6S_PATH" 180000 1 0)
wait_log_count "IDLE_READY" 12
T1=$(date +%s)
sleep 4
read -r peak_max _ <<< "$(stop_peak_sampler "/tmp/rcb_pid_B3" "/tmp/rcb_peak_B3")"
read -r final_max final_sum ssts _ <<< "$(measure_tms_detail)"
printf "  %-30s | Restore=%2ds | Peak/TM=%5sMB | Final/TM=%5sMB | FinalAll=%6sMB | SSTs=%3d\n" \
  "B3_6to12_2MB_SST+DeleteFiles" "$((T1 - T0))" "$peak_max" "$final_max" "$final_sum" "$ssts"
cancel_job "$J_B3"

# B4: SstPartitionerFixedPrefixFactory(1) + DeleteFilesInRange ON FLINK 1.20 (where async-compact is broken!)
reset_env_knobs
export BENCH_SST_PARTITIONER_PREFIX=1
V1_PART_PROPS="state.backend.rocksdb.options-factory: BenchOptionsFactoryV1
state.backend.rocksdb.writebuffer.size: 4mb
state.backend.rocksdb.writebuffer.count: 2
state.backend.rocksdb.compaction.level.target-file-size-base: 8mb
state.backend.rocksdb.compaction.level.max-size-level-base: 16mb
state.backend.rocksdb.compaction.level.use-dynamic-size: true"

start_cluster 3 "$V1_PART_PROPS" "flink:1.20-java17" "true"
J_V1L=$(submit_v1 6 load "" 180000)
wait_log_count "LOAD_DONE" 6
sleep 4
read -r CPV1_FULL _ CPV1_PATH <<< "$(trigger_checkpoint "$J_V1L" "INCREMENTAL")"
read -r V1_MAX V1_SUM V1_SSTS _ <<< "$(measure_tms_detail)"
echo "  Flink 1.20 P=6 + SstPart(1B)   | Full CP=${CPV1_FULL}MB | TM Max=${V1_MAX}MB | All 3 TMs=${V1_SUM}MB | SSTs=${V1_SSTS}"
cancel_job "$J_V1L"

start_cluster 6 "${V1_PART_PROPS}
state.backend.rocksdb.rescaling.use-delete-files-in-range: true" "flink:1.20-java17" "true"
start_peak_sampler "/tmp/rcb_peak_B4" "/tmp/rcb_pid_B4"
T0=$(date +%s)
J_B4=$(submit_v1 12 idle "$CPV1_PATH" 180000)
wait_log_count "IDLE_READY" 12
T1=$(date +%s)
sleep 4
read -r peak_max _ <<< "$(stop_peak_sampler "/tmp/rcb_pid_B4" "/tmp/rcb_peak_B4")"
read -r final_max final_sum ssts _ <<< "$(measure_tms_detail)"
printf "  %-30s | Restore=%2ds | Peak/TM=%5sMB | Final/TM=%5sMB | FinalAll=%6sMB | SSTs=%3d\n" \
  "B4_F120_SstPart1B+DeleteFiles" "$((T1 - T0))" "$peak_max" "$final_max" "$final_sum" "$ssts"
cancel_job "$J_B4"

# B5: IngestDB=false vs IngestDB=true on 12 -> 6 scale-down (Flink 2.0)
reset_env_knobs
start_cluster 6 "$LOAD_PROPS_B" "flink:2.0-java17" "false"
J_L12=$(submit_v2 12 load "" 180000 1 0)
wait_log_count "SOURCE_DONE" 12
sleep 3
read -r CP12_FULL _ CP12_PATH <<< "$(trigger_checkpoint "$J_L12")"
echo "  P=12 Clean Source (Flink 2.0)  | Full CP=${CP12_FULL}MB"
cancel_job "$J_L12"

for ingest in false true; do
  lbl="B5_12to6_IngestDB_${ingest}"
  start_cluster 3 "${LOAD_PROPS_B}
state.backend.rocksdb.use-ingest-db-restore-mode: ${ingest}" "flink:2.0-java17" "false"
  start_peak_sampler "/tmp/rcb_peak_${lbl}" "/tmp/rcb_pid_${lbl}"
  T0=$(date +%s)
  J_D=$(submit_v2 6 idle "$CP12_PATH" 180000 1 0)
  wait_log_count "IDLE_READY" 6
  T1=$(date +%s)
  sleep 3
  read -r peak_max _ <<< "$(stop_peak_sampler "/tmp/rcb_pid_${lbl}" "/tmp/rcb_peak_${lbl}")"
  read -r final_max final_sum ssts _ <<< "$(measure_tms_detail)"
  printf "  %-30s | Restore=%2ds | Peak/TM=%5sMB | Final/TM=%5sMB | FinalAll=%6sMB | SSTs=%3d\n" \
    "$lbl" "$((T1 - T0))" "$peak_max" "$final_max" "$final_sum" "$ssts"
  cancel_job "$J_D"
done
