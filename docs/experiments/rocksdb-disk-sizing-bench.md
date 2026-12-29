---
title: "Live Docker Benchmark: RocksDB Rescale & Savepoint Disk Sizing (Flink 1.20 & 2.0)"
category: experiment
flink_versions: ["1.20", "2.0"]
status: verified
confidence: high
last_verified: 2026-12-28
sources:
  - "Docker image: flink:1.20-java17 (aarch64, 2 slots/TM, 896m TM process / 128m managed / 8mb writebuffer)"
  - "Docker image: flink:2.0-java17 (aarch64, 2 slots/TM, 896m TM process / 128m managed / 8mb writebuffer)"
  - "docs/experiments/rocksdb-disk-sizing-bench/src/RocksDbDiskSizingJob.java"
  - "docs/experiments/rocksdb-disk-sizing-bench/src/RocksDbDiskSizingJobV2.java"
  - "docs/experiments/rocksdb-disk-sizing-bench/docker-compose.yml"
  - "docs/experiments/rocksdb-disk-sizing-bench/docker-compose.cleanup.yml"
  - "docs/experiments/rocksdb-disk-sizing-bench/docker-compose.flink20.yml"
  - "docs/experiments/rocksdb-disk-sizing-bench/run-bench.sh"
  - "docs/experiments/rocksdb-disk-sizing-bench/run-cleanup-test.sh"
  - "docs/experiments/rocksdb-disk-sizing-bench/run-cleanup-flink20.sh"
related:
  - ../topics/rocksdb-statebackend-internals.md
tags: [rocksdb, benchmark, docker, disk-sizing, rescale, savepoint, incremental-checkpoint, experiment]
---

# Live Docker Benchmark: RocksDB Rescale & Savepoint Disk Sizing (`Flink 1.20` & `2.0`)

Empirical validation of the `EmbeddedRocksDBStateBackend` checkpoint-to-disk headroom model, universal $(g, q, r, H_{\text{TM,max}}(s))$ rescale sizing theorem, and post-rescale async-compaction behavior across real multi-TaskManager `flink:1.20-java17` and `flink:2.0-java17` clusters in Docker.

## 1. Benchmark Setup

- **Image & Topology:** `flink:1.20-java17`, `1` JobManager (`768m` process) + `3 / 4 / 6` TaskManagers (`896m` process, `128m` managed, `1 CPU` cap each), `taskmanager.numberOfTaskSlots: 2`, `cluster.evenly-spread-out-slots: true`.
- **RocksDB Config:** `state.backend.type: rocksdb`, `state.backend.incremental: true`, `state.backend.rocksdb.localdir: /tmp/flink-rocksdb`, `state.backend.rocksdb.writebuffer.size: 8mb`, `writebuffer.count: 2` (forces multi-level SST flushes at ~200 MB scale so LSM behavior mirrors production), `state.backend.local-recovery: false`, default rescale flags (`use-delete-files-in-range: false`, `incremental-restore-async-compact-after-rescale: false`).
- **Workload (`RocksDbDiskSizingJob.java`):** `240,000` uniform keys (`maxParallelism = 128`) × `1,024 B` incompressible `SplittableRandom` payloads (`~201–234 MB` `Full Checkpoint Data Size`). Scale-down tests (`12 → 6`, `8 → 6`) restore from **freshly loaded** `P = 12` and `P = 8` checkpoints so SSTs are genuinely partitioned at the source parallelism.
- **Measurement:** `0.25s` background `du -sk /tmp/flink-rocksdb` sampler on every TM container during churn/savepoints and during rescale restore (capturing transient download/copy peaks as well as post-restore steady bytes) alongside Flink REST `/jobs/:id/checkpoints` (`state_size`).

---

## 2. Measured Results vs. Cheat-Sheet Formula

Every `Measured Peak × 1.25` (adding 25% OS/FS safety reserve) stayed cleanly inside the predicted cheat-sheet allocation—within **`5–6%`** on both savepoints+churn and clean `6 → 12` scale-up:

| Scenario | Full CP | Slots/TM | TMs | **Measured Peak/TM** | **Measured Steady/TM** | **Peak × 1.25** *(25% free)* | **Cheat Sheet Disk/TM** | **Cheat Sheet All TMs** |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Normal ops** (`P = 6`, steady) | `201.0 MB` | `2` | `3` | `76.8 MB` | `76.8 MB` (`225.2 MB` all) | `96 MB` | **`168 MB`** (`2.5×`) | `504 MB` |
| **Normal ops** (`P = 6` + churn & savepoints) | `201.0 MB` | `2` | `3` | **`178.0 MB`** | `158.9 MB` (`428.8 MB` peak all) | **`223 MB`** | **`235 MB`** (`3.5×`) | `705 MB` |
| **Clean scale-up** (`6 → 12`, `×2`) | `201.0 MB` | `2` | `6` | **`95.5 MB`** | **`95.5 MB`** (`556.1 MB` all) | **`119 MB`** | **`126 MB`** | `756 MB` |
| **Messy scale-up** (`6 → 8`, `+1` TM) | `201.0 MB` | `2` | `4` | **`139.4 MB`** | `94.1 MB` (`363.2 MB` all) | **`174 MB`** | **`231 MB`** | `924 MB` |
| **Clean scale-down** (`12 → 6`, `÷2`) | `233.8 MB` | `2` | `3` | **`102.5 MB`** | **`75.2 MB`** (`225.0 MB` all) | **`128 MB`** | **`195 MB`** | `585 MB` |
| **Messy scale-down** (`8 → 6`, `-1` TM) | `203.7 MB` | `2` | `3` | **`133.0 MB`** | `83.3 MB` (`235.3 MB` all) | **`166 MB`** | **`214 MB`** | `642 MB` |

---

## 3. Flink `1.20` vs. Flink `2.0` A/B: Post-Rescale Cleanup Flags (`6 → 12`)

Both `state.backend.rocksdb.rescaling.use-delete-files-in-range: true` and `state.backend.rocksdb.incremental-restore-async-compact-after-rescale: true` were tested identically on `6 → 12` (`240,000 × 1 KB` incompressible random keys, `2` slots/TM):

| Version (`use-delete-files-in-range=true` + `async-compact-after-rescale=true`) | Full CP | Slots/TM | TMs | **Peak / TM** | **Final Steady / TM** | **Final All 6 TMs** | Async Compaction? |
|---|---:|---:|---:|---:|---:|---:|---|
| `P = 6` Baseline (`3` TMs) | `200.4 MB` | `2` | `3` | `76.8 MB` | `76.8 MB` | `224.6 MB` | — |
| **Flink `1.20`** (`run-cleanup-test.sh`) | `199.7 MB` | `2` | `6` | `93.1 MB` | **`75.5 MB`** *(stuck)* | **`448.0 MB`** (`2.24×` CP) | **NO** (`Use AsyncCompaction=false`, hardcoded `iconst_0`) |
| **Flink `2.0`** (`run-cleanup-flink20.sh`, `FLINK-35581`) | `200.4 MB` | `2` | `6` | **`112.7 MB`** *(compaction spike)* | **`42.4 MB`** *(in `2s`)* | **`248.3 MB`** (`1.24×` CP) | **YES** (`Completed ... after 1,186–2,261 ms`) |

- **Instant `45%` per-TM drop on Flink `2.0`:** `t = +0s` peaked at **`112.7 MB`/TM** (`497.3 MB` peak across 6 TMs); by `t = +2s` every TM settled at **`40.6–42.4 MB`** (`248.3 MB` total, down `45%` from `P = 6`'s `76.8 MB`/TM).
- **Remote checkpoint bloat disappears:** The next incremental checkpoint on Flink `2.0` recorded **`Full CP = 199.8 MB`** (`1.0×` unique state, `delta = 0.3 MB`).
- **Proves the `+1.0× live` async-compaction spike:** Peak on Flink `2.0` hit **`112.7 MB`/TM** (`+47%` over `P = 6`'s `76.8 MB`) while both slots wrote new compacted SSTs before old SSTs unlinked—validating why horizontal `×2` scale-ups must trigger at **`≤ 45–50%`** disk used (never `70–80%`).

---

## 4. Verified Physical Findings

1. **Savepoints + live write churn push local disk to `2.66×` live (`3.32×` with 25% reserve):** At `P = 6` (`67.0 MB` live/TM), triggering Native + Canonical savepoints under `4,000 keys/s/subtask` write churn spiked TM disk from `76.8 MB` to **`178.0 MB`** (`178 × 1.25 = 223 MB` vs. **`235 MB`** predicted by the `3.5×` savepoint tier).
2. **`6 → 12` keeps 100% of dead SSTs pinned (`2.77×` total cluster disk), while `6 → 8` spikes *during* restore:**
   - Under default flags, `6 → 12` settled permanently at **`95.5 MB`/TM (`556.1 MB` across 6 TMs)** — proving that scaling up by `×2` does **not** immediately free local TM disk without post-rescale compaction.
   - `6 → 8` peaked **`+48%` higher during restore (`139.4 MB`)** than post-restore steady (`94.1 MB`) while boundary subtasks held temporary Handle-2 SSTs on disk during `RocksIteratorWrapper` + `WriteBatch` copying before deleting the temp directory.
3. **Clean scale-down (`12 → 6`) eliminates dead SST waste; messy (`8 → 6`) spikes `+48%` higher:** `12 → 6` settled at **`75.2 MB`/TM** (`0.97×` live; transient `RocksIteratorWrapper` + `WriteBatch` temp-DB copy peak `102.5 MB` = `1.32×`, since `useIngestDbRestoreMode` is hardcoded `false` in `1.20`), while `8 → 6` peaked at **`133.0 MB`/TM** (`1.96×` live) on the exact same `3` TMs.
4. **Flink `1.20` Silent No-Op Caught Live (`run-cleanup-test.sh`):** Running `6 → 12` (`P = 6` `Full CP = 199.7 MB`, `75.4 MB`/TM) with BOTH `state.backend.rocksdb.rescaling.use-delete-files-in-range: true` and `state.backend.rocksdb.incremental-restore-async-compact-after-rescale: true` loaded cleanly in `GlobalConfiguration`, yet `RocksDBIncrementalRestoreOperation` logged `Use IngestDB=false, Use AsyncCompaction=false` and local disk remained pinned at **`75.5 MB`/TM (`448.0 MB` across 6 TMs = `2.24×` CP)** at `t=+30s` (with `000018.sst` ~`35 MB`/slot untouched because it spanned `[86, 106]` and overlapped owned `[86, 95]`). `javap` disassembly of `flink:1.20-java17` confirmed `RocksDBIncrementalRestoreOperation.<init>` hardcodes `this.useIngestDbRestoreMode = false` and `this.asyncCompactAfterRescale = false` (`iconst_0`, commit `268a30802ed`) — only re-enabled in **`Flink 2.0+`** by `FLINK-35581` (`0cde81ab266`).

---

## 5. Reproducing

```bash
cd docs/experiments/rocksdb-disk-sizing-bench
# Flink 1.20 full 6-scenario suite (~9 min; cleans up cluster on exit)
mkdir -p .lib job shared/checkpoints shared/savepoints
docker run --rm -v "$PWD:/work" flink:1.20-java17 bash -c 'cp /opt/flink/lib/flink-dist-*.jar /work/.lib/'
mkdir -p /tmp/rocksdb-bench-classes
javac --release 17 -cp ".lib/*" -d /tmp/rocksdb-bench-classes src/RocksDbDiskSizingJob.java
jar cfe job/bench.jar RocksDbDiskSizingJob -C /tmp/rocksdb-bench-classes .
rm -rf /tmp/rocksdb-bench-classes .lib
./run-bench.sh

# Flink 2.0 6 -> 12 async-compaction A/B test (~3 min)
mkdir -p .lib job shared/checkpoints shared/savepoints
docker run --rm -v "$PWD:/work" flink:2.0-java17 bash -c 'cp /opt/flink/lib/flink-dist-*.jar /work/.lib/'
mkdir -p /tmp/rocksdb-bench-v2
javac --release 17 -cp ".lib/*" -d /tmp/rocksdb-bench-v2 src/RocksDbDiskSizingJobV2.java
jar cfe job/bench-v2.jar RocksDbDiskSizingJobV2 -C /tmp/rocksdb-bench-v2 .
rm -rf /tmp/rocksdb-bench-v2 .lib
./run-cleanup-flink20.sh
```
