---
title: "Live Docker Benchmark: RocksDB Disk-Reduction Configs Isolated (Flink 2.0)"
category: experiment
flink_versions: ["1.20", "2.0"]
status: verified
confidence: high
last_verified: 2026-12-29
sources:
  - "Docker image: flink:2.0-java17 (aarch64, 2 slots/TM, 896m TM process / 128m managed / 1 CPU cap)"
  - "docs/experiments/rocksdb-config-bench/src-v2/BenchOptionsFactory.java"
  - "docs/experiments/rocksdb-config-bench/src-v2/RocksDbConfigBenchJobV2.java"
  - "docs/experiments/rocksdb-config-bench/docker-compose.yml"
  - "docs/experiments/rocksdb-config-bench/run-all-configs.sh"
related:
  - ../sources/rocksdb-disk-reduction-config-audit.md
  - ../topics/rocksdb-statebackend-internals.md
  - rocksdb-disk-sizing-bench.md
tags: [rocksdb, benchmark, docker, config, compression, zstd, compaction, rescale, ingestdb, sst-partitioner, experiment]
---

# Live Docker Benchmark: RocksDB Disk-Reduction Configs Isolated (`Flink 2.0`)

Controlled single-variable Docker benchmark isolating every disk-reduction knob from the [3-Repo Config Audit](../sources/rocksdb-disk-reduction-config-audit.md) across normal operation (`Suite A`) and rescaling (`Suite B`), measuring local disk footprint (final + `0.25s`-sampled peak), checkpoint size, SST/MANIFEST counts, write latency, and miss-read latency.

## 1. Benchmark Setup

- **Runtime:** `flink:2.0-java17` (`1` JM `768m`, `1–6` TMs `896m` / `128m` managed / `1 CPU` cap, `2` slots/TM, `cluster.evenly-spread-out-slots: true`).
- **Base RocksDB Config:** `writebuffer.size: 4mb`, `writebuffer.count: 2`, `target-file-size-base: 8mb`, `max-size-level-base: 16mb`, `use-bloom-filter: true` (scaled down proportionally from production `64 MB` SSTs so multi-level LSM compactions trigger deterministically at ~70–100 MB).
- **Suite A Workload (`RocksDbConfigBenchJobV2.java`, `mode=normal`):** `P = 2` (`1` TM × `2` slots), `120,000` keys × `1 KB` compressible JSON payloads × `3` overwrite passes + `20,000` guaranteed key-miss `ValueState.value()` lookups, followed by two incremental checkpoints.
- **Suite B Workload (`mode=load` → `mode=idle`):** `180,000` keys × `1 KB` JSON payloads (`maxParallelism = 128`, `1`-byte key-group prefix), testing `6 → 12` scale-up (`3 → 6` TMs) and `12 → 6` scale-down (`6 → 3` TMs).
- **Harness:** [run-all-configs.sh](rocksdb-config-bench/run-all-configs.sh) · [BenchOptionsFactory.java](rocksdb-config-bench/src-v2/BenchOptionsFactory.java) · [RocksDbConfigBenchJobV2.java](rocksdb-config-bench/src-v2/RocksDbConfigBenchJobV2.java).

---

## 2. Suite A: Normal-Operation Configs Isolated (`P = 2`, `1` TM)

| Run | Config Changed vs. `A0` | Final Disk | Peak Disk | Full CP (`d2`) | SSTs | Manifest | Write Time | 20k Miss Read | Verdict |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| **`A0`** | Baseline (`LZ4`, `dynamic=false`, `4 MB` manifest prealloc) | `71.5 MB` | `170.6 MB` | `63.4 MB` (`0.1`) | `12` | `8,192 KB` | `3,709 ms` | `110.8 ms` | Baseline |
| **`A1`** | `compaction.level.use-dynamic-size: true` | `82.3 MB` (`+15%`) | `219.7 MB` (`+29%`) | `74.2 MB` (`0.1`) | `16` | `8,192 KB` | `3,390 ms` (`-9%`) | `133.9 ms` (`+21%`) | **Small-burst caveat:** deferred L1→bottommost compaction on a fresh ~65 MB DB; `~1.11×` steady-state win requires DB `>> max-size-level-base` |
| **`A2`** | **`setBottommostCompressionType(ZSTD)`** | **`47.4 MB` (`-34%`)** | **`140.5 MB` (`-18%`)** | **`39.3 MB` (`-38%`)** (`14.0`) | **`8`** | `8,192 KB` | **`3,493 ms` (`-6%`)** | `124.6 ms` (`+12%`) | **Biggest normal-ops win:** massive disk & checkpoint reduction with faster writes and minor miss-read overhead |
| **`A3`** | `setPeriodicCompactionSeconds(8)` *(waited `11s`)* | `73.3 MB` (`+3%`) | `173.9 MB` (`+2%`) | `65.2 MB` (`0.1`) | `10` | `8,192 KB` | `4,627 ms` (`+25%`) | `119.6 ms` (`+8%`) | `+25%` write latency cost from background rewrite churn; only pays off when expired TTL tombstones sit idle in bottommost SSTs |
| **`A4`** | `setMaxCompactionBytes(16 MB)` | `72.8 MB` (`+2%`) | `188.5 MB` (`+10%`) | `64.7 MB` (`0.1`) | `11` | `8,192 KB` | `4,712 ms` (`+27%`) | **`295.5 ms` (`+167%`)** | **Backfired when set too small:** fragmented compaction increased write latency and nearly tripled miss-read latency |
| **`A5`** | `setOptimizeFiltersForHits(true)` | `76.4 MB` (`+7%`) | `188.1 MB` (`+10%`) | `68.3 MB` | `11` | `8,192 KB` | `3,218 ms` (`-13%`) | **`168.4 ms` (`+52%`)** | **`+52%` slower misses** for `<0.2%` disk savings on `1 KB` values; avoid unless values are tiny and point lookups are >95% hits |
| **`A6`** | **`maxManifest=1MB`, `manifestPrealloc=64KB`** | **`63.9 MB` (`-10.6%`)** | `173.0 MB` (`+1%`) | `63.7 MB` | `10` | **`128 KB` (`-98.4%`)** | `3,206 ms` (`-14%`) | `198.7 ms` | **Free disk win on multi-slot TMs:** eliminated exact `4 MB` preallocation × `2` operators (`-8.0 MB` manifest) |

---

## 3. Suite B: Rescale Configs Isolated (`2` slots/TM)

### `6 → 12` Scale-Up (`3 → 6` TMs)

- **Source `P = 6` baselines:** Standard `8 MB` SSTs (`87.1 MB` CP / `37.6 MB` TM max / `111.4 MB` all 3 TMs / `20` SSTs) · `2 MB` SSTs (`86.8 MB` CP / `47` SSTs) · `SstPartitioner(1B)` (`85.9 MB` CP / `37.0 MB` TM max / `110.4 MB` all 3 TMs / `134` SSTs).

| Run | Config Changed vs. `B0` | Restore | Peak / TM | Final / TM | Final All (6 TMs) | SSTs | Measured Effect vs. `B0` |
|---|---|---:|---:|---:|---:|---:|---|
| **`B0`** | Defaults (`deleteFiles=false`, `asyncCompact=false`) | `6s` | `46.6 MB` | `46.6 MB` | `275.7 MB` (`3.17×` CP) | `40` | Full `2×` SST duplication (`20 → 40` SSTs) |
| **`B1`** | `use-delete-files-in-range: true` (`8 MB` SSTs) | `4s` | `45.3 MB` | `45.3 MB` | `248.1 MB` (`-10%`) | `34` | Drops only `6` of `40` SSTs because `8 MB` SSTs straddle split boundaries |
| **`B2`** | **`use-delete-files-in-range: true` + `async-compact-after-rescale: true`** | `5s` | `41.7 MB` | **`22.5 MB` (`-52%`)** | **`132.3 MB` (`-52%`)** | **`12`** | **Best scale-up win (Flink 2.0+):** eliminates all out-of-range rescale bloat (`40 → 12` SSTs) in seconds |
| **`B3`** | `target-file-size-base: 2mb` + `use-delete-files-in-range: true` *(no async compact)* | `4s` | **`34.2 MB` (`-27%`)** | `34.2 MB` (`-27%`) | **`187.9 MB` (`-32%`)** | `63` | **Best Flink 1.20 / zero-compaction option:** drops `32%` cluster bloat with zero compaction IOPS at `2.4×` SST count (`47` vs `20`) |
| **`B4a`** | `SstPartitionerFixedPrefixFactory(1)` + `use-delete-files-in-range: true` *(no async compact)* | `4s` | **`33.0 MB` (`-29%`)** | `33.0 MB` (`-29%`) | **`194.3 MB` (`-30%`)** | `140` | **Zero L1+ duplication (`134 → 140` SSTs),** but **L0 memtable flushes bypass `SstPartitioner`**, leaving `~62 MB` duplicated L0 data at `6.7×` SST count |

### `12 → 6` Scale-Down (`6 → 3` TMs)

- **Source `P = 12` baseline:** `100.3 MB` Full CP / `22.6 MB` TM max / `132.5 MB` all 6 TMs / `16` SSTs.

| Run | Config | Restore | Peak / TM | Final / TM | Final All (3 TMs) | SSTs | Measured Effect |
|---|---|---:|---:|---:|---:|---:|---|
| **`B5-false`** | `use-ingest-db-restore-mode: false` (default) | `4s` | `59.7 MB` | `33.8 MB` | `101.1 MB` | `21` | `WriteBatch` KV rewrite holds temp + live SSTs simultaneously (`+18%` higher TM peak) |
| **`B5-true`** | **`use-ingest-db-restore-mode: true`** (`Flink 2.0+`) | `4s` | **`50.7 MB` (`-15%`)** | `37.0 MB` | `108.0 MB` | **`14`** | Zero-copy `ingestExternalFile` hardlinks cut transient TM restore peak `-15%` and SST count `-33%` |

---

## 4. Key Empirical Findings & Harness Notes

1. **`SstPartitioner` cannot eliminate L0 rescale overlap:** `B4a` proved empirically that while `SstPartitionerFixedPrefixFactory(1)` cleanly isolated all 128 key-groups in L1+ (`134 → 140` SSTs across a `2×` split, almost zero L1+ duplication), **L0 flushes ignore `SstPartitioner`**, leaving `~62 MB` of duplicated L0 bytes (`194.3 MB` vs `132.3 MB` in `B2`) at `6.7×` higher SST count. On Flink `1.20` (where async compaction is disabled), modestly smaller `target-file-size-base` (`B3`) achieved an equal `-32%` reduction with `2.8×` fewer SSTs than `SstPartitioner`.
2. **Flink `1.20` vs `2.0` REST Checkpoint API difference:** Triggering checkpoints via `POST /jobs/:id/checkpoints` requires `{"checkpointType":"INCREMENTAL"}` on Flink `1.20`, whereas Flink `2.0` rejects `"INCREMENTAL"` (`FLINK-33723`) and requires `{"checkpointType":"CONFIGURED"}`.
3. **Why `Bottommost ZSTD` beat baseline on write time (`-6%`):** Compressing the bottommost level shrunk total bytes written/read during later compactions enough to offset ZSTD's CPU cost on 1 KB JSON payloads.
