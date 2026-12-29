---
title: "Source Audit: RocksDB, FRocksDB & Flink Disk-Reduction Configs (Normal Ops & Rescale)"
category: source
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-29
sources:
  - "apache/flink master (f3753791160): RocksDBConfigurableOptions.java, RocksDBOptions.java, RocksDBResourceContainer.java, RocksDBIncrementalCheckpointUtils.java, RocksIncrementalSnapshotStrategy.java"
  - "apache/flink git history: FLINK-10912, FLINK-33819, FLINK-34050, FLINK-31238, FLINK-35581 (0cde81ab266), FLINK-37668 (7b5936b515f), 268a30802ed"
  - "frocksdb (FRocksDB-6.20.3 & origin/FRocksDB-8.10.0): options.h, advanced_options.h, sst_partitioner.h, filter_policy.cc"
  - "facebook/rocksdb main (677ec6f6c): options.h, advanced_options.h, table_properties_collectors.h, ribbon_config.h"
related:
  - ../topics/rocksdb-statebackend-internals.md
  - ../experiments/rocksdb-config-bench.md
  - ../experiments/rocksdb-disk-sizing-bench.md
tags: [rocksdb, frocksdb, config, disk-sizing, compaction, rescale, compression, source-audit]
---

# Source Audit: RocksDB, FRocksDB & Flink Disk-Reduction Configs

Direct 3-repository source audit across `apache/flink` (`master` `f3753791160`), `frocksdb` (`FRocksDB-6.20.3` used by Flink `1.20`, and `origin/FRocksDB-8.10.0` used by Flink `2.0+`), and upstream `facebook/rocksdb` (`main` `677ec6f6c`) cataloging every configuration knob that reduces local disk footprint during normal operation and rescaling, why Flink keeps each disabled by default, and hidden traps in the Flink/FRocksDB layer.

---

## 1. Normal-Operation Disk-Reduction Configs

| # | Config / JNI Setter | Flink Version Availability | Default in Flink | Disk Mechanism & Effectiveness | Trade-Off & Why Flink Does Not Enable by Default |
|---|---|---|---|---|---|
| 1 | `ColumnFamilyOptions.setBottommostCompressionType(ZSTD)` *(keep `LZ4` on upper levels)* | `1.20+` (Java `RocksDBOptionsFactory` only; no YAML key) | `NO_COMPRESSION` / inherits `LZ4` (`SNAPPY`) | Recompresses the bottommost level (~85–90% of DB bytes) with ZSTD while keeping hot L0/L1 flushes on fast LZ4. Cuts JSON/text/protobuf disk & checkpoints **~30–40%**. | Higher CPU during bottommost compaction and cold reads; zero benefit on already-compressed/random binary values. Flink avoids assuming payload compressibility (`RocksDBResourceContainer.java`). |
| 2 | `state.backend.rocksdb.compaction.level.use-dynamic-size` | `1.20+` | **`false`** *(Flink explicitly overrides FRocksDB 8.10's C++ `true` default at `RocksDBResourceContainer.java:391`)* | Dynamically sizes L1..L(n-1) relative to bottommost level (`10×` multiplier), bounding steady-state LSM space amplification to **`~1.11×`** on large multi-level DBs (`>> max-size-level-base`). | Preserved `false` for backward compatibility (`FLINK-10912` / existing checkpoint/compaction behavior) and because on small/fresh DBs it can defer compaction until bottommost thresholds grow (empirically confirmed in `A1` of [rocksdb-config-bench.md](../experiments/rocksdb-config-bench.md)). |
| 3 | `state.backend.rocksdb.compaction.filter.periodic-compaction-time` *(or `setPeriodicCompactionSeconds()`)* | **YAML broken on `1.20` & `2.0.0`!** Fixed in **`Flink 2.1+`** (`FLINK-37668`, `7b5936b515f`). Use Java `RocksDBOptionsFactory` on `1.20–2.0`. | Disabled (`0` / `30d` RocksDB default) | Forces cold bottommost SSTs older than `T` seconds to recompact, purging expired State TTL entries and post-rescale dead keys without waiting for write overlap. | Rewrites cold SSTs even when no keys expired, adding sustained write/compaction I/O and re-uploading rewritten SSTs in the next incremental checkpoint. `FLINK-37668` discovered the YAML option was omitted from `CANDIDATE_CONFIGS` and `RocksDBResourceContainer` until Apr 2025. |
| 4 | `ColumnFamilyOptions.setMaxCompactionBytes(bytes)` | `1.20+` (Java `RocksDBOptionsFactory` only) | `25 × target_file_size_base` (`~1.6 GB` at default `64 MB`) | Caps how many bytes a single subcompaction/compaction job can rewrite at once, limiting transient peak disk spikes during large bottommost merges. | Setting it too small causes fragmented multi-pass compactions, higher read amplification, and worse write stalls (`+167%` miss latency when set to `16 MB` in `A4`). Must be tuned proportional to `target_file_size_base` (e.g., `4–10×`). |
| 5 | `ColumnFamilyOptions.setOptimizeFiltersForHits(true)` | `1.20+` (Java `RocksDBOptionsFactory` only) | `false` | Skips generating Bloom filter blocks for the bottommost level (~90% of keys), saving ~10 bits/key of SST & BlockCache space. | Every key-miss point lookup must read the bottommost data block from disk/cache (`+52%` miss latency in `A5`). On `≥ 1 KB` values, filter savings are `<0.2%` of disk—only meaningful for tiny values (`< 64 B`) with >95% hit rates. |
| 6 | `DBOptions.setMaxManifestFileSize()` + `setManifestPreallocationSize()` | `1.20+` (Java `RocksDBOptionsFactory` only) | `1 GB` max / **`4 MB` prealloc per DB** (`RocksDB` default) | Shrinks `MANIFEST-*` file preallocation (`4 MB` → `64 KB`) and rotation threshold (`1 GB` → `1–4 MB`). Eliminates `~4 MB` wasted per RocksDB instance (`slots × stateful_operators` per TM). | Slight extra `MANIFEST` rotation frequency under extreme SST churn; negligible impact for typical Flink workloads (`-98.4%` manifest disk in `A6`). |

---

## 2. Rescale Disk-Reduction Configs

| # | Config / JNI Setter | Flink Version Availability | Default in Flink | Disk Mechanism & Effectiveness | Trade-Off & Why Flink Does Not Enable by Default |
|---|---|---|---|---|---|
| 7 | `state.backend.rocksdb.rescaling.use-delete-files-in-range` | `1.19+` / `1.20+` / `2.0+` | **`false`** | Calls RocksDB's O(1) `deleteFilesInRanges()` during incremental rescale restore to unlink SSTs lying **strictly outside** the subtask's new key-group range before DB open. | Marked `@Experimental` (`FLINK-33819`, `FLINK-34050`); ineffective on SSTs that straddle key-group boundaries unless paired with smaller SSTs, `SstPartitioner`, or async compaction (`-10%` alone at `8 MB` SSTs vs. `-32%` at `2 MB` SSTs in `B1` vs. `B3`). |
| 8 | `state.backend.rocksdb.incremental-restore-async-compact-after-rescale` | **Hardcoded `false` (`iconst_0`, `268a30802ed`) in `1.19–1.20`!** Active only in **`Flink 2.0+`** (`FLINK-35581`, `0cde81ab266`). | **`false`** | Schedules a background `CompactRange` immediately after rescale restore to strip all remaining out-of-range keys from boundary-straddling SSTs. Eliminates `~52%` of cluster disk bloat on `6 → 12` (`B2`). | Triggers a brief post-restore compaction CPU/IOPS & transient disk spike (old + new SSTs exist concurrently during the rewrite; `+19–47%` brief peak before dropping `-52%`) and invalidates shared pre-rescale SST handles for the next checkpoint. |
| 9 | `state.backend.rocksdb.use-ingest-db-restore-mode` | **Hardcoded `false` (`iconst_0`, `268a30802ed`) in `1.19–1.20`!** Active only in **`Flink 2.0+`** (`FLINK-35581`). | **`false`** | On multi-handle merges (scale-down / non-multiple rescale), uses RocksDB `ingestExternalFile()` (POSIX hardlink move) instead of iterating every KV pair into a `WriteBatch`. Cuts `12 → 6` TM restore peak **`-15%`** and SST count `-33%` (`B5`). | Historically disabled in `1.19–1.20` due to rescaling correctness bugs fixed in `FLINK-31238` / `FLINK-35581`; leaves slightly more dead/overlapping SST bytes until later compaction compared to a full `WriteBatch` rewrite (`37.0 MB` vs `33.8 MB` final in `B5`). |
| 10 | `state.backend.rocksdb.compaction.level.target-file-size-base` (smaller SSTs) **OR** `ColumnFamilyOptions.setSstPartitionerFactory(new SstPartitionerFixedPrefixFactory(keyGroupPrefixBytes))` | `1.20+` (`target-file-size-base` YAML; `SstPartitionerFixedPrefixFactory` Java `RocksDBOptionsFactory`) | `64 MB` / `null` (unpartitioned) | Reduces how many SSTs straddle key-group boundaries so O(1) `deleteFilesInRanges()` drops more files with **zero** compaction IOPS (`-30%` to `-32%` on `6 → 12` in `B3`/`B4a`). `keyGroupPrefixBytes` is `1` for `maxParallelism <= 256`, `2` for `> 256`. | **File-count explosion:** `SstPartitioner(1B)` multiplies SST count by **`6.7×`** (`134` vs `20` in `B4a`), increasing file descriptors, `MANIFEST` size, and checkpoint metadata RPCs. Critically, **L0 memtable flushes bypass `SstPartitioner`**, so uncompacted L0 SSTs still duplicate across splits. |

---

## 3. Verified Source Traps & Upstream Gaps (Do NOT Use / Not Available)

1. **`BlobDB` (`ColumnFamilyOptions.setEnableBlobFiles(true)` in `FRocksDB-8.10.0` / Flink `2.0+`) — CHECKPOINT AMPLIFICATION TRAP:**
   - `RocksIncrementalSnapshotStrategy.java:421` (`uploadSstFiles`) only treats files ending in `.sst` (`SST_FILE_SUFFIX`) as shared incremental state handles; all other files (including `.blob` files generated by BlobDB) are classified into `miscFiles` and **re-uploaded 100% on every single incremental checkpoint**, destroying incremental checkpoint efficiency.
2. **`state.backend.rocksdb.restore-overlap-fraction-threshold: 1.0` — DOES NOT OPEN EMPTY BASE DB:**
   - In `RocksDBIncrementalCheckpointUtils.java:492`, `chooseTheBestStateHandleForInitial()` initializes `bestHandlePos = 0` (always selecting at least the first handle even when overlap is below threshold) on `Flink 1.20–2.5`. Raising the threshold to `1.0` does not force a clean empty base DB.
3. **`state.backend.rocksdb.compaction.filter.periodic-compaction-time` YAML Bug (`FLINK-37668`, `7b5936b515f`):**
   - Present in `RocksDBConfigurableOptions` docs/code prior to `Flink 2.1`, but omitted from `CANDIDATE_CONFIGS` and never applied in `RocksDBResourceContainer` until `Flink 2.1+`. On `1.20` and `2.0.0`, configure via `RocksDBOptionsFactory.createColumnOptions()` calling `currentOptions.setPeriodicCompactionSeconds(sec)`.
4. **Upstream `facebook/rocksdb` (`677ec6f6c`) Disk Features Missing from `FRocksDB-8.10.0` JNI:**
   - **`CompactOnDeletionCollectorFactory`:** Not exposed in `FRocksDB-8.10.0` Java JNI (cannot auto-compact SSTs with high tombstone density from deletes/retractions).
   - **`RibbonFilterPolicy`:** Present in Java headers, but `FilterPolicy.createFilter()` returns `null` / unimplemented in `FRocksDB-8.10.0` (cannot replace Bloom filters for ~30% smaller filter footprint).
   - **`preclude_last_level_data_seconds` / tiered storage & auto-tuned `MANIFEST` compaction:** Present in upstream RocksDB `9.x/10.x`, absent in `FRocksDB-8.10.0`.
