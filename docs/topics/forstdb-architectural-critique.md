---
title: "ForStDB Architectural Critique (Flink 2.0–2.4.0)"
category: topic
flink_versions: ["2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-27
sources:
  - sources/flink-2.4-forst-source-audit.md
  - sources/flink-2.4-aec-and-forstfs-audit.md
  - sources/flink-2.4-checkpoint-and-transfer-audit.md
  - sources/flink-2.4-correctness-and-dataloss-audit.md
  - sources/forst-vs-rocksdb-bug-gap-audit.md
  - experiments/forst-commits/CLUSTER_REPORT.md
  - experiments/aec-commits/CLUSTER_REPORT.md
  - experiments/aec-tests/TEST_BLUEPRINT.md
  - sources/flip-473-async-sql-operators.md
  - sources/vldb-2025-flink-disaggregated-state.md
related:
  - topics/disaggregated-state-and-forst.md
  - topics/checkpointing-and-state-overview.md
  - OPEN_QUESTIONS.md
tags: [forst, critique, rocksdb, disaggregated-state, compaction, savepoints, rescaling, s3, flink-2.4]
---

# ForStDB Architectural Critique (`apache/flink` `release-2.4.0`)

> **Executive thesis:** ForStDB (`ForStStateBackend`) retrofits a POSIX-native C++ RocksDB fork onto remote object storage via a Java filesystem shim and async callback runtime. Direct inspection of `apache/flink` **`release-2.4.0`** proves that ForSt **does not eliminate local disk reliance or RocksDB's core operational painpoints**—instead, it pays **both** local-LSM taxes and remote-storage taxes simultaneously.

## 1. Where ForStDB Actually Wins (Fair Baseline)
- **Conditional zero-copy incremental checkpoints:** When `primary-dir` sits directly under checkpoint `shared/` on the same `FileSystem` URI using `FsCheckpointStorageLocation`, `ReusableDataTransferStrategy` hands SST ownership to the JobManager (`giveUpOwnership`) without re-uploading SSTs.
- **No TB-scale local disk capacity hard wall (for async operators):** Primary SSTs live on remote DFS/S3 rather than being strictly capped by local SSD capacity.
- **Fast same-job failover startup:** TaskManagers avoid bulk-downloading TB of SSTs before switching to `RUNNING`.

## 2. Why ForSt Still Relies Heavily on Local Disk & RocksDB
1. **Compaction STILL runs inside TaskManagers (`FLIP-430` absent in `2.4.0`):** Zero remote-compaction classes exist in `apache/flink` `release-2.4.0`. Every TaskManager still suffers **10×–30× LSM write amplification, L0 write stalls, CPU spikes, and I/O contention**.
2. **Synchronous double-write on every SST flush & compaction (`CachedDataOutputStream.java:70-125`):** Every byte written to a new SST is written **synchronously to BOTH local SSD (`cacheOutputStream`) AND remote S3/DFS (`originOutputStream`)** on `write`, `flush`, `sync`, and `close`. Local disk write I/O is never removed.
3. **Local disk cache fills the TaskManager disk by default (`ForStOptions.java:118-137`, `FileBasedCache.java:224-230`):** `state.backend.forst.cache.reserve-size` defaults to `256 MiB`, consuming all remaining local disk space. Meanwhile, restored remote SSTs sit in a cold LRU link until `access-before-promote` (`6` by default; restored files start at `4`) triggers async local download on a hardcoded 4-thread pool.
4. **Silent SQL & DataStream fallbacks drop straight onto local disk (`ForStOptions.java:68-78`, `FLIP-473` audit):**
   - `state.backend.forst.sync.enforce-local` defaults to **`true`**.
   - Only **6 SQL ExecNodes** support `table.exec.async-state.enabled` (unchanged from `2.0.0` through `2.4.0`), and **MiniBatch** (agg/join/dedup), **`DataView`/`COUNT(DISTINCT)`**, **Session windows**, **ProcTime dedup**, **keep-first rowtime dedup**, and **Retract/UpdateFast(N>1) Top-N** silently fall back to sync State V1 (`ForStSyncKeyedStateBackend` on local disk). Interval Join, Temporal Join, Over Agg, and CEP remain 100% sync.

## 3. Structural Runtime & Object-Store Flaws (`release-2.4.0`)
1. **Global `synchronized` monitor held across blocking remote S3 RPCs (`ForStFlinkFileSystem.java:188-410`):** `create`, `open`, `exists`, `getFileStatus`, `listStatus`, `delete`, `rename`, and `link` are all `public synchronized` on one instance while issuing blocking `delegateFS` calls—serializing concurrent threads behind slow S3 requests.
2. **Serial N+1 remote `HEAD` storm (`FLINK-42064`, unfixed on `master`) + JM stale-file race (`ForStFlinkFileSystem.java:258-407`, `FileBackedMappingEntrySource.java:65-86`, `FileMappingManager.java:202-303`):** `listStatus()` linearly scans `mappingTable` (`O(N)`) and calls uncached `delegateFS.getFileStatus()` per SST inside the global lock—and `FileBackedMappingEntrySource.getSize()` fires extra `HEAD`s on `open()` and `toStateHandle()`. Live Docker MinIO measurements (`Flink 2.4.0` + `forstjni 0.1.8`) prove **`10 × N + 1` serial HTTP `HEAD`s + `2 × N` `GET`s** per `DB::Open` (`N=500`: `5,001` `HEAD` + `1,000` `GET`; `N=100` @ `+15 ms` RTT: **`20.9s` serial stall**; `P=256 × 500` SSTs = **`1.54M` S3 RPCs**), plus `1 × N` `HEAD`s on every checkpoint's `enableFileDeletions(false)`. Caching is structurally blocked by `FLINK-37686`'s reliance on `FileNotFoundException` to prune JM-deleted `NOT_OWNED` entries. See [FLINK-42064 Audit & Benchmark](../sources/flink-42064-s3-metadata-storm-audit.md). Meanwhile, `deleteFileOrDirectory()` never deletes remote directories (`FLINK-37442` `TODO`).
3. **Every watermark & checkpoint barrier hard-drains AEC to `0` (`AbstractAsyncStateStreamOperator.java:83`, `EpochManager.java:128-136`, `AbstractAsyncKeyOrderedStreamOperator.java:256-260`):**
   - `SERIAL_BETWEEN_EPOCH` is hardcoded; every watermark (default 200ms) calls `drainInflightRecords(0)`.
   - `prepareSnapshotPreBarrier()` also calls `drainInflightRecords(0)` synchronously on the task thread rather than snapshotting in-flight futures.
4. **Hot-key serialization collapse & +100ms timeout jitter (`AsyncExecutionController.java:56, 75-81, 260-306`):** `KeyAccountingUnit` restricts every key to 1 active in-flight record, collapsing skewed-key concurrency to 1 and backpressuring the whole subtask; `DEFAULT_BUFFER_TIMEOUT_CHECK_INTERVAL` is hardcoded to `100ms`.
5. **Ongoing native C++ & remote stream leak surface (`master` Oct–Dec 2026):** Late-2026 fixes still patch native leaks (`FLINK-40327` `ReadOptions`, `FLINK-40952` temp restore `DBOptions`) and leaked remote S3 streams (`FLINK-40644`, `FLINK-40645`).

## 4. Savepoint & Rescale Regressions vs. RocksDB
1. **Savepoints are native-only, ALWAYS full-copy, and lock file deletions (`ForStStateBackend.java:638-640`, `ForStNativeFullSnapshotStrategy.java:153-299`, `DataTransferStrategyBuilder.java:62-75`):**
   - No canonical savepoint → breaks `RocksDB ↔ ForSt` / `HashMap ↔ ForSt` migration and breaks **State Processor API**.
   - `NO_SHARING` forces `CopyDataTransferStrategy` while holding `db.disableFileDeletions()` for the entire transfer.
   - Default `NO_CLAIM` savepoint restore (`DataTransferStrategyBuilder.java:128-137`, `CopyDataTransferStrategy.java:250-284`) streams every byte in 64 KB chunks through the TaskManager JVM (`S3 → TM → S3 + local cache`) with zero fast-duplication.
2. **Back-to-back rescales degrade to key-by-key RocksDB iterator copy over S3 (`ForStIncrementalRestoreOperation.java:680-725, 892-930`):** When a handle's SSTs still contain out-of-range keys from a prior uncompacted scale-out (`allInRange() == false`), ForSt skips `clip/ingest` and falls back to `copyToBaseDBUsingTempDBs()`, iterating key-by-key via `ForStIteratorWrapper` + `WriteBatch`. Unlike RocksDB (`RocksDBConfigurableOptions.java:323`), `flink-statebackend-forst` (`master` `f3753791160`) **does not even implement `incremental-restore-async-compact-after-rescale`**, leaving straddling SSTs uncompacted on S3 indefinitely (`use-delete-files-in-range` also defaults to `false`).

## 5. Data Correctness & Data-Loss Risk Surface (`release-2.4.0` + 2024–2026 Bugs)
1. **Publish-before-close cache corruption race (`CachedDataOutputStream.java:113-127`):** Calls `putIntoCache(size)` (publishing `EntryStatus.LOADED` to concurrent readers) *before* `cacheOutputStream.close()` flushes local disk buffers.
2. **Irreversible `giveUpOwnership()` split-brain (`ReusableDataTransferStrategy.java:56-70`, `ForStIncrementalSnapshotStrategy.java:181-185`, `MappingEntry.java:147-150`):** Ownership flips to `NOT_OWNED` with no abort rollback—leaking remote SSTs on checkpoint failure and allowing JM to delete live SSTs out from under ForSt (`FLINK-37686`).
3. **Silent record overwrite & key-lock corruption under `pipeline.object-reuse` (`AsyncKeyOrderedProcessing.java:63-68`, `OperatorChain.java:721, 966`, `KeyAccountingUnit.java:46-58`):** Deferred `RECORD_ORDER` callbacks capture uncopied mutable records/keys when chained via `ChainingOutput`.
4. **41.7% bug-fix commit density in ForSt vs. 30.3% in RocksDB vs. 14.4% in AEC:** Full diff+Jira censuses across all three subsystems (`702` unique commits indexed in LanceDB) prove **`58 / 139` (`41.7%`)** real bugs in `flink-statebackend-forst` (`2024–2026`) vs. **`151 / 499` (`30.3%`)** in 10-year `flink-statebackend-rocksdb` vs. only **`14 / 97` (`14.4%`)** in `flink-runtime/asyncprocessing` (zero AEC bugs since Jan 2025). ForSt has **2.9× the bug density of AEC**, **2.25× the data-loss rate of RocksDB** (`3.6%` vs `1.6%`), and **1.70× the crash rate** (`19.4%` vs `11.4%`, dominated by the POSIX-on-object-store shim: `FLINK-37437` ×6, `37686`, `38567`, `40931`, `40644`) — isolating ForSt's POSIX-on-S3 RocksDB fork (not async execution itself) as the primary reliability liability. See [ForSt 139-Commit Report](../experiments/forst-commits/CLUSTER_REPORT.md), [AEC 97-Commit Report](../experiments/aec-commits/CLUSTER_REPORT.md), and [Correctness & Data-Loss Audit](../sources/flink-2.4-correctness-and-dataloss-audit.md).
5. **Copy-paste fork drift leaves post-2024 RocksDB fixes unported (`master` `f3753791160`):** Because `flink-statebackend-forst` duplicates 100+ RocksDB Java files, **5 source-verified RocksDB bugs** remain live in ForSt: `FLINK-38415` (auto-compaction still enabled on temp IngestDB restore instances), `FLINK-40584` (`ForStSyncMapState` advances invalid iterator after `remove()` and never clears inherited `ReadOptions` seek bounds), `FLINK-35580` (`ForStDBWriteBatchWrapper.cancelled` is dead code + migration registers wrong wrapper), `FLINK-39923` (`ForStNativeMetricMonitor` leaks JNI `shared_ptr<Statistics>` on close), and `FLINK-35556` (`ForStSharedResourcesFactory.SLOT_SHARED_MANAGED` still passes `false`). Separately, `FLINK-40297` (FLIP-527 migration hook) is unported and async ForSt lacks value migration completely. See [ForSt vs. RocksDB Bug Gap Audit](../sources/forst-vs-rocksdb-bug-gap-audit.md).

## 6. Primary Source Citation Index (`release-2.4.0`)

| Claim | Exact Primary Evidence |
| :--- | :--- |
| Native-only savepoints | `ForStStateBackend.java:638-640` |
| Savepoint full copy + `disableFileDeletions()` | `ForStIncrementalSnapshotStrategy.java:139-142`, `ForStNativeFullSnapshotStrategy.java:153-299`, `DataTransferStrategyBuilder.java:62-75` |
| `NO_CLAIM` restore 64 KB TM byte-copy | `DataTransferStrategyBuilder.java:128-137`, `CopyDataTransferStrategy.java:250-284` |
| Key-by-key rescale fallback (`allInRange() == false`) | `ForStIncrementalRestoreOperation.java:560-600, 680-725, 892-930` |
| Synchronous local+remote double-write | `CachedDataOutputStream.java:70-125` |
| Global `synchronized` FS lock & unfixed `FLINK-42064` N+1 `HEAD` storm | `ForStFlinkFileSystem.java:188-410`, `FileMappingManager.java:202-303`, [FLINK-42064 Audit](../sources/flink-42064-s3-metadata-storm-audit.md) |
| Watermark & checkpoint barrier drain to `0` | `AbstractAsyncStateStreamOperator.java:83`, `EpochManager.java:128-136`, `AbstractAsyncKeyOrderedStreamOperator.java:256-260` |
| Hot-key serialization & +100ms timeout check | `AsyncExecutionController.java:56, 75-81, 260-306` |
| Stalled 6-operator SQL coverage & silent fallbacks | `StreamExecGroupAggregate/WindowAggregate/Join/Deduplicate/Rank.java`, `AggregateUtil.scala:1190-1203`, `WindowUtil.scala:378-391` |
| `FLIP-430` absent & late-2026 leaks | `apache/flink` `release-2.4.0` tree; `master` commits `0edbffc5`, `8fc9538b`, `44bdd917`, `89265005` |
| Unported post-fork RocksDB bugs (`FLINK-38415`, `40584`, `35580`, `39923`, `35556`) | `ForStIncrementalRestoreOperation.java:944-980`, `ForStSyncMapState.java:664-674`, `ForStDBWriteBatchWrapper.java:65-170`, `ForStHandle.java:151-155`, `ForStNativeMetricMonitor.java:141-147`, `ForStSharedResourcesFactory.java:39` (`master` `f3753791160`) |
| 41.7% ForSt bug density (`58/139` vs. `151/499` RocksDB vs. `14/97` AEC) | [ForSt 139-Commit Report](../experiments/forst-commits/CLUSTER_REPORT.md), [AEC 97-Commit Report](../experiments/aec-commits/CLUSTER_REPORT.md) (`master` `f3753791160`) |
