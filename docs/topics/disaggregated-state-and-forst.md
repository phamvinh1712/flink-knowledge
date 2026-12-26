---
title: Disaggregated State & ForSt Architecture
category: topic
flink_versions: ["2.0", "2.1", "2.2", "2.3", "2.4"]
status: verified
confidence: high
last_verified: 2026-12-26
sources:
  - sources/flip-423-disaggregated-state.md
  - sources/vldb-2025-flink-disaggregated-state.md
  - sources/flink-2.4-forst-source-audit.md
  - sources/flip-473-async-sql-operators.md
  - sources/flink-2.4-aec-and-forstfs-audit.md
  - sources/flink-2.4-checkpoint-and-transfer-audit.md
related:
  - topics/forstdb-architectural-critique.md
  - topics/checkpointing-and-state-overview.md
  - OPEN_QUESTIONS.md
tags: [disaggregated-state, forst, async-state, aec, state-backend, savepoints, rescaling, compaction, flink-2.0, flink-2.4]
---

# Disaggregated State & ForSt Architecture

## Summary

Introduced in **Apache Flink 2.0** (umbrella **FLIP-423**) and evolved through **Flink 2.4.0**, disaggregated state management decouples compute (TaskManagers) from primary state storage (remote DFS / object storage). It combines three pillars: an **Asynchronous Execution Model & State API** (FLIP-424/425/426/455), the **ForSt ("For Streaming")** disaggregated LSM state store (FLIP-427/428/429/430), and **async-state SQL operators** (FLIP-473).

Direct inspection of `apache/flink` **`release-2.4.0`** confirms that while ForSt dramatically reduces incremental checkpoint uploads (via `ReusableDataTransferStrategy`) and failover download freezes, it remains a **RocksDB-derived LSM engine** (`org.forstdb.RocksDB`) that **still relies heavily on TaskManager local disk, TaskManager-local compaction, full-copy native savepoints, and RocksDB rescale fallbacks**.

## Architecture Overview

```mermaid
flowchart LR
    Rec["Incoming Records"] --> AEC["Async Execution Controller (FLIP-425 / 455)"]
    AEC -->|"StateFuture (FLIP-424)"| Batch["Remote State Grouping / Batching (FLIP-426)"]
    Batch --> ForSt["ForSt State Backend (FLIP-427)"]
    ForSt <-->|"Write-Through + Cold-Link LRU"| Cache["FileBasedCache on Local SSD (FLIP-429)"]
    ForSt <-->|"Primary State & Conditional Reuse (FLIP-428)"| DFS["Remote DFS / Object Store"]
    DFS -.->|"Not shipped in 2.4.0 (WIP)"| Compact["Remote Compaction Workers (FLIP-430)"]
```

## Key Subsystems

### 1. Asynchronous Execution & State APIs (FLIP-424, 425, 426, 455)
- **Why required:** Accessing remote DFS synchronously stalls the TaskManager thread on network RTT (naive blocking remote access degrades throughput by up to ~95%).
- **How it works:** Operators issue non-blocking `StateFuture` requests; the runtime batches concurrent requests across keys (FLIP-426) and continues processing other records while waiting for remote I/O.
- **Checkpointing in-flight requests (FLIP-455):** Operators explicitly declare async state processing so checkpoint barriers cleanly handle in-flight asynchronous state requests.

### 2. ForSt State Store & Transfer Strategies (Verified in `release-2.4.0`)
- **Unified FS layout (FLIP-427):** `ForStFlinkFileSystem` stores primary SST files under `state.backend.forst.primary-dir` (default: `checkpoint-dir`).
- **Conditional zero-copy checkpoints (FLIP-428):** `DataTransferStrategyBuilder.buildForSnapshot` (`DataTransferStrategyBuilder.java:62-119`) only activates `ReusableDataTransferStrategy` (calling `ForStFlinkFileSystem.giveUpOwnership`) when **all** of the following hold:
  1. `sharingFilesStrategy != NO_SHARING` and `forceCopy == false`
  2. `primary-dir` sits directly under checkpoint `shared/` on the exact same `FileSystem` URI
  3. `checkpointStreamFactory.getClass() == FsCheckpointStorageLocation.class` (not even `FsMergingCheckpointStorageAccess` in `2.4.0`)
- **Local disk cache (`FileBasedCache`, FLIP-429):** Enabled by default via `state.backend.forst.cache.reserve-size = 256 MiB` (`ForStOptions.java:118-137`), filling all remaining local disk space above 256 MiB unless capped with `state.backend.forst.cache.size-based-limit`.
- **Remote compaction (`FLIP-430`):** **Not present in `release-2.4.0`** (zero remote-compaction classes in the `apache/flink` tree); LSM compaction still executes inside TaskManagers.
- **Sync compatibility:** `state.backend.forst.sync.enforce-local` defaults to **`true`** (`ForStOptions.java:68-78`), routing synchronous State V1 operators to local disk via `ForStSyncKeyedStateBackend`.

### 3. SQL Operator Adoption (`FLIP-473`, Verified in `2.0.0–2.4.0`)
- Only **6 SQL ExecNodes** support `table.exec.async-state.enabled` (Group Agg, Sliced Window TVF Agg, Regular Join, Window Join, Rowtime Dedup, AppendOnly/FastTop1 Rank), and **zero new async SQL operators were added between `2.0.0` and `2.4.0`**.
- **Critical silent fallbacks:** MiniBatch (agg/join/dedup), `DataView`/`COUNT(DISTINCT)` aggs, Session windows, ProcTime dedup, keep-first insert-only rowtime dedup, and Retract/UpdateFast(N>1) Top-N all silently drop to sync State V1—landing on **local disk** under `sync.enforce-local = true`. Interval Join, Temporal Join, Over Agg, and CEP remain 100% sync. See [FLIP-473 Source Audit](../sources/flip-473-async-sql-operators.md).

---

## Weak Points & Remaining Disk / RocksDB Bottlenecks (Verified in `2.4.0`)

### Why ForSt Still Relies Heavily on Local Disk
1. **Compaction still runs on TaskManagers (`FLIP-430` absent in `2.4.0`):** LSM compaction still runs inside TaskManagers—preserving **10×–30× write amplification, L0 write stalls, CPU spikes, and local/network I/O contention**.
2. **Synchronous double-write on every SST flush & compaction (`CachedDataOutputStream.java:70-125`):** Every byte of a newly flushed or compacted SST is written **synchronously to BOTH local SSD (`cacheOutputStream`) AND remote S3/DFS (`originOutputStream`)** (`write`/`flush`/`sync`/`close`), meaning local disk write I/O is NOT removed—writes pay both local disk and remote storage latency.
3. **Local SSD cache is ON by default and warms slowly (`FileBasedCache.java:41-55, 224-230`):**
   - By default (`cache.reserve-size = 256 MiB`), ForSt aggressively uses the entire TaskManager local disk for cached SSTs.
   - Restored remote SSTs start in the cold LRU link (`accessCount = accessBeforePromote - 2 = 4`) and only queue async download (4 `ForSt-LruLoader` threads) after hitting `access-before-promote` (`6` by default)—leaving hot restored state exposed to ~100× slower remote reads during warm-up.
4. **Sync fallback keeps classic local-disk risk (`sync.enforce-local = true`):** Any unmigrated DataStream/custom `KeyedProcessFunction` or silently fallen-back SQL operator runs on local disk via `ForStSyncKeyedStateBackend`.
5. **Full RocksDB C++/JNI tax & LSM-on-S3 lock/metadata friction (`ForStFlinkFileSystem.java:188-399`):**
   - `ForStFlinkFileSystem` marks `create`/`open`/`exists`/`getFileStatus`/`listStatus`/`delete`/`rename` as **`public synchronized`** while calling blocking `delegateFS` remote RPCs—serializing concurrent threads behind slow S3 calls.
   - `listStatus()` performs a **serial N+1 remote `HEAD` loop** inside the `synchronized` block and lazily catches `FileNotFoundException` for JM-deleted stale entries (`FLINK-37686`).

### AEC Runtime & Disaggregation Failure Modes (`release-2.4.0`)
- **Watermark hard-drain stalls (`AbstractAsyncStateStreamOperator.java:83`, `EpochManager.java:128-136`):** `SERIAL_BETWEEN_EPOCH` is hardcoded; every watermark (default 200ms) calls `drainInflightRecords(0)`, stalling the pipeline on the slowest remote read.
- **Hot-key serialization collapse (`AsyncExecutionController.java:260-269, 291-306`):** `KeyAccountingUnit` limits each key to 1 active in-flight record; skewed keys serialize 1-by-1 in `blockingBuffer` and backpressure the whole subtask.
- **+100ms unconfigurable buffer-timeout jitter & `wait(1)` drain loops (`AsyncExecutionController.java:56, 75-81, 468-477`):** Periodic timeout check interval is hardcoded to `100ms`, and `ForStGeneralMultiGetOperation` disables readahead (`setReadaheadSize(0)`) while running `MapCheck` requests 1-by-1.
- **Network saturation & remote DFS on the live critical path:** Continuous state streaming + cache misses + TaskManager compaction traffic require high-bandwidth NICs (25–100 GbE), and any S3/DFS latency spike stalls live record processing directly. See [AEC & ForStFS Source Audit](../sources/flink-2.4-aec-and-forstfs-audit.md).

---

## Savepoints in ForSt vs. RocksDB (Verified in `2.4.0`)

### Verified Source Mechanics
1. **Native-only (`ForStStateBackend.java:638-640`):** `supportsSavepointFormat` strictly returns `formatType == SavepointFormatType.NATIVE`. Canonical savepoints, full checkpoints after the first (`ForStIncrementalSnapshotStrategy.java:144-151`), changelog state, and file-merging reuse are unsupported.
2. **Savepoints ALWAYS full-copy every SST (`ForStIncrementalSnapshotStrategy.java:139-142`, `ForStNativeFullSnapshotStrategy.java:269-299`, `DataTransferStrategyBuilder.java:62-75`):** `NO_SHARING` resets `PreviousSnapshot` to empty and forces **`CopyDataTransferStrategy`** (`CheckpointedStateScope.EXCLUSIVE`, `forceCopy = true`).
3. **File deletion lock held during full copy (`ForStNativeFullSnapshotStrategy.java:153-185`):** `syncPrepareResources()` flushes memtables (`db.getLiveFiles(true)`) and holds `db.disableFileDeletions()` until the entire async savepoint copy finishes.
4. **Default `--fromSavepoint` restore ALSO forces full copy (`DataTransferStrategyBuilder.java:128-137`):** When restoring across a different job path with default `RecoveryClaimMode.NO_CLAIM`, ForSt selects `CopyDataTransferStrategy`, copying all savepoint SSTs into the new job's remote working directory (reuse requires `CLAIM` mode or same-job failover).

### Remaining / Worse Painpoints
- **Harder backend lock-in than RocksDB:** No canonical savepoint means no portable migration path for `RocksDB ↔ ForSt` or `HashMap ↔ ForSt`.
- **State Processor API incompatibility:** Offline state inspection/patching requires canonical format.
- **TB-scale savepoint copy + blocked file deletion:** Holding `disableFileDeletions()` during full remote copy can bloat remote/local SST storage during long savepoints.

---

## Rescaling (Scale-Up & Scale-Down) vs. RocksDB (Verified in `2.4.0`)

### Verified Source Mechanics (`ForStIncrementalRestoreOperation.java`)
- **Single-handle scale-out (`lines 296-335`):** Restores base DB from handle; since `keyGroupRange` narrowed, runs `clipDBWithKeyGroupRange(...)` (`deleteRange` / `DeleteFilesInRange`).
- **Multi-handle scale-in / scale-out (`lines 350-375, 660-725, 892-930`):**
  - With `useIngestDbRestoreMode = true`, opens a **temporary DB per handle** (`restoreTempDBInstance`), verifies `checkSstDataAgainstKeyGroupRange`, exports clean column families (`checkpoint.exportColumnFamily`), imports them, and runs `clipDBWithKeyGroupRange`.
  - **Key-by-key fallback (`lines 695-720, 919-923, 560-600`):** Any handle where `rangeCheckResult.allInRange()` is **`false`** (i.e., an SST still holds keys outside its proclaimed range—common after a prior scale-out before compaction finishes) is skipped from `ingest` and copied **key-by-key via `ForStIteratorWrapper` + `ForStDBWriteBatchWrapper`**!

### Remaining / Shifted Painpoints
1. **Back-to-back rescales trigger key-by-key iterator copy over remote storage:** A scale-out followed by a scale-in before compaction clears overlapping SSTs fails `allInRange()` and degrades straight into RocksDB's slow key-by-key copy path.
2. **Post-rescale compaction storm still runs on TaskManagers (`FLIP-430` absent in `2.4.0`):** Scale-up leaves dead keys behind range tombstones across all N subtasks; scale-down `ingest` stacks L0/L1 files.
3. **Read & space amplification until compaction completes:** Subtasks scan past range tombstones in shared bloated SSTs, and remote DFS keeps shared files alive via refcounting until every subtask compacts them out.
4. **Remote metadata (`HEAD`/`GET`) storm on startup:** Large rescales open thousands of remote manifests/SST footers concurrently (e.g., `FLINK-42064`).
5. **Cold cache collides with rescale compaction peak:** Empty/cold `FileBasedCache` hits 0% local cache hit rate while tombstone scanning and compaction peak.

---

## Verified Config Keys & Java Classes (`release-2.4.0`)
- Configs (`org.apache.flink.state.forst.ForStOptions`):
  - `state.backend.type: forst`
  - `state.backend.forst.primary-dir` (default: `checkpoint-dir`)
  - `state.backend.forst.local-dir` (default: `<WORKING_DIR>/tmp`)
  - `state.backend.forst.sync.enforce-local` (default: `true`)
  - `state.backend.forst.cache.dir` / `cache.size-based-limit` (default: `0`) / `cache.reserve-size` (default: `256 MiB`)
  - `state.backend.forst.cache.lru.access-before-promote` (default: `6`) / `promote-limit` (default: `3`)
  - `state.backend.forst.checkpoint.transfer-thread-num` (default: `4`)
  - `table.exec.async-state.enabled`
- Key classes (`org.apache.flink.state.forst.*`):
  - `ForStStateBackend`, `ForStKeyedStateBackend`, `sync.ForStSyncKeyedStateBackend`
  - `snapshot.ForStNativeFullSnapshotStrategy`, `snapshot.ForStIncrementalSnapshotStrategy`
  - `datatransfer.DataTransferStrategyBuilder`, `datatransfer.ReusableDataTransferStrategy`, `datatransfer.CopyDataTransferStrategy`
  - `restore.ForStIncrementalRestoreOperation`
  - `fs.ForStFlinkFileSystem`, `fs.cache.FileBasedCache`

## Open Questions
- See [Open Questions](../OPEN_QUESTIONS.md) for remaining empirical benchmark questions and `FLIP-473` SQL operator coverage in `2.4.0`.
