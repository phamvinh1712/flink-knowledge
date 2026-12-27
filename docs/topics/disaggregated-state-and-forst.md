---
title: Disaggregated State & ForSt Architecture
category: topic
flink_versions: ["2.0", "2.1", "2.2", "2.3", "2.4"]
status: verified
confidence: high
last_verified: 2026-12-27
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

# Disaggregated State & ForSt Architecture (`2.0–2.4.0`)

> **Scope:** Neutral architecture and operational mechanics reference for Flink's disaggregated state stack (`release-2.4.0` source-verified). For the consolidated engineering critique, correctness/data-loss risks, and unported RocksDB bug gaps, see **[ForStDB Architectural Critique](forstdb-architectural-critique.md)**.

## Summary

Introduced in **Apache Flink 2.0** (umbrella **FLIP-423**) and evolved through **Flink 2.4.0**, disaggregated state management places primary SST storage on remote DFS/object storage while pairing it with three runtime pillars: an **Asynchronous Execution Model & State V2 API** (`FLIP-424/425/426/455`), the **ForSt ("For Streaming")** RocksDB-derived LSM backend (`FLIP-427/428/429/430`), and **async-state SQL operators** (`FLIP-473`).

```mermaid
flowchart LR
    Rec["Incoming Records"] --> AEC["Async Execution Controller (FLIP-425 / 455)"]
    AEC -->|"StateFuture (FLIP-424)"| Batch["Remote State Grouping / Batching (FLIP-426)"]
    Batch --> ForSt["ForSt State Backend (FLIP-427)"]
    ForSt <-->|"Write-Through + Cold-Link LRU"| Cache["FileBasedCache on Local SSD (FLIP-429)"]
    ForSt <-->|"Primary State & Conditional Reuse (FLIP-428)"| DFS["Remote DFS / Object Store"]
    DFS -.->|"Not shipped in 2.4.0 (WIP)"| Compact["Remote Compaction Workers (FLIP-430)"]
```

---

## 1. Asynchronous Execution & State APIs (`FLIP-424, 425, 426, 455`)
- **Non-blocking `StateFuture` execution:** Operators issue asynchronous state requests; `AsyncExecutionController` (`AEC`) orders per-key execution via `KeyAccountingUnit` (1 active in-flight record per key) and batches concurrent requests across keys (`FLIP-426`) to amortize remote RTT.
- **Epoch & checkpoint coordination (`FLIP-455`):** `EpochManager` isolates watermarks (`SERIAL_BETWEEN_EPOCH` hardcoded in `2.4.0`), and `AbstractAsyncKeyOrderedStreamOperator.prepareSnapshotPreBarrier()` drains in-flight async requests (`drainInflightRecords(0)`) before emitting the checkpoint barrier.
- **Source audit:** [AEC & ForStFS Audit](../sources/flink-2.4-aec-and-forstfs-audit.md) · [Checkpoint & Transfer Audit](../sources/flink-2.4-checkpoint-and-transfer-audit.md).

## 2. ForSt Storage, Caching & Transfer Mechanics (`release-2.4.0`)
- **Unified FS shim (`FLIP-427`):** `ForStFlinkFileSystem` wraps a Flink `FileSystem` delegate (`state.backend.forst.primary-dir`, default `checkpoint-dir`) via `FileMappingManager` to expose remote objects to C++ `org.forstdb.RocksDB`.
- **Conditional zero-copy checkpoints (`FLIP-428`):** `DataTransferStrategyBuilder.buildForSnapshot` (`L62–L119`) selects `ReusableDataTransferStrategy` (`ForStFlinkFileSystem.giveUpOwnership`) **only** when:
  1. `sharingFilesStrategy != NO_SHARING` and `forceCopy == false`
  2. `primary-dir` sits directly under checkpoint `shared/` on the exact same `FileSystem` URI
  3. `checkpointStreamFactory.getClass() == FsCheckpointStorageLocation.class` (excluding `FsMergingCheckpointStorageAccess` in `2.4.0`)
- **Local SSD cache (`FileBasedCache`, `FLIP-429`):** Enabled by default via `state.backend.forst.cache.reserve-size = 256 MiB` (`ForStOptions.java:118-137`), using all remaining local disk space unless capped via `cache.size-based-limit`. Newly flushed/compacted SSTs write synchronously through `CachedDataOutputStream` to both local SSD and remote DFS; restored remote SSTs enter a cold LRU link (`accessCount = 4`) and promote asynchronously (4 `ForSt-LruLoader` threads) after hitting `access-before-promote = 6`.
- **Compaction (`FLIP-430`):** Remote compaction workers are **not present in `release-2.4.0`**; LSM compaction runs inside TaskManagers.
- **Sync compatibility:** `state.backend.forst.sync.enforce-local` defaults to **`true`** (`ForStOptions.java:68-78`), running State V1 operators locally via `ForStSyncKeyedStateBackend`.

## 3. SQL Operator Adoption (`FLIP-473`, Verified `2.0.0–2.4.0`)
- Exactly **6 SQL ExecNodes** support `table.exec.async-state.enabled` (Group Agg, Sliced Window TVF Agg, Regular Join, Window Join, Rowtime Dedup, AppendOnly/FastTop1 Rank), with **zero new operators added between `2.0.0` and `2.4.0`**.
- **Silent sync fallbacks:** MiniBatch (agg/join/dedup), `DataView`/`COUNT(DISTINCT)`, Session windows, ProcTime dedup, keep-first insert-only rowtime dedup, and Retract/UpdateFast(N>1) Top-N silently fall back to sync State V1 (`ForStSyncKeyedStateBackend` on local disk). Interval Join, Temporal Join, Over Agg, and CEP remain 100% sync. See [FLIP-473 Audit](../sources/flip-473-async-sql-operators.md).

## 4. Savepoint & Rescale Mechanics (`release-2.4.0`)
- **Savepoints (`ForStStateBackend.java:638-640`, `ForStNativeFullSnapshotStrategy.java:153-299`):**
  - Strictly **`SavepointFormatType.NATIVE` only** (no canonical savepoints → no cross-backend migration or State Processor API).
  - `NO_SHARING` forces `CopyDataTransferStrategy` (`forceCopy = true`), copying all SSTs while holding `db.disableFileDeletions()`.
  - Default `--fromSavepoint` restore with `RecoveryClaimMode.NO_CLAIM` (`DataTransferStrategyBuilder.java:128-137`) also selects `CopyDataTransferStrategy` (64 KB TaskManager byte-copy); reuse requires `CLAIM` mode or same-job failover.
- **Rescaling (`ForStIncrementalRestoreOperation.java:296-375, 560-600, 660-725, 892-930`):**
  - *Single-handle scale-out:* Restores base DB and runs `clipDBWithKeyGroupRange(...)` (`deleteRange` / `DeleteFilesInRange`).
  - *Multi-handle scale-in/out:* With `useIngestDbRestoreMode = true`, opens temporary DBs per handle, verifies `checkSstDataAgainstKeyGroupRange`, exports/imports clean column families, and clips.
  - *Key-by-key fallback:* Any handle where `rangeCheckResult.allInRange() == false` (common on back-to-back rescales before compaction clears out-of-range SSTs) falls back to `ForStIteratorWrapper` + `ForStDBWriteBatchWrapper` key-by-key copy.
- **Full flaw analysis & operational impact:** See [ForStDB Architectural Critique](forstdb-architectural-critique.md).

---

## 5. Verified Config Keys & Java Classes (`release-2.4.0`)
- **Configs (`org.apache.flink.state.forst.ForStOptions`):**
  - `state.backend.type: forst` · `state.backend.forst.primary-dir` (default: `checkpoint-dir`) · `state.backend.forst.local-dir` (default: `<WORKING_DIR>/tmp`)
  - `state.backend.forst.sync.enforce-local` (default: `true`) · `table.exec.async-state.enabled`
  - `state.backend.forst.cache.dir` · `cache.size-based-limit` (default: `0`) · `cache.reserve-size` (default: `256 MiB`)
  - `state.backend.forst.cache.lru.access-before-promote` (default: `6`) · `promote-limit` (default: `3`) · `checkpoint.transfer-thread-num` (default: `4`)
- **Key Classes (`org.apache.flink.state.forst.*`):**
  - `ForStStateBackend`, `ForStKeyedStateBackend`, `sync.ForStSyncKeyedStateBackend`
  - `snapshot.ForStNativeFullSnapshotStrategy`, `snapshot.ForStIncrementalSnapshotStrategy`
  - `datatransfer.DataTransferStrategyBuilder`, `ReusableDataTransferStrategy`, `CopyDataTransferStrategy`
  - `restore.ForStIncrementalRestoreOperation`, `fs.ForStFlinkFileSystem`, `fs.cache.FileBasedCache`
