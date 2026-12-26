---
title: "Source Audit: apache/flink release-2.4.0 flink-statebackend-forst"
category: source
flink_versions: ["2.4"]
status: verified
confidence: high
last_verified: 2026-12-26
sources:
  - https://github.com/apache/flink/tree/release-2.4.0/flink-state-backends/flink-statebackend-forst
related:
  - topics/disaggregated-state-and-forst.md
  - OPEN_QUESTIONS.md
tags: [source-audit, forst, flink-2.4, savepoints, rescaling, file-cache, compaction]
---

# Source Audit: `apache/flink` `release-2.4.0` (`flink-statebackend-forst`)

Immutable record of direct Java source code inspection against Apache Flink tag **`release-2.4.0`** under `flink-state-backends/flink-statebackend-forst/src/main/java/org/apache/flink/state/forst/`.

## 1. Savepoints & Data Transfer
- **`ForStStateBackend.java:638-640`**: `supportsSavepointFormat(SavepointFormatType)` returns `formatType == SavepointFormatType.NATIVE;` — canonical savepoints remain unsupported in `2.4.0`.
- **`ForStIncrementalSnapshotStrategy.java:135-156`**:
  - `SharingFilesStrategy.NO_SHARING` (savepoints) resets `snapshotResources.setPreviousSnapshot(EMPTY_PREVIOUS_SNAPSHOT)`.
  - `SharingFilesStrategy.FORWARD` (full checkpoints after the first) throws `IllegalArgumentException`.
- **`ForStNativeFullSnapshotStrategy.java:149-185, 269-310`**:
  - `syncPrepareResources()` calls `db.disableFileDeletions()` and `db.getLiveFiles(true)` (flushing memtables) and holds the file-deletion lock until the entire async upload completes (`snapshotResources.release()`).
  - Uploads all live SSTs with `CheckpointedStateScope.EXCLUSIVE` and `forceCopy = true`.
- **`datatransfer/DataTransferStrategyBuilder.java:62-119` (Snapshot)**:
  - Always returns `CopyDataTransferStrategy` when `forceCopy || sharingFilesStrategy == NO_SHARING || forStFlinkFileSystem == null || !isDbPathUnderCheckpointPathForSnapshot`.
  - `ReusableDataTransferStrategy` (zero-copy via `ForStFlinkFileSystem.giveUpOwnership`) only activates when `primary-dir` sits directly under checkpoint `shared/` on the exact same `FileSystem` URI **and** `checkpointStreamFactory.getClass() == FsCheckpointStorageLocation.class` (explicit `todo` for `FsMergingCheckpointStorageAccess`).
- **`datatransfer/DataTransferStrategyBuilder.java:122-149` (Restore)**:
  - Forces `CopyDataTransferStrategy` whenever `!isDbUnderSameJobPathFromRestore && recoveryClaimMode == RecoveryClaimMode.NO_CLAIM` — meaning default `--fromSavepoint` (`NO_CLAIM`) copies all savepoint SSTs into the new job's remote working directory.

## 2. Rescaling (`restore/ForStIncrementalRestoreOperation.java`)
- **Single-handle scale-out (`lines 296-335`)**: Restores base DB from handle; if `keyGroupRange` differs, calls `clipDBWithKeyGroupRange(...)` (`deleteRange` / `useDeleteFilesInRange`).
- **Multi-handle scale-in / scale-out (`lines 350-375`)**:
  - When `useIngestDbRestoreMode` is `true`, runs `mergeStateHandlesWithClipAndIngest` (`lines 660-725`): opens a temporary ForSt/RocksDB DB per handle (`restoreTempDBInstance`), checks `checkSstDataAgainstKeyGroupRange` (`lines 892-899`), calls `checkpoint.exportColumnFamily(...)` for clean handles, imports them, and runs `clipDBWithKeyGroupRange`.
  - **Key-by-key fallback (`lines 919-923, 695-720, 560-600`)**: If `rangeCheckResult.allInRange()` is `false` (any SST still holds keys outside the handle's proclaimed range—e.g. from an earlier uncompacted scale-out), the handle is added to `notImportableHandles` and restored via `copyToBaseDBUsingTempDBs()`, iterating key-by-key over `ForStIteratorWrapper` and inserting into `ForStDBWriteBatchWrapper`.

## 3. Local Disk Cache & Sync Fallback
- **`ForStOptions.java:68-78`**: `state.backend.forst.sync.enforce-local` defaults to **`true`**.
- **`ForStOptions.java:90-156`**:
  - `state.backend.forst.cache.reserve-size` defaults to **`256 MiB`** (cache enabled by default, consuming all remaining local disk space above 256 MiB unless `state.backend.forst.cache.size-based-limit` caps it).
  - `state.backend.forst.cache.lru.access-before-promote` defaults to **`6`**; `promote-limit` defaults to **`3`**.
- **`fs/cache/FileBasedCache.java:41-55, 118, 224-230`**:
  - Write-through only for **newly generated SSTs** (`CachedDataOutputStream` writes to remote + local cache simultaneously).
  - Restored remote SSTs (`registerInCache`) start in the cold LRU link with `accessCountInColdLink = max(0, accessBeforePromote - 2)` (`4` by default) and only queue async local download (4 `ForSt-LruLoader` threads) after additional cold remote reads promote them.

## 4. Remote Compaction (`FLIP-430`)
- Recursive tree search across `apache/flink` `release-2.4.0` for `RemoteCompaction`, `CompactionWorker`, or ForSt compaction service classes returned **0 matches** — LSM compaction remains TaskManager-local through `2.4.0`.
