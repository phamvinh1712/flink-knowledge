---
title: "Source Audit: Flink 2.4.0 FLIP-455 Barrier Drains, Data Transfer & FileMappingManager"
category: source
flink_versions: ["2.4"]
status: verified
confidence: high
last_verified: 2026-12-26
sources:
  - https://github.com/apache/flink/tree/release-2.4.0/flink-runtime/src/main/java/org/apache/flink/runtime/asyncprocessing/operators
  - https://github.com/apache/flink/tree/release-2.4.0/flink-state-backends/flink-statebackend-forst/src/main/java/org/apache/flink/state/forst/datatransfer
  - https://github.com/apache/flink/tree/release-2.4.0/flink-state-backends/flink-statebackend-forst/src/main/java/org/apache/flink/state/forst/fs/filemapping
related:
  - topics/checkpointing-and-state-overview.md
  - topics/disaggregated-state-and-forst.md
  - topics/forstdb-architectural-critique.md
  - OPEN_QUESTIONS.md
tags: [source-audit, flip-455, checkpointing, data-transfer, file-mapping, memory-leaks, forst, flink-2.4]
---

# Source Audit: `FLIP-455` Barrier Drains, `ForStStateDataTransfer` & `FileMappingManager` (`release-2.4.0`)

Direct code audit against `apache/flink` **`release-2.4.0`** (plus `master` commit log through Dec 2026).

## 1. `FLIP-455` In-Flight Async Checkpointing (`AbstractAsyncKeyOrderedStreamOperator.java:256-260`)
- `prepareSnapshotPreBarrier(long checkpointId)` executes:
  ```java
  if (isAsyncKeyOrderedProcessingEnabled()) {
      asyncExecutionController.drainInflightRecords(0);
  }
  ```
- **Key finding:** In `release-2.4.0`, Flink does **not** serialize in-flight `RecordContext` / `StateFuture` state into operator/channel snapshots. Instead, every checkpoint barrier synchronously blocks the task thread in `prepareSnapshotPreBarrier()` until `inFlightRecordNum` drains all the way to **`0`**—meaning slow remote S3 reads or skewed hot-key queues inside AEC directly delay barrier broadcast and checkpoint start (even under unaligned checkpoints).

## 2. `ForStStateDataTransfer` & `CopyDataTransferStrategy` (`CopyDataTransferStrategy.java:105-284`)
- **Snapshot/savepoint copy (`copyFileToCheckpoint`, `lines 105-248`):**
  - Attempts `checkpointStreamFactory.canFastDuplicate(sourceHandle, stateScope)` first (`tryPathCopyingToCheckpoint`), skipped whenever `maxTransferBytes` is bounded (e.g., MANIFEST snapshot truncation).
  - Fallback `bytesCopyingToCheckpoint` streams every byte through the TaskManager JVM in **64 KB (`READ_BUFFER_SIZE`) chunks** (`S3 → TaskManager → S3`) using `state.backend.forst.checkpoint.transfer-thread-num` (default **4 threads** per backend instance).
- **Restore copy (`copyFileFromCheckpoint`, `lines 250-284`):**
  - Triggered on default `RecoveryClaimMode.NO_CLAIM` savepoint restores (`DataTransferStrategyBuilder.java:128-137`).
  - Does **not** attempt fast-duplication at all: opens `sourceHandle.openInputStream()` and copies every byte in 64 KB chunks through the TaskManager JVM into `dbFileSystem.create(targetPath, NO_OVERWRITE)` (which, when `FileBasedCache` is active, synchronously writes BOTH remote `primary-dir` AND local disk).

## 3. `FileMappingManager` Overhead & Unfinished Cleanup (`FileMappingManager.java:202-303`)
- **`O(N)` full-table scan (`lines 202-210`):** `listByPrefix()` scans every entry in `HashMap<String, MappingEntry> mappingTable` while holding `ForStFlinkFileSystem`'s global `synchronized` lock.
- **Remote directories are never deleted (`lines 287-297`, `FLINK-37442`):**
  - `deleteFileOrDirectory()` unconditionally forces `parentEntry.setFileOwnership(FileOwnership.NOT_OWNED)` (`// TODO: Reconsider the directory deletion strategy in FLINK-37442`), making the subsequent `if (parentEntry.getReferenceCount() == 0 && parentEntry.getFileOwnership() != FileOwnership.NOT_OWNED)` check always false.

## 4. Late-2026 Production Leak History on `apache/flink` `master`
Recent commits touching `flink-state-backends/flink-statebackend-forst` (Oct–Dec 2026) show ongoing native memory and remote stream resource leaks:
- `0edbffc5` (`FLINK-40327`, 2026-10-08): Close `ReadOptions` in `ForStGeneralMultiGetOperation` to fix native memory leak.
- `8fc9538b` (`FLINK-40952`, 2026-10-09): Close the `DBOptions` copy of temporary restore DBs (native memory leak during rescale/restore).
- `44bdd917` (`FLINK-40644`, 2026-10-06) & `89265005` (`FLINK-40645`, 2026-10-07): Close remote stream when `CachedDataInputStream` closes and unregister closed streams from `FileCacheEntry#openedStreams` (remote S3 connection/stream leaks).
- `0468cf2c` (`FLINK-41810`, 2026-12-04): Fix duplicate keys when reading several states of a RocksDB or ForSt snapshot.
