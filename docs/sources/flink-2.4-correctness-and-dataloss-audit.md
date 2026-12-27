---
title: "Source Audit: Flink 2.4.0 Data Correctness & Data-Loss Risks (Async State & ForStDB)"
category: source
flink_versions: ["2.0", "2.1", "2.2", "2.3", "2.4"]
status: verified
confidence: high
last_verified: 2026-12-26
sources:
  - https://github.com/apache/flink/tree/release-2.4.0/flink-state-backends/flink-statebackend-forst
  - https://github.com/apache/flink/tree/release-2.4.0/flink-runtime/src/main/java/org/apache/flink/runtime/asyncprocessing
related:
  - topics/forstdb-architectural-critique.md
  - topics/disaggregated-state-and-forst.md
  - OPEN_QUESTIONS.md
tags: [source-audit, data-loss, correctness, race-condition, object-reuse, cache-corruption, forst, async-state, flink-2.4]
---

# Source Audit: Data Correctness & Potential Data-Loss Flaws (`release-2.4.0`)

Direct code inspection of `apache/flink` **`release-2.4.0`** combined with confirmed 2024–2026 bugfix commits touching `flink-statebackend-forst` and `flink-runtime/.../asyncprocessing`.

## 1. Live Structural Correctness & Data-Loss Flaws in `release-2.4.0`

### A. Publish-Before-Close Cache Corruption Race (`CachedDataOutputStream.java:113-127`)
```java
if (cacheOutputStream != null) {
    putIntoCache(size);        // marks EntryStatus.LOADED and publishes to FileBasedCache!
    cacheOutputStream.close(); // flushes/closes local stream AFTER publishing!
    cacheOutputStream = null;
}
```
- Concurrent read threads can hit `FileBasedCache.open()`, observe `EntryStatus.LOADED`, and read a **truncated/unflushed local SST file** before `cacheOutputStream.close()` finishes flushing buffers to disk.
- If `cacheOutputStream.close()` throws an `IOException` (e.g., local disk full), the incomplete/corrupted file remains published in `FileBasedCache` as `LOADED`.

### B. Irreversible `giveUpOwnership()` Split-Brain & Premature JM File Deletion
- **Code paths:** `ReusableDataTransferStrategy.java:56-70`, `ForStIncrementalSnapshotStrategy.java:181-185`, `MappingEntry.java:147-150`, `ForStFlinkFileSystem.java:366-387`.
- `reuseFileToCheckpoint()` immediately calls `forStFs.giveUpOwnership(dbFilePath, stateHandle)` → sets `fileOwnership = FileOwnership.NOT_OWNED` with **no rollback** if the checkpoint fails or is aborted (`notifyCheckpointAborted()` only removes `abortedCheckpointId` from `uploadedSstFiles`).
- **Failure Mode 1 (Orphaned S3 leak):** If the checkpoint aborts before JM receives the handle, `MappingEntry.referenceCountReachedZero()` skips deleting `NOT_OWNED` files while JM never tracks them.
- **Failure Mode 2 (Live SST deleted out from under ForSt):** Once JM owns the handle, discarding/subsuming the last checkpoint referencing it lets JM's `SharedStateRegistry` physically delete the remote SST while ForStDB still holds it in its LSM tree (`FLINK-37686` catches `FileNotFoundException` in `listStatus()`, but a read/compaction cache miss on that deleted SST fails the job).

### C. Silent Record Overwrite & Key Lock Corruption under `pipeline.object-reuse`
- **Code paths:** `AsyncKeyOrderedProcessing.java:63-68`, `OperatorChain.java:721, 966`, `KeyAccountingUnit.java:46-58`, `AbstractStreamTaskNetworkInput.java:114`.
- `AsyncKeyOrderedProcessing.makeRecordProcessor` (`RECORD_ORDER`) defers `() -> processor.accept(record)` inside an async callback without copying `record` or `key`.
- Network hops use `NonReusingDeserializationDelegate` (`AbstractStreamTaskNetworkInput.java:114`), **but** `OperatorChain.java:721, 966` wires zero-copy `ChainingOutput` whenever `pipeline.object-reuse` is enabled (no guard for `AsyncKeyOrderedProcessingOperator`).
- When a chained upstream operator reuses a mutable `RowData`/POJO or `KeySelector` returns a mutable key, subsequent elements **overwrite buffered records/keys in place**—causing silent dropped/duplicated records or `KeyAccountingUnit.release()` `IllegalStateException` / permanently leaked key locks.

### D. Silent Overdraft Drain Bailout (`AsyncExecutionController.java:417, 436-455`)
- For derived requests (`asyncProcessWithKey` / timers with `allowOverdraft = true`, `forceToWait = false`), `drainInflightRecords()` silently exits early when `drainDepth > 5` or no immediate progress is seen (`shouldWait = false`), allowing `inFlightRecordNum` to grow unboundedly past `maxInFlightRecordNum` under cascading callbacks.

## 2. Proven Historical Data-Loss, Corruption & Ordering Bugs (`apache/flink` 2024–2026)

| Issue / Commit | Date | Category | Impact |
| :--- | :--- | :--- | :--- |
| `FLINK-38433` (`a644a824`) | 2025-09-29 | **Data Loss** | ForSt could delete an existing remote state directory when one already existed. |
| `FLINK-40157` (`642673e8`) | 2026-07-17 | **Silent Corruption** | Broken value serialization in `ForSt` `MapState.putAll`. |
| `FLINK-37419` (`ff70dd68`) | 2025-03-04 | **Silent Corruption** | Incompatible `MapState` value serialization between ForSt sync and async modes. |
| `FLINK-41810` (`0468cf2c`) | 2026-12-04 | **Duplicate Data** | Duplicate keys returned when reading multiple states from a RocksDB/ForSt snapshot. |
| `FLINK-36875` (`43c50b91`) & `FLINK-36859` (`d62dc68c`) | 2024-12 | **Silent Drops / Ordering** | Wrong epoch/watermark firing and emitting watermarks before async timers completed. |
| `FLINK-36963` (`19bc0b37`) | 2024-12-26 | **Wrong-Key State Write** | Wrong key context maintained around `asyncProcessWithKey`. |
| `FLINK-37628` (`9cfd7ca5`) | 2025-04-09 | **Cache Safety** | Broken reference counting in `FileBasedCache`. |
| `FLINK-37089` / `FLINK-37017` | 2025-01 | **Deadlock / StackOverflow** | Draining deadlocks and recursive stack overflows in `AsyncExecutionController`. |
| `FLINK-37552` (`707bae0f`) & `FLINK-37524` (`b0ad87a7`) | 2025-04/05 | **Unrestorable Checkpoint** | Inconsistent `StateMetaInfo` between sync/async ForSt (`37552`); restored serializer (`KryoSerializer` registration order) ignored on restore (`37524`). |
| `FLINK-37553` (`40ffc158`) & `FLINK-37569` (`39aa79ed`) | 2025-04 | **Silent Corruption** | Missing namespace & `MapState` `userKey` schema compatibility validation on restore. |
| `FLINK-37463` (`1c5a295e`) & `5a2c1e07` | 2024–2025 | **Concurrent Corruption** | Shared non-thread-safe serializers (`Kryo`) across async execution threads / `SerializedCompositeKeyBuilder`. |
| `FLINK-36364` (`82582b3a`) | 2024-09-26 | **Silent Overwrite** | Reused cached serialized keys across `MapState` user keys and namespaces. |
| `FLINK-37597` (`36eb336e`) & `d42110e3` | 2024–2025 | **Coredump / Unrestorable** | Native coredump when `dispose()` closed DB mid-snapshot (`37597`); `CURRENT` written without trailing newline (`d42110e3`). |
| `FLINK-36823` (`82031921`) | 2024-12-03 | **Snapshot Data Loss (AEC)** | `AbstractAsyncStateUdfStreamOperator.snapshotState()` failed to drain async state requests issued inside `userFunction.snapshotState()`. |
| `FLINK-36949` (`f8014b6c`) & `FLINK-36892` (`8aeb2ff8`) | 2024-12 | **Wrong Key / Ordering (AEC)** | `getCurrentKey()` returned stale `currentProcessingContext.getKey()` during async callbacks (`36949`); `WatermarkStatus` emitted ahead of async timers (`36892`). |

> **100% Census Coverage Receipt:** Full diff+Jira censuses cover `139 / 139` `flink-statebackend-forst/src/main` commits (`58` real bugs = **`41.7%`** — [ForSt 139-Commit Report](../experiments/forst-commits/CLUSTER_REPORT.md)) and `97 / 97` `flink-runtime/asyncprocessing` commits (`14` real bugs = **`14.4%`** — [AEC 97-Commit Report](../experiments/aec-commits/CLUSTER_REPORT.md)), plus `64 / 64` AEC tests ([AEC Test Blueprint](../experiments/aec-tests/TEST_BLUEPRINT.md), which confirms **`0` tests run with `pipeline.object-reuse` enabled**). Queryable via LanceDB `search_commits` / `search_tests`.
