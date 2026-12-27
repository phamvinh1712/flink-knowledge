---
title: "Source Audit: ForStDB vs. Historical RocksDB Data-Loss Bugs (Unported Fixes & Regressions)"
category: source
flink_versions: ["2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
last_verified: 2026-12-27
sources:
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../restore/ForStIncrementalRestoreOperation.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../sync/ForStSyncMapState.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../ForStOperationUtils.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../ForStResourceContainer.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../ForStDBWriteBatchWrapper.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../sync/ForStSyncKeyedStateBackend.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../ForStKeyedStateBackend.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../fs/filemapping/FileMappingManager.java"
related:
  - flink-rocksdb-dataloss-history.md
  - ../topics/forstdb-architectural-critique.md
  - ../topics/statebackend-interface-and-durability.md
  - flink-2.4-correctness-and-dataloss-audit.md
tags: [source-audit, forst, rocksdb, data-loss, regression, unported-fixes]
---

# Source Audit: ForStDB vs. Historical RocksDB Data-Loss Bugs

Direct audit of all 13 historical RocksDB StateBackend data-loss and corruption bugs (from [RocksDB Historical Data-Loss Bugs](flink-rocksdb-dataloss-history.md)) against live `flink-statebackend-forst` on `apache/flink` `master` (`f3753791160`, `2.5-SNAPSHOT`).

**Core Verdict:** Because `flink-statebackend-forst` was **forked/copy-pasted from `flink-statebackend-rocksdb` in 2024** across 100+ Java files without sharing restore, iterator, migration, or `WriteBatch` code, post-fork RocksDB correctness fixes routinely miss ForSt: **4 RocksDB fixes were never ported to ForSt** (still live on `master`), and **1 entire bug class (TM↔JM shared-file ownership split-brain) was architecturally reopened**.

---

## 1. Unfixed / Vulnerable in ForStDB (`master` `f3753791160`)

| Historical RocksDB Bug | RocksDB Fix | Live ForStDB Code Evidence (`master` `f3753791160`) | Impact in ForStDB |
|---|---|---|---|
| **FLINK-38415** (Auto-compaction during IngestDB rescale) | `b4eaf3ce6fc` (`2025-09-26`): `.setDisableAutoCompactions(true)` on temporary `RestoredDBInstance` CFs. | `ForStIncrementalRestoreOperation.restoreTempDBInstance()` (`L944–L980`) opens temp DBs using the normal `columnFamilyOptionsFactory` with **zero calls to `setDisableAutoCompactions`**. | Background compaction can mutate/delete SSTs concurrently during IngestDB rescale → `IndexOutOfBounds` / restore failure. |
| **FLINK-40584** (`MapState` invalid iterator advance & inherited `ReadOptions` dropping keys) | `c3e2f30c6a7`, `ce32f1ef562`, `2d30c035068` (`2026-09-14/15`): `isValid()` guard before `next()`, bounded prefix iterators, and clearing `prefixSameAsStart` / `iterate_lower_bound`. | (1) `ForStSyncMapState.java` (`L664–L674`) runs `iterator.seek(startBytes); if (currentEntry != null && !currentEntry.deleted) iterator.next();` **without checking `iterator.isValid()`**. (2) `ForStOperationUtils.getForStIterator()` (`L161–L164`) and `ForStResourceContainer.getReadOptions()` (`L287–L296`) never strip user-configured `prefixSameAsStart` / `iterate_lower_bound`. | Advancing an exhausted native iterator after `MapState.remove()` deletes the resume key; silent dropped keys when user `ForStOptionsFactory` configures prefix/lower-bound read options. |
| **FLINK-35580** (`WriteBatchWrapper` cancellation/close race) | `42757607f23` (`2024-05-07`): `RocksDBWriteBatchWrapper` checks `ensureNotCancelled()` in `put()`, `flush()`, and `close()`. | (1) `ForStDBWriteBatchWrapper.java` (`L65–L170`) declares `private volatile boolean cancelled;` and `markCancelled()`, **and never reads `cancelled` anywhere** (cancellation is dead code). (2) **Bonus bug:** `ForStSyncKeyedStateBackend.migrateStateValues()` (`L893–L898`) creates a local `batchWriter` but registers the wrong field (`writeBatchWrapper.getCancelCloseable()`) into `cancelStreamRegistry`. | Task cancellation cannot abort in-progress batch writes during recovery or state migration; migration cancels the wrong wrapper handle. |
| **FLINK-40297** (Lossy POJO/TTL serializer migration) | `91bbaa59dda` (`2026-08-02`): passes persisted `TypeSerializerSnapshot` into `TtlAwareSerializer.migrateValueFromPriorSerializer`. | `ForStSyncKeyedStateBackend.migrateStateValues()` (`L899–L917`) still invokes the old 4-arg `forStState.migrateSerializedValue(...)` without persisted snapshots. Async `ForStKeyedStateBackend` has **no state migration path at all**. | Re-derived POJO snapshots fabricate synthetic names for removed fields during TTL migration; async State V2 lacks value migration completely. |
| **FLINK-25395 / FLINK-26985 / FLINK-29913** (TM↔JM shared file ownership split-brain) | `2021–2023`: eliminated TM-side deletion of shared files so JM's `SharedStateRegistry` is the sole authority. | `FileMappingManager.giveUpOwnership()` (`L314`) and `ForStFlinkFileSystem.giveUpOwnership()` (`L443`) reintroduce TM-side file-deletion ownership alongside JM's `SharedStateRegistry`. | Reopens the exact split-brain deletion/orphan bug class RocksDB took years to eliminate (reproduced in [Correctness Reproducers](../experiments/forst-2.4-correctness-repros.md)). |

---

## 2. Fixed or Inherited in ForStDB (`master` `f3753791160`)

| Historical RocksDB Bug | Status in ForStDB | Version Boundary & Evidence |
|---|---|---|
| **FLINK-38574** (Delayed confirm reuses JM-deleted SST) | **Fixed on `master`** | Explicitly ported in `9b21a9716cc` (`2025-10-31`) to `ForStIncrementalSnapshotStrategy` and `ForStSnapshotStrategyBase` (`PreviousSnapshot.pruneFirstCheckpointSstFiles()`). **Still vulnerable in Flink `2.0–2.1`.** |
| **FLINK-39964** (`CLAIM` restore from native savepoint relative paths) | **Fixed on `master`** | Fixed centrally in `flink-runtime` `MetadataV2V3SerializerBase` (`07bcbd9f1be`, `2026-07-29`). **Still vulnerable in Flink `2.0–2.3`.** |
| **FLINK-29913 / FLINK-26985 / FLINK-25395** (JM `SharedStateRegistry` side) | **Inherited on JM side** | Uses `IncrementalRemoteKeyedStateHandle` + `PhysicalStateHandleID` + `highestNotClaimedCheckpointID` on JM (though undermined on TM side by `FileMappingManager`). |
| **FLINK-30461** (Orphaned shared files on upload exception) | **Inherited** | `ForStIncrementalSnapshotStrategy` and `ForStNativeFullSnapshotStrategy` wire `tmpResourcesRegistry`. |
| **FLINK-34050** (`DeleteFilesInRange` guard) | **Inherited** | `ForStIncrementalCheckpointUtils.clipDBWithKeyGroupRange()` checks `useDeleteFilesInRange` (`ForStConfigurableOptions.java#L362`). |
| **FLINK-12296** (Chained operator local directory collision) | **Inherited** | `ForStStateBackend.createForStPathContainer()` (`L797–L802`) scopes paths by `operatorIdentifier` and `attemptNumber`. |
| **FLINK-12064** (Stale key serializer after reconfigure) | **Inherited** | `ForStKeyedStateBackendBuilder` and `ForStSyncKeyedStateBackendBuilder` pass `keySerializerProvider.currentSchemaSerializer()`. |
| **FLINK-35580** (`9b2b922a159` `RegisteredStateMetaInfoBase.Key` dedup) | **Inherited** | `ForStIncrementalRestoreOperation` (`L680–L843`) and `ForStHandle` (`L204`) use `RegisteredStateMetaInfoBase.Key`. |
| **FLINK-17800** (`setTotalOrderSeek`) | **Superseded** | RocksDB removed `setTotalOrderSeek` in `FLINK-23789` (`ee74231c385`) and replaced protection with `FLINK-40584` (`2d30c035068`) — which **is missing in ForSt** (see Section 1). |

---

## 3. Structural Takeaway: Copy-Paste Fork Drift

`flink-statebackend-forst` duplicates `flink-statebackend-rocksdb` across **100+ Java source files** instead of factoring shared restore, iterator, migration, and batch-write infrastructure into a common module. As a result, every newly discovered RocksDB correctness or data-loss fix (`FLINK-38415`, `FLINK-40297`, `FLINK-40584`) silently leaves ForStDB exposed unless contributors manually patch both backends.
