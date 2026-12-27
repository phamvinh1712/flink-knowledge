---
title: "Source Audit: Flink RocksDB StateBackend Historical Data-Loss Bugs (2017–2026)"
category: source
flink_versions: ["1.8", "1.11", "1.14", "1.15", "1.17", "1.18", "1.19", "1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
last_verified: 2026-12-27
sources:
  - "apache/flink git history (master f3753791160): FLINK-39964 (07bcbd9f1be), FLINK-38574 (9b21a9716cc), FLINK-29913 (6dcb10abf31, bde09516be2), FLINK-26985 (c0936deaf99), FLINK-25395 (4691b665450), FLINK-24611 (ce125b25e78, 830d86d6528)"
  - "apache/flink git history (master f3753791160): FLINK-12296 (ee60846dc58), FLINK-38415 (b4eaf3ce6fc), FLINK-34050 (534ea31e7ef, b048a9cd37d), FLINK-35580 (9b2b922a159, 42757607f23)"
  - "apache/flink git history (master f3753791160): FLINK-40584 (c3e2f30c6a7, ce32f1ef562, 2d30c035068), FLINK-17800 (3516e37ae0a), FLINK-12064 (c5e4accffd4), FLINK-40297 (91bbaa59dda)"
related:
  - ../topics/statebackend-interface-and-durability.md
  - flink-statebackend-interface-audit.md
  - flink-2.4-correctness-and-dataloss-audit.md
tags: [source-audit, rocksdb, data-loss, checkpointing, shared-state, bug-history]
---

# Source Audit: Flink RocksDB StateBackend Historical Data-Loss Bugs (2017–2026)

Commit-verified audit of historical data-loss, unrestorable-checkpoint, and silent state-corruption bugs in `flink-statebackend-rocksdb` and its `SharedStateRegistry` / `IncrementalRemoteKeyedStateHandle` boundary, mined directly from `apache/flink` `master` (`f3753791160`).

**Core Pattern:** Roughly **70% of RocksDB's historical data-loss bugs are not inside RocksDB C++** — they occur at the **incremental SST file ownership, path-serialization, and lifecycle boundary** between TaskManager (`RocksIncrementalSnapshotStrategy`) and JobManager (`SharedStateRegistry`).

---

## 1. Incremental SST Ownership & Premature Deletion (Unrestorable Checkpoints)

| JIRA | Commit & Date | Failure Mode | Verified Root Cause & Fix |
|---|---|---|---|
| **FLINK-38574** | `9b21a9716cc` (`2025-10-31`) | Unrestorable checkpoint (`FileNotFoundException` on failover) | **Delayed confirmation races with JM subsumption:** CP1 uploads `00001.sst` as `xxx.sst`. CP2 runs before CP1 confirms and re-uploads `00001.sst` as `yyy.sst`. TM gets CP1 confirm; JM completes CP2 and subsumes CP1 (deleting `xxx.sst`). CP3 uses CP1 as its base and reuses deleted `xxx.sst`. Fixed via `PreviousSnapshot.pruneFirstCheckpointSstFiles()` pruning re-uploaded SSTs from older base sets. *(Affected both RocksDB and ForSt.)* |
| **FLINK-39964** | `07bcbd9f1be` (`2026-07-29`) | Unrestorable checkpoint after `CLAIM` restore from native savepoint | First incremental checkpoint after `CLAIM`-mode restore from a native savepoint reused savepoint SSTs as `RelativeFileStateHandle`s. `MetadataV2V3SerializerBase` persisted only relative paths, resolving them against the new checkpoint's exclusive directory on failover so the SSTs could not be found. Fixed by serializing handles outside the checkpoint's exclusive directory as absolute `FileStateHandle`s. |
| **FLINK-29913** | `6dcb10abf31`, `bde09516be2` (`2023-07-24`) | Live shared SSTs deleted while referenced by active checkpoints | `IncrementalRemoteKeyedStateHandle` keyed `SharedStateRegistry` by **local filename** (`00001.sst`). With `maxConcurrentCheckpoints > 1` or `NO_CLAIM` restore, re-uploaded files collided under the same key and `SharedStateRegistry` wrongly deleted live SST handles. Fixed by keying on `PhysicalStateHandleID` and removing silent deduplication in `SharedStateRegistryImpl.registerReference()`. |
| **FLINK-26985** | `c0936deaf99` (`2022-04-01`) | Destroys restored external checkpoint / savepoint | Regression from `FLINK-24611` (`ce125b25e78`): replacing refcounting with lowest-checkpoint-ID subsumption caused JM to delete shared SSTs belonging to the initial restored checkpoint in `LEGACY` / `NO_CLAIM` mode. Fixed by tracking `highestNotClaimedCheckpointID` and `createdByCheckpointID` so restored external files are never discarded. |
| **FLINK-25395** | `4691b665450` (`2022-01-11`) | TM abort deletes SSTs already referenced by newer checkpoints | Regression from `FLINK-24611` (`830d86d6528`), which stopped re-uploading unconfirmed SSTs. When a TM-side checkpoint aborted or failed before JM registration, TM discarded those SSTs even though a subsequent checkpoint had already referenced them. Fixed by reverting TM to always re-upload SSTs unless confirmed by JM. |

*(Related leak bug: **FLINK-30461** `7326addbb3f` (`2022-12-21`) fixed `RocksDBStateUploader` leaking uploaded shared SSTs forever after an incremental checkpoint exception by registering uploaded handles in `tmpResourcesRegistry`.)*

---

## 2. Local Disk Collisions & Restore / Rescaling Hazards

| JIRA | Commit & Date | Failure Mode | Verified Root Cause & Fix |
|---|---|---|---|
| **FLINK-12296** | `ee60846dc58` (`2019-04-24`) | Direct local state loss on chained keyed operators | Local checkpoint directory was `.../chk_id/rocksdb` without `operator_id`. Preparing the local dir deleted any existing folder, so chaining two keyed operators in one task caused the second operator to **wipe the first operator's local RocksDB state**. Fixed by scoping paths to `.../chk_id/<operator_id>`. |
| **FLINK-38415** | `b4eaf3ce6fc` (`2025-09-26`) | Rescale restore failure (`IndexOutOfBounds`) | Temporary `RestoredDBInstance` DBs opened during `FLINK-31238` IngestDB rescaling kept RocksDB auto-compaction enabled, mutating/deleting SST files concurrently during ingestion. Fixed by forcing `setDisableAutoCompactions(true)` on temporary restore column families. |
| **FLINK-34050** | `534ea31e7ef`, `b048a9cd37d` (`2024-01/02`) | Over-deletion hazard during key-group DB clipping | `clipDBWithKeyGroupRange` introduced RocksDB `deleteFilesInRange` to purge out-of-range SSTs during rescale restore; follow-up `b048a9cd37d` added explicit parameter protection (`useDeleteFilesInRange`) and stricter range guards around `deleteRangeData`. |
| **FLINK-35580** | `9b2b922a159`, `42757607f23`, `c11632674a8` (`2024-02..05`) | Restore metadata collision / cancellation race / JVM crash | Deduplicating `RegisteredStateMetaInfoBase` during `RocksDBIncrementalRestoreOperation` risked collapsing distinct metadata without an artificial map key; unsynchronized `RocksDBWriteBatchWrapper.close()` raced with task cancellation; async compaction on an already-closed RocksDB crashed the JVM. |

---

## 3. Silent Data Misreads, Iterator Bounds & Serializer Corruption

| JIRA | Commit & Date | Failure Mode | Verified Root Cause & Fix |
|---|---|---|---|
| **FLINK-40584** | `c3e2f30c6a7`, `ce32f1ef562`, `2d30c035068` (`2026-09-14/15`) | Silently dropped keys on `MapState`/timer scans & invalid iterator advance | Bounded prefix iterators copied backend `ReadOptions`; globally configured `prefixSameAsStart` or `iterate_lower_bound` carried over and silently dropped live keys inside the bound. Separately, `MapState.remove()` on a cached resume key left an exhausted iterator advancing past EOF. Fixed by clearing inherited seek restrictions on private `ReadOptions` copies and checking `isValid()` before advancing. |
| **FLINK-17800** | `3516e37ae0a` (`2020-06-05`) | Silent skipped keys in full snapshots, savepoints, and scans | Enabling RocksDB prefix extractors without `setTotalOrderSeek(true)` caused iterators to silently skip keys across key-groups during full checkpoints and `MapState` iteration. Fixed by enforcing `totalOrderSeek(true)` on internal iterators. |
| **FLINK-12064** | `c5e4accffd4` (`2019-03-29`) | Corrupt key bytes written into checkpoints after schema evolution | After restoring with a reconfigured key serializer, `RocksDBKeyedStateBackendBuilder` still passed the **old** `keySerializer` (instead of `keySerializerProvider.currentSchemaSerializer()`) to `RocksIncrementalSnapshotStrategy`. |
| **FLINK-40297** | `91bbaa59dda` (`2026-08-02`) | Lossy POJO schema migration under TTL | `TtlAwareSerializer.migrateValueFromPriorSerializer` re-derived prior serializer snapshots via `snapshotConfiguration()` instead of descending the persisted snapshot; `PojoSerializerSnapshot` fabricated synthetic names for removed fields. |

---

## 4. Design Rules Derived for Custom StateBackends

1. **Globally unique physical file IDs (`FLINK-29913`):** Never key shared remote files by local filename; always use globally unique immutable IDs (`PhysicalStateHandleID` / UUID / content hash).
2. **Confirmed-base pruning (`FLINK-25395`, `FLINK-38574`):** Never reuse unconfirmed files across checkpoints, and prune any file re-uploaded in a newer checkpoint from older confirmed bases so delayed notifications cannot resurrect JM-deleted files.
3. **Explicit path ownership & scoping (`FLINK-39964`, `FLINK-12296`):** Never persist relative paths for files outside the current checkpoint's exclusive directory, and scope every local state directory by `operatorId`.
4. **Strict `NO_CLAIM` immutability (`FLINK-26985`) & restore compaction freeze (`FLINK-38415`):** Never mutate or delete restored external files, and freeze background compaction on temporary DB instances during rescale ingestion.
5. **Isolated `ReadOptions` & schema-current serializers (`FLINK-17800`, `FLINK-40584`, `FLINK-12064`):** Never inherit arbitrary user `ReadOptions` seek bounds onto internal checkpoint/scan iterators, and always pass `currentSchemaSerializer()` to snapshot strategies after restore.
