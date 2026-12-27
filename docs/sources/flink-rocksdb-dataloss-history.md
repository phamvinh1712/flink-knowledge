---
title: "Source Audit: Flink RocksDB StateBackend Historical Data-Loss Bugs (2017–2026)"
category: source
flink_versions: ["1.4", "1.8", "1.11", "1.14", "1.15", "1.17", "1.18", "1.19", "1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
last_verified: 2026-12-27
sources:
  - "../experiments/rocksdb-full-499/RECEIPT.md"
  - "../experiments/rocksdb-full-499/CLUSTER_REPORT.md"
  - "apache/flink git history (master f3753791160): FLINK-39964 (07bcbd9f1be), FLINK-38574 (9b21a9716cc), FLINK-35570 (fb5fd483f91), FLINK-29913 (6dcb10abf31, bde09516be2), FLINK-26985 (c0936deaf99), FLINK-25395 (4691b665450), FLINK-7268 (91a4b276171), FLINK-6537 (4745d0c0822)"
  - "apache/flink git history (master f3753791160): FLINK-12296 (ee60846dc58), FLINK-38415 (b4eaf3ce6fc), FLINK-38558 (162025a9e0d), FLINK-34050 (534ea31e7ef, b048a9cd37d), FLINK-35580 (9b2b922a159, 42757607f23, c11632674a8), FLINK-11094 (b879a490ec0), FLINK-16686 (01735fa853f)"
  - "apache/flink git history (master f3753791160): FLINK-40584 (c3e2f30c6a7, ce32f1ef562, 2d30c035068), FLINK-36338 (b14ab764a0a), FLINK-34625 (ea07f2cc79e), FLINK-26852 (241e819d82b), FLINK-17800 (3516e37ae0a), FLINK-12064 (c5e4accffd4), FLINK-11280 (7a1147b9b8d), FLINK-11273 (0b28bfd0d9f), FLINK-9373 (105b30686f7), FLINK-7700 (93456ff7c51)"
related:
  - ../topics/statebackend-interface-and-durability.md
  - forst-vs-rocksdb-bug-gap-audit.md
  - flink-rocksdb-perf-history.md
  - ../experiments/rocksdb-full-499/CLUSTER_REPORT.md
tags: [source-audit, rocksdb, data-loss, silent-corruption, checkpointing, shared-state, bug-history]
---

# Source Audit: Flink RocksDB StateBackend Historical Data-Loss & Corruption Bugs (`2017–2026`)

> **100% Census Coverage Receipt:** Backed by a subtractive census of all **`671 / 671`** commits touching `flink-statebackend-rocksdb` (`499 / 499` `src/main` commits diff+Jira classified via `tools/repo-miner/`, `427 / 499` Jira-enriched): **`8`** `data_loss_or_unrestorable`, **`26`** `silent_corruption_or_wrong_result`, and **`57`** `crash_or_recovery_failure` bugs. Full machine-queryable dataset: [Census Receipt](../experiments/rocksdb-full-499/RECEIPT.md) · [499-Commit Cluster Report](../experiments/rocksdb-full-499/CLUSTER_REPORT.md) · LanceDB `search_commits`.

**Core Pattern:** Roughly **70% of RocksDB's catastrophic data-loss bugs are not inside RocksDB C++** — they occur at the **incremental SST file ownership, path-serialization, iterator-status, and key-context boundaries** between Flink runtime and the storage engine.

> [!NOTE]
> **Census Correction (`FLINK-40297`, `91bbaa59dda`):** An earlier keyword-mined version of this note listed `FLINK-40297` as a lossy POJO/TTL migration bug. Full diff + Jira inspection in the 499-commit census confirmed `FLINK-40297` is a **FLIP-527 extensibility hook** (*"Behavior is unchanged: migrate defaults to identity, so every existing state type migrates exactly as before"*). It has been removed from the bug tables below.

---

## 1. Incremental SST Ownership & Premature Deletion (`data_loss_or_unrestorable`)

| JIRA | Commit & Date | Failure Mode | Verified Root Cause & Fix |
|---|---|---|---|
| **FLINK-38574** | `9b21a9716cc` (`2025-10-31`) | Unrestorable checkpoint (`FileNotFoundException` on failover) | **Delayed confirmation races with JM subsumption:** CP1 uploads `00001.sst` as `xxx.sst`; CP2 re-uploads it as `yyy.sst`; JM subsumes CP1 (deleting `xxx.sst`), then CP3 bases on CP1 and reuses deleted `xxx.sst`. Fixed via `PreviousSnapshot.pruneFirstCheckpointSstFiles()`. *(Affected both RocksDB and ForSt.)* |
| **FLINK-39964** | `07bcbd9f1be` (`2026-07-29`) | Unrestorable checkpoint after `CLAIM` restore from native savepoint | First incremental checkpoint after `CLAIM`-mode restore reused savepoint SSTs as `RelativeFileStateHandle`s; `MetadataV2V3SerializerBase` resolved relative paths against the new checkpoint's exclusive dir on failover. Fixed by serializing external handles as absolute `FileStateHandle`s. *(Guarded by `RocksDBClaimSavepointThenCheckpointRestoreTest#testFirstCheckpointSurvivesMetadataRoundTrip`.)* |
| **FLINK-35570** | `fb5fd483f91` (`2024-06-12`) | Lost file-merged shared checkpoint handles | `RocksDBSnapshotStrategyBase` created `PlaceholderStreamStateHandle` without propagating `FileMergingSnapshotManager.isFileMergingHandle(handle)`, breaking shared-file lifecycle tracking when checkpoint file merging is enabled. |
| **FLINK-29913** | `6dcb10abf31`, `bde09516be2` (`2023-07-24`) | Live shared SSTs deleted while referenced by active checkpoints | `IncrementalRemoteKeyedStateHandle` keyed `SharedStateRegistry` by **local filename** (`00001.sst`). With `maxConcurrentCheckpoints > 1` or `NO_CLAIM` restore, re-uploaded files collided and JM deleted live SSTs. Fixed by keying on `PhysicalStateHandleID`. |
| **FLINK-26985** | `c0936deaf99` (`2022-04-01`) | Destroys restored external checkpoint / savepoint | Regression from `FLINK-24611`: lowest-checkpoint-ID subsumption deleted shared SSTs belonging to the initial restored checkpoint in `LEGACY` / `NO_CLAIM` mode. Fixed via `highestNotClaimedCheckpointID` and `createdByCheckpointID`. |
| **FLINK-25395** | `4691b665450` (`2022-01-11`) | TM abort deletes SSTs already referenced by newer checkpoints | Regression from `FLINK-24611`: TM reused unconfirmed SSTs and discarded them on TM-side checkpoint abort even when a later checkpoint already referenced them. Fixed by requiring JM confirmation before SST reuse. |
| **FLINK-7268** | `91a4b276171` (`2017-07-25`, Blocker) | Lost shared incremental state handles across ZooKeeper HA restarts | `SharedStateRegistry` was not properly scoped/re-registered across HA restarts, causing ZooKeeper-recovered incremental checkpoints to lose shared state references. |
| **FLINK-6537** | `4745d0c0822` (`2017-05-10`) | Shared state premature deletion / leak in incremental checkpoints | Key mismatch between shared-state registration and deregistration in incremental snapshots caused `SharedStateRegistry` to miscount or drop live shared SSTs. |

---

## 2. Local Disk Collisions, Rescale & Restore Lifecycle Hazards

| JIRA | Commit & Date | Failure Mode | Verified Root Cause & Fix |
|---|---|---|---|
| **FLINK-12296** | `ee60846dc58` (`2019-04-24`) | Direct local state loss on chained keyed operators | Local checkpoint dir was `.../chk_id/rocksdb` without `operator_id`; chaining two keyed operators in one task caused the second operator to **wipe the first operator's local RocksDB state**. Fixed by scoping to `.../chk_id/<operator_id>`. |
| **FLINK-38415** | `b4eaf3ce6fc` (`2025-09-26`) | Rescale restore failure (`IndexOutOfBounds`) | Temporary `RestoredDBInstance` DBs opened during `FLINK-31238` IngestDB rescaling kept auto-compaction enabled, mutating/deleting SSTs concurrently during ingestion. Fixed via `setDisableAutoCompactions(true)` on temp restore CFs. |
| **FLINK-38558** | `162025a9e0d` (`2025-10-31`) | Rescaled restore crash (`IllegalArgumentException` on key-group mismatch) | `RocksDBKeyedStateBackend.isSafeToReuseKVState()` unconditionally returned `true` even when `HeapPriorityQueueSetFactory` was active, allowing unsafe reuse across heap timers. |
| **FLINK-34050** | `534ea31e7ef`, `b048a9cd37d` (`2024-01/02`) | Over-deletion hazard & space amplification during key-group DB clipping | `clipDBWithKeyGroupRange` added RocksDB `deleteFilesInRange` to reclaim out-of-range SSTs during rescaling; follow-up `b048a9cd37d` added explicit `useDeleteFilesInRange` protection and stricter range guards. |
| **FLINK-35580** | `9b2b922a159`, `42757607f23`, `c11632674a8` (`2024-02..05`) | Restore metadata collision / cancellation race / native JVM crash | Deduplicating `RegisteredStateMetaInfoBase` risked collapsing distinct metadata without `RegisteredStateMetaInfoBase.Key`; unsynchronized `RocksDBWriteBatchWrapper` raced with task cancellation; async restore compaction lacked `ResourceGuard` and could invoke native RocksDB after close. |
| **FLINK-11094** | `b879a490ec0` (`2018-12-09`) | NPE / dropped unaccessed state on subsequent checkpoints | `RegisteredStateMetaInfoBase` stayed `null` after restore until user code accessed the state, crashing snapshots of unaccessed state. *(Guarded by `StateBackendTestBase#testSnapshotNonAccessedState`.)* |
| **FLINK-16686** | `01735fa853f` (`2025-10-02`) | Native compaction thread NPE in Java TTL compaction filter | Native RocksDB background compaction threads calling Java TTL filter callbacks lacked the user thread context `ClassLoader`. |

---

## 3. Silent Data Misreads, Iterator Bounds & Serializer Corruption (`silent_corruption_or_wrong_result`)

| JIRA | Commit & Date | Failure Mode | Verified Root Cause & Fix |
|---|---|---|---|
| **FLINK-9373** | `105b30686f7` (`2018-05-16`, Blocker) | **Silent state loss / truncated snapshots on DB read error** | `RocksIterator` only checked `isValid()` without checking `status()`. On internal RocksDB I/O or corruption errors, `isValid()` returned `false` and Flink silently stopped iterating mid-snapshot or mid-scan as if EOF were reached. Fixed by checking `status()` inside `RocksIteratorWrapper`. |
| **FLINK-40584** | `c3e2f30c6a7`, `ce32f1ef562`, `2d30c035068` (`2026-09-14/15`) | Silently dropped keys on `MapState`/timer scans & invalid iterator advance | Bounded prefix iterators copied shared `ReadOptions` without clearing inherited `prefixSameAsStart` / `iterate_lower_bound`. Separately, `MapState.remove()` on a cached resume key left an exhausted iterator advancing past EOF. Fixed by clearing inherited seek bounds on private `ReadOptions` copies and checking `isValid()` before `next()`. |
| **FLINK-36338** | `b14ab764a0a` (`2024-09-23`) | Silent wrong-key reads/writes under `AsyncKeyedStateBackendAdaptor` | `RocksDBKeyedStateBackend` did not override `setCurrentKeyAndKeyGroup()`, leaving `sharedRocksKeyBuilder` out of sync with `KeyContext` when called through the State V2 async adaptor. |
| **FLINK-34625** | `ea07f2cc79e` (`2026-10-26`) | Stale / expired state returned in PyFlink | PyFlink state read caching bypassed backend TTL expiration checks and lacked a clean key-context switch hook without record-triggered cleanup. |
| **FLINK-26852** | `241e819d82b` (`2022-03-30`) | Stale `MapState` entries silently survive `clear()` | `RocksDBMapState#clear()` caught and printed storage exceptions instead of throwing `FlinkRuntimeException`, silently leaving stale map entries behind. |
| **FLINK-17800** | `3516e37ae0a` (`2020-06-05`, Critical) | Silent skipped keys / missing windows in scans & full snapshots | Enabling RocksDB prefix extractors (`optimizeForPointLookup`) without `setTotalOrderSeek(true)` caused iterators to silently skip keys across key-groups. *(Later superseded by bounded prefix iterators in `FLINK-40584`.)* |
| **FLINK-12064** | `c5e4accffd4` (`2019-03-29`, Blocker) | Corrupt key bytes written into checkpoints after schema evolution | After restoring with a reconfigured key serializer, `RocksDBKeyedStateBackendBuilder` still passed the **old** `keySerializer` instead of `keySerializerProvider.currentSchemaSerializer()` to `RocksIncrementalSnapshotStrategy`. |
| **FLINK-11280** | `7a1147b9b8d` (`2019-01-08`) | Stale key serializer retained across restore | `RocksDBSerializedCompositeKeyBuilder` was eagerly created in the constructor before restore, retaining a stale key serializer if schema reconfiguration happened during restore. |
| **FLINK-11273** | `0b28bfd0d9f` (`2019-01-07`) | Concurrent deserialization corruption on Queryable State | `RocksDBMapState#getSerializedValue()` shared the mutable `dataInputView` buffer with the task event-processing thread. *(Guarded by `StateBackendTestBase#testValueStateRace`.)* |
| **FLINK-7700 / 7837** | `93456ff7c51`, `c6918564f7c`, `ce0f83e20ac`, `f176c917d56` (`2017-09..10`) | Stale merged windows & dropped immutable accumulators | `mergeNamespaces()` in List/Reducing/Aggregating states failed to delete source namespace keys (`7700`); `RocksDBAggregatingState.add()` ignored the return value of `aggFunction.add()` for immutable accumulators (`7837`). |

---

## 4. Six Design Rules Derived for Custom StateBackends

1. **Globally unique physical file IDs (`FLINK-29913`, `FLINK-6537`, `FLINK-7268`):** Never key shared remote files by local filename; always use globally unique immutable IDs (`PhysicalStateHandleID`) and re-register shared state cleanly across HA restarts.
2. **Confirmed-base pruning & file-merging propagation (`FLINK-25395`, `FLINK-38574`, `FLINK-35570`):** Never reuse unconfirmed files across checkpoints, prune re-uploaded files from older confirmed bases, and propagate file-merging lifecycle metadata on placeholder handles.
3. **Explicit path ownership & operator scoping (`FLINK-39964`, `FLINK-12296`):** Never persist relative paths for files outside the current checkpoint's exclusive directory, and scope every local state directory by `operatorId`.
4. **Strict `NO_CLAIM` immutability (`FLINK-26985`) & restore compaction freeze (`FLINK-38415`, `FLINK-11094`):** Never mutate/delete restored external files, freeze background compaction on temporary DBs during rescale ingest, and eagerly initialize state metadata for unaccessed states.
5. **Isolated `ReadOptions` & schema-current serializers (`FLINK-17800`, `FLINK-40584`, `FLINK-12064`, `FLINK-11280`):** Never inherit arbitrary user `ReadOptions` seek bounds onto internal iterators, and build key builders/snapshot strategies strictly from `currentSchemaSerializer()` after restore.
6. **Mandatory iterator `status()` checks, error propagation & thread-local deserializers (`FLINK-9373`, `FLINK-26852`, `FLINK-36338`, `FLINK-11273`):** Always check native iterator error status (never treat `isValid() == false` as clean EOF), never swallow `clear()` exceptions, sync key builders on every `setCurrentKeyAndKeyGroup()`, and never share mutable deserialization views across threads.
