---
title: "Source Audit: ForStDB vs. Historical RocksDB Bugs (Unported Fixes & Regressions)"
category: source
flink_versions: ["2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
last_verified: 2026-12-27
sources:
  - "../experiments/rocksdb-full-499/RECEIPT.md"
  - "../experiments/rocksdb-full-499/CLUSTER_REPORT.md"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../restore/ForStIncrementalRestoreOperation.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../sync/ForStSyncMapState.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../ForStOperationUtils.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../ForStResourceContainer.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../ForStDBWriteBatchWrapper.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../sync/ForStSyncKeyedStateBackend.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../ForStKeyedStateBackend.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../restore/ForStHandle.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../ForStNativeMetricMonitor.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../ForStSharedResourcesFactory.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../fs/filemapping/FileMappingManager.java"
related:
  - flink-rocksdb-dataloss-history.md
  - flink-rocksdb-perf-history.md
  - ../topics/forstdb-architectural-critique.md
  - ../topics/statebackend-interface-and-durability.md
  - flink-2.4-correctness-and-dataloss-audit.md
tags: [source-audit, forst, rocksdb, data-loss, memory-leak, regression, unported-fixes]
---

# Source Audit: ForStDB vs. Historical RocksDB Bugs (`master` `f3753791160`)

> **100% Census Coverage Receipt:** Cross-checked all **36** post-fork (`>= 2024-04-01`) unported RocksDB `src/main` commits from the [499-Commit Census Receipt](../experiments/rocksdb-full-499/RECEIPT.md) and [Cluster Report](../experiments/rocksdb-full-499/CLUSTER_REPORT.md) directly against live `flink-statebackend-forst` source on `apache/flink` `master` (`f3753791160`, `2.5-SNAPSHOT`).

**Core Verdict:** Because `flink-statebackend-forst` was **forked/copy-pasted from `flink-statebackend-rocksdb` in 2024** across 100+ Java files without sharing restore, iterator, metrics, resource-factory, or `WriteBatch` code, post-fork RocksDB fixes routinely miss ForSt:
- **5 source-verified live bugs** remain unported in `flink-statebackend-forst` on `master` (**3 correctness/data-loss/lifecycle bugs** + **2 native memory/resource bugs** discovered by the 499-commit census).
- **1 entire bug class** (TM↔JM shared-file ownership split-brain) was architecturally reopened by `FileMappingManager`.
- **1 unported feature-parity gap (`FLINK-40297`)** — corrected below from an earlier bug misclassification.

---

## 1. Five Source-Verified Unported Bugs Live in ForStDB (`master` `f3753791160`)

| Historical RocksDB Bug | Category | RocksDB Fix | Live ForStDB Code Evidence (`master` `f3753791160`) | Impact in ForStDB |
|---|---|---|---|---|
| **FLINK-38415** (Auto-compaction during IngestDB rescale) | Rescale corruption / crash | `b4eaf3ce6fc` (`2025-09-26`): `.setDisableAutoCompactions(true)` on temp `RestoredDBInstance` CFs. | `ForStIncrementalRestoreOperation.restoreTempDBInstance()` (`L944–L980`) opens temp DBs using normal `columnFamilyOptionsFactory` with **zero calls to `setDisableAutoCompactions`**. | Background compaction mutates/deletes SSTs concurrently during IngestDB rescale → `IndexOutOfBounds` / restore failure. |
| **FLINK-40584** (`MapState` invalid iterator advance & inherited `ReadOptions` dropping keys) | Silent corruption / crash | `c3e2f30c6a7`, `ce32f1ef562`, `2d30c035068` (`2026-09-14/15`): `isValid()` guard before `next()`, bounded prefix iterators, and clearing `prefixSameAsStart` / `iterate_lower_bound`. | (1) `ForStSyncMapState.java` (`L664–L674`) runs `iterator.seek(startBytes); if (currentEntry != null && !currentEntry.deleted) iterator.next();` **without checking `iterator.isValid()`**. (2) `ForStOperationUtils.getForStIterator()` (`L161–L164`) and `ForStResourceContainer.getReadOptions()` (`L287–L296`) never strip user-configured `prefixSameAsStart` / `iterate_lower_bound`. | Advancing an exhausted native iterator after `MapState.remove()` deletes the resume key; silently dropped keys when user `ForStOptionsFactory` configures prefix/lower-bound read options. |
| **FLINK-35580** (`WriteBatchWrapper` cancellation/close race) | Lifecycle / cancel hang | `42757607f23` (`2024-05-07`): `RocksDBWriteBatchWrapper` checks `ensureNotCancelled()` in `put()`, `flush()`, and `close()`. | (1) `ForStDBWriteBatchWrapper.java` (`L65–L170`) declares `private volatile boolean cancelled;` and `markCancelled()`, **and never reads `cancelled` anywhere** (cancellation is dead code). (2) **Bonus bug:** `ForStSyncKeyedStateBackend.migrateStateValues()` (`L893–L898`) creates a local `batchWriter` but registers the wrong field (`writeBatchWrapper.getCancelCloseable()`) into `cancelStreamRegistry`. | Task cancellation cannot abort in-progress batch writes during recovery or migration; migration cancels the wrong wrapper handle. |
| **FLINK-39923** (`Statistics` JNI `shared_ptr` native memory leak) | **OOM / native leak** *(new from 499-commit census)* | `3e3e270c98d` (`2026-07-07`): close `dbOptions.statistics()` wrapper in `RocksDBNativeMetricMonitor.close()` and on partial init in `RocksDBHandle.close()`. | `ForStHandle.java` (`L151–L155`) passes `dbOptions.statistics()` (which allocates a fresh JNI `shared_ptr<Statistics>` wrapper) to `ForStNativeMetricMonitor`. `ForStNativeMetricMonitor.close()` (`L141–L147`) only sets `statistics = null;` and **never calls `IOUtils.closeQuietly(statistics)`**; `setStatistics()` (`L132–L137`) also checks `statistics != null` outside `synchronized (lock)`. | Native `StatisticsImpl` memory leaks on every task restart / failover when native statistics metrics are enabled, plus NPE race on close. |
| **FLINK-35556** (`SLOT_SHARED_MANAGED` wrong managed-memory flag) | **Memory accounting bug** *(new from 499-commit census)* | `dda7045b80c` (`2025-10-22`): fixed `SLOT_SHARED_MANAGED(false, ...)` → `SLOT_SHARED_MANAGED(true, ...)` in `RocksDBSharedResourcesFactory`. | `ForStSharedResourcesFactory.java` (`L39`) **still declares `SLOT_SHARED_MANAGED(false, MemoryShareScope.SLOT)`**. | Slot-shared managed memory factory misreports `isManaged()` as `false` (exact 1-line bug fixed in RocksDB a year earlier). |

---

## 2. Architectural Regression & Unported Feature Parity Gap

- **TM↔JM Shared File Ownership Split-Brain (Architectural Regression of `FLINK-25395 / 26985 / 29913`):**
  RocksDB spent `2021–2023` eliminating TM-side deletion of shared files so JM's `SharedStateRegistry` is the sole authority. `FileMappingManager.giveUpOwnership()` (`L314`) and `ForStFlinkFileSystem.giveUpOwnership()` (`L443`) reintroduce dual TM/JM deletion authority — reproduced deterministically in [Correctness Reproducers](../experiments/forst-2.4-correctness-repros.md).
- **`FLINK-40297` (`91bbaa59dda`, `2026-08-02`) — Unported FLIP-527 Feature Parity Gap *(Corrected from Bug)*:**
  - *Correction:* An earlier draft classified `FLINK-40297` as a live lossy POJO/TTL migration bug. Full diff + Jira inspection in the 499-commit census confirmed `FLINK-40297` is a **FLIP-527 extensibility hook** with unchanged default behavior (`migrate` defaults to identity).
  - *Actual gap in ForSt:* `ForStSyncKeyedStateBackend.migrateStateValues()` (`L899–L917`) still calls the pre-FLIP-527 4-arg `migrateSerializedValue(...)` without persisted snapshots, and async `ForStKeyedStateBackend` still has **no state value migration path at all**.

---

## 3. Fixed or Inherited in ForStDB (`master` `f3753791160`)

| Historical RocksDB Bug | Status in ForStDB | Version Boundary & Line-Verified Evidence |
|---|---|---|
| **FLINK-38574** (Delayed confirm reuses JM-deleted SST) | **Fixed on `master`** | Ported in `9b21a9716cc` (`2025-10-31`) to `ForStIncrementalSnapshotStrategy` / `ForStSnapshotStrategyBase` (`pruneFirstCheckpointSstFiles()`). **Still vulnerable in Flink `2.0–2.1`.** |
| **FLINK-39964** (`CLAIM` restore from native savepoint relative paths) | **Fixed on `master`** | Fixed centrally in `flink-runtime` `MetadataV2V3SerializerBase` (`07bcbd9f1be`, `2026-07-29`). **Still vulnerable in Flink `2.0–2.3`.** |
| **FLINK-35570** (`PlaceholderStreamStateHandle` file-merging flag) | **Fixed on `master`** | Verified present at `ForStSnapshotStrategyBase.java:356` (`FileMergingSnapshotManager.isFileMergingHandle(handle)`). |
| **FLINK-37668** (TTL compaction filter options in `CANDIDATE_CONFIGS`) | **Fixed on `master`** | Verified present at `ForStConfigurableOptions.java:403–404` (`COMPACT_FILTER_QUERY_TIME_AFTER_NUM_ENTRIES`, `COMPACT_FILTER_PERIODIC_COMPACTION_TIME`). |
| **FLINK-38558** (`isSafeToReuseKVState()` with heap timers) | **Fixed in Sync ForSt** | `ForStSyncKeyedStateBackend.java:1038–1040` checks `!(priorityQueueFactory instanceof HeapPriorityQueueSetFactory)`. *(Async `ForStKeyedStateBackend.java:623–625` returns `true`.)* |
| **FLINK-29913 / 26985 / 25395** (JM `SharedStateRegistry` side) | **Inherited on JM side** | Uses `IncrementalRemoteKeyedStateHandle` + `PhysicalStateHandleID` + `highestNotClaimedCheckpointID` on JM (undermined on TM side by `FileMappingManager`). |
| **FLINK-30461 / 34050 / 12296 / 12064 / 35580 (`Key`)** | **Inherited** | `tmpResourcesRegistry` wired; `useDeleteFilesInRange` guarded (`ForStConfigurableOptions.java:362`); paths scoped by `operatorIdentifier` + `attemptNumber` (`ForStStateBackend.java:797–802`); `currentSchemaSerializer()` passed; `RegisteredStateMetaInfoBase.Key` used (`ForStIncrementalRestoreOperation.java:680–843`). |
| **FLINK-17800** (`setTotalOrderSeek`) | **Superseded → Exposed** | RocksDB removed `setTotalOrderSeek` (`FLINK-23789`) and replaced protection with `FLINK-40584` (`2d30c035068`) — which **is missing in ForSt** (Section 1). |

---

## 4. Test Coverage Gap Correlation (`135` ForSt vs. `158` RocksDB Tests)

Full pure-Rust test extraction (`tools/repo-miner/`, indexed in LanceDB `search_tests`) shows a **1-to-1 correlation** between missing ForSt test classes in `flink-statebackend-forst/src/test/java` ([ForSt Test Blueprint](../experiments/forst-tests/TEST_BLUEPRINT.md), `135` tests: `12` `must_have`, `33` `recommended`, `90` `engine_specific`) and the live bugs above (compared against [RocksDB Test Blueprint](../experiments/rocksdb-tests/TEST_BLUEPRINT.md), `158` tests: `24` `must_have`):

| Missing Test Suite in `flink-statebackend-forst` | RocksDB Equivalent | Live Bug That Slipped Through in ForSt |
|---|---|---|
| **0 `MapState` / prefix-iterator tests** | `RocksDBMapStateTest` (5) + `RocksDBPrefixIteratorTest` (12) | **`FLINK-40584`** (invalid `iterator.next()` after `remove()` + inherited `ReadOptions` seek bounds) |
| **0 `WriteBatchWrapper` tests** | `RocksDBWriteBatchWrapperTest` (6, incl. `testAsyncCancellation`) | **`FLINK-35580`** (`ForStDBWriteBatchWrapper.cancelled` is dead code) |
| **0 `SharedResourcesFactory` tests** | `RocksDBSharedResourcesFactoryTest` (8) | **`FLINK-35556`** (`SLOT_SHARED_MANAGED(false)`) |
| **0 IngestDB auto-compaction tests** | `RocksDBAutoCompactionIngestRestoreTest` (1) | **`FLINK-38415`** (auto-compaction still enabled on temp IngestDB restore instances) |
| **0 `CachedDataOutputStream` tests** | *(Only `CachedDataInputStreamTest` (3) exists)* | **`CachedDataOutputStream` publish-before-close** cache corruption (`2.4.0` reproducer) |
| **0 async-snapshot cancel / `RecoveryTest` / `ClaimSavepoint` tests** | `RocksDBAsyncSnapshotTest` (4) + `RocksDBRecoveryTest` (8) + `RocksDBClaimSavepointThenCheckpointRestoreTest` (1) | **`0` `must_have` lifecycle/cancellation tests** in ForSt (vs. `6` in RocksDB); no `2↔7`/`2↔3` rescale matrix |

*(ForSt inherits `StateBackendTestBase` (`73` tests) via `ForStStateBackendTest` and `StateBackendTestV2Base` via `ForStStateBackendV2Test` — **however, [StateBackendTestV2Base](../experiments/statebackend-v2-conformance-tests/TEST_BLUEPRINT.md) contains only `6` tests total** (vs. `73` in V1), with zero shared conformance coverage for async `Map`/`List`/`Reducing`/`Aggregating` CRUD, schema evolution, unaccessed state, async snapshot cancellation, or `object-reuse`!)*

---

## 5. Structural Takeaway: Copy-Paste Fork Drift

`flink-statebackend-forst` duplicates `flink-statebackend-rocksdb` across **100+ Java source files** instead of factoring shared restore, iterator, metrics, resource-factory, and batch-write infrastructure into a common module. As a result, every newly discovered RocksDB correctness, memory-accounting, or native-leak fix (`FLINK-38415`, `FLINK-40584`, `FLINK-39923`, `FLINK-35556`) silently leaves ForStDB exposed unless contributors manually patch both backends.
