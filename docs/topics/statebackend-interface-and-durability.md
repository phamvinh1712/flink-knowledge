---
title: "Flink StateBackend Interface, Integration & Data-Loss Prevention"
category: topic
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
last_verified: 2026-12-27
sources:
  - ../sources/flink-statebackend-interface-audit.md
  - ../sources/flink-rocksdb-dataloss-history.md
  - ../sources/flink-rocksdb-perf-history.md
  - ../experiments/statebackend-conformance-tests/TEST_BLUEPRINT.md
  - ../experiments/rocksdb-tests/TEST_BLUEPRINT.md
related:
  - checkpointing-and-state-overview.md
  - disaggregated-state-and-forst.md
  - forstdb-architectural-critique.md
tags: [state-backend, custom-state-backend, checkpointing, durability, data-loss, conformance-tests, architecture]
---

# Flink `StateBackend` Interface, Integration & Data-Loss Prevention

Canonical engineering blueprint for building a custom Apache Flink `StateBackend`: required interfaces, `StreamTask` lifecycle wiring, the 5 protocol invariants that prevent data loss, and the **128 `must_have` conformance/regression tests** mined from `apache/flink`.

> **Version Boundary (`1.20` vs. `2.0+`):**
> - **Flink `1.20` & `2.0+`:** `StateBackend`, `StateBackendFactory`, `ConfigurableStateBackend`, `AbstractKeyedStateBackend`, `SnapshotStrategy`, `SnapshotStrategyRunner`, `CheckpointStateOutputStream`, `SharedStateRegistry`, and `RecoveryClaimMode` (`NO_CLAIM` / `CLAIM`).
> - **Flink `2.0+` only:** `AsyncKeyedStateBackend` (`State V2` / AEC), `AsyncKeyedStateBackendAdaptor` fallback, and removal of application-defined `StateBackend` config in favor of `StateBackendFactory` via `state.backend.type`.

---

## 1. Minimum Checklist to Implement a Custom `StateBackend`

Flink separates the **serializable factory** (`StateBackend`) from the **per-subtask runtime engines** (`CheckpointableKeyedStateBackend`, `AsyncKeyedStateBackend`, and `OperatorStateBackend`). Full 22-class line citations: [StateBackend Interface Audit](../sources/flink-statebackend-interface-audit.md).

1. **Factory & Configuration (`StateBackend` + `StateBackendFactory`)**
   - Implement `StateBackend` (`Serializable`, thread-safe): declare `useManagedMemory()`, `supportsNoClaimRestoreMode()` (`true` *only* if restored external files are strictly immutable), `supportsSavepointFormat(SavepointFormatType)`, and `supportsAsyncKeyedStateBackend()`.
   - Implement `StateBackendFactory<MyBackend>` with a **public zero-arg constructor** for `state.backend.type: com.example.MyStateBackendFactory`; optionally implement `ConfigurableStateBackend`.
2. **Operator State Backend (Reuse Built-In)**
   - Delegate `createOperatorStateBackend(...)` to `DefaultOperatorStateBackendBuilder` (same pattern used by Heap, RocksDB, and ForSt).
3. **Sync Keyed State Engine (`AbstractKeyedStateBackend<K>`)**
   - Extend `AbstractKeyedStateBackend<K>` to inherit `InternalKeyContext`, `TtlStateFactory`, latency/size tracking, `cancelStreamRegistry`, and `InternalCheckpointListener`.
   - Implement `createOrUpdateInternalState(...)` for all 5 state types (`Value`, `List`, `Map`, `Reducing`, `Aggregating`), partition entries by **KeyGroup** (`[0..maxParallelism)`), implement key/namespace iterators (`getKeys`, `getKeysAndKeyGroups`, `getKeysAndNamespaces`), `PriorityQueueSetFactory` (timers), `snapshot(...)`, `savepoint()` (`FullSnapshotResources`), and `StateMetaInfoSnapshot` persistence.
   - Override `setCurrentKeyAndKeyGroup()` if your backend caches serialized key prefixes (`FLINK-36338`).
4. **Async Keyed State Engine (`AsyncKeyedStateBackend<K>`, Optional in `2.0+`)**
   - Return `supportsAsyncKeyedStateBackend() = false` to get automatic wrapping via `AsyncKeyedStateBackendAdaptor`, or implement `setup(StateRequestHandler)`, `createStateExecutor()`, `switchContext(RecordContext)`, and `snapshot(...)`. Note: `StreamOperatorStateHandler` still throws `UnsupportedOperationException` for `CANONICAL` savepoints on `AsyncKeyedStateBackend` in `2.5-SNAPSHOT`.
5. **Snapshot Execution (`SnapshotStrategy` + `SnapshotStrategyRunner`)**
   - Run snapshots through `SnapshotStrategyRunner` so Flink manages async execution, `AsyncSnapshotCallable` cancellation, `CloseableRegistry` stream unblocking, and guaranteed `SnapshotResources.release()` cleanup (including pre-start cancellation — `FLINK-5146`).

---

## 2. How Flink Integrates `StateBackend` into `StreamTask`

```text
Configuration / state.backend.type
        │
        ▼
StateBackendLoader  ──(optional)──►  ChangelogStateBackend wrapper
        │
        ▼
StreamTaskStateInitializerImpl
  ├─ Pulls PrioritizedOperatorSubtaskState (local recovery copy first, JM state second)
  ├─ Calls stateBackend.createKeyedStateBackend(...) / createAsyncKeyedStateBackend(...)
  ├─ Registers backend + raw streams in streamTaskCloseableRegistry
  └─ Attaches InternalTimeServiceManager (timers)
        │
        ▼
StreamOperatorStateHandler  ◄──►  SubtaskCheckpointCoordinatorImpl (Task Mailbox Thread)
  1. prepareSnapshotPreBarrier(chkId)       [drain async in-flight state requests]
  2. broadcastEvent(CheckpointBarrier)      [emit barrier downstream]
  3. takeSnapshotSync(...)                  [SnapshotStrategy.syncPrepareResources()]
  4. AsyncCheckpointRunnable (I/O pool)     [SnapshotStrategy.asyncSnapshot() -> ACK JM]
  5. notifyCheckpointComplete / Aborted / Subsumed  [JM callbacks back to backend]
  6. dispose()                              [close() cancels I/O -> dispose() frees memory]
```

Shutdown ordering (`StreamOperatorStateHandler.dispose()`): Flink uses Guava `Closer` in reverse registration order so `close()` aborts blocked checkpoint I/O **before** `dispose()` frees native memory or file handles.

---

## 3. Five Protocol Invariants That Prevent Data Loss

| # | Invariant | Flink Mechanism | Custom Backend Contract | Primary Historical Evidence |
|---|---|---|---|---|
| **1** | **Point-in-time snapshot isolation** | `syncPrepareResources(chkId)` runs on the mailbox thread before post-barrier records; `asyncSnapshot(...)` runs off-thread. | Post-barrier writes must **never** mutate the frozen `SnapshotResources` view (COW maps, LSM snapshots, or MVCC epochs); copy state metadata maps during sync phase (`FLINK-8699`). | [RocksDB Data-Loss History](../sources/flink-rocksdb-dataloss-history.md) |
| **2** | **Atomic output materialization** | `CheckpointStateOutputStream` separates `closeAndGetHandle()` (commit) from `close()` (delete partial artifact). `AsyncSnapshotCallable` closes `snapshotCloseableRegistry` on abort. | Register open streams with `snapshotCloseableRegistry`, commit strictly on complete write, and never publish partial files into live caches/manifests before durable close (`CachedDataOutputStream` bug in ForSt `2.4.0`). | [ForSt 2.4 Reproducers](../experiments/forst-2.4-correctness-repros.md) |
| **3** | **JM-authoritative shared file ownership** | `IncrementalRemoteKeyedStateHandle.discardState()` deletes shared files **only if `!isRegistered`**. Once JM registers in `SharedStateRegistryImpl`, only JM deletes files. `AsyncCheckpointRunnable` calls `declineWithoutDiscard()` if ACK RPC fails. | Never key shared files by local filename (`FLINK-29913`), never reuse unconfirmed files (`FLINK-25395`), prune re-uploaded files from older confirmed bases (`FLINK-38574`), and never split deletion authority across TM and JM (`FileMappingManager.giveUpOwnership()`). | [RocksDB Data-Loss History](../sources/flink-rocksdb-dataloss-history.md) · [ForSt Bug Gap Audit](../sources/forst-vs-rocksdb-bug-gap-audit.md) |
| **4** | **`RecoveryClaimMode.NO_CLAIM` immutability** | `SharedStateRegistryImpl` tracks `highestNotClaimedCheckpointID` so JM never deletes external snapshot files. | Never mutate, compact-in-place, or delete restored external files (`FLINK-26985`); serialize external handles as absolute paths (`FLINK-39964`); freeze compaction on temp restore DBs (`FLINK-38415`). | [RocksDB Data-Loss History](../sources/flink-rocksdb-dataloss-history.md) |
| **5** | **Lossless rescaling, iteration & schema evolution** | `KeyedStateHandle.getIntersection(KeyGroupRange)` + stable `StateHandleID` + `StateMetaInfoSnapshot` (`TypeSerializerSnapshot`). | Partition keys by `[keyGroup \| key \| namespace \| userKey]`; check native iterator `status()` (`FLINK-9373`); bound prefix scans to `[prefix, nextPrefix)` without inherited seek restrictions (`FLINK-40584`); initialize unaccessed state metadata (`FLINK-11094`). | [RocksDB Perf & Design Learnings](../sources/flink-rocksdb-perf-history.md) |

---

## 4. Conformance & Regression Test Blueprint (`436` Mined Tests → `128` `must_have`)

Any new `StateBackend` must pass **five complementary test suites** mined 100% from `apache/flink` (`tools/repo-miner/`, queryable via LanceDB `search_tests`):

| Test Suite | Total Tests | `must_have` | `recommended` | `engine_specific` | What It Enforces |
|---|---:|---:|---:|---:|---|
| **[`StateBackendTestBase`](../experiments/statebackend-conformance-tests/TEST_BLUEPRINT.md)** (`flink-runtime`, V1) | 73 | **57** | 15 | 1 | Core sync State V1 contract: all 5 state types, null/default/merging semantics, Kryo/POJO schema evolution, uneven key-group rescaling (`15↔77`), unaccessed state snapshots, and concurrent access races. |
| **[`StateBackendTestV2Base`](../experiments/statebackend-v2-conformance-tests/TEST_BLUEPRINT.md)** (`flink-runtime`, V2) | 6 | **6** | 0 | 0 | **Thin shared async State V2 harness (only 6 tests vs. 73 in V1!):** async snapshot, scale-up (`2→5`), scale-down (`4→3`), priority queues, and `ValueState` TTL. **Missing:** async `Map`/`List`/`Reducing`/`Aggregating` semantics, schema evolution, unaccessed state, cancellation, and `object-reuse`. |
| **[`flink-runtime/asyncprocessing`](../experiments/aec-tests/TEST_BLUEPRINT.md)** (`AEC` runtime) | 64 | **29** | 21 | 14 | Async execution ordering invariants: `EpochManager` watermark/checkpoint drain, `KeyAccountingUnit` per-key locking, `AbstractStateIterator` partial loading, derived-request deadlock prevention (`testManyAsyncProcessWithKey`), and async exception propagation. *(Still has `0` `pipeline.object-reuse` tests.)* |
| **[`flink-statebackend-rocksdb`](../experiments/rocksdb-tests/TEST_BLUEPRINT.md)** (`src/test/java`) | 158 | **24** | 39 | 95 | Hard-won production regression guards: `CLAIM` savepoint→checkpoint round-trip (`FLINK-39964`), neighbor tombstone isolation on empty/cleared `MapState` (`FLINK-40584`), async snapshot cancellation & pre-start disposal (`FLINK-5146`), and non-multiple rescaling (`2↔7`, `2↔3`). |
| **[`flink-statebackend-forst`](../experiments/forst-tests/TEST_BLUEPRINT.md)** (`src/test/java`) | 135 | **12** | 33 | 90 | Async State V2 batch execution (`ForStStateExecutorTest`), async `ListState` merge/TTL (`ForStListStateTest`), async/sync schema migration (`ForStStateMigrationTest`), and late-notification incremental snapshots. *(Exposes `0` `must_have` lifecycle/cancellation tests — see [ForSt Gap Audit](../sources/forst-vs-rocksdb-bug-gap-audit.md).)* |
| **TOTAL** | **436** | **128** | **108** | **200** | Extend `StateBackendTestBase` + `StateBackendTestV2Base` (note V2's 6-test gap!), port the `24` RocksDB regression guards, and verify async ordering + `object-reuse` invariants. |

### Priority Verification Matrix (Invariant → Required Tests)

- **Snapshot Isolation & Durability (5 `must_have`):** `StateBackendTestBase#testSnapshotNonAccessedState`, `testEmptyStateCheckpointing`, `EmbeddedRocksDBStateBackendTest#testCompletingSnapshot`, `RocksDBAsyncSnapshotTest#testCleanupOfSnapshotsInFailureCase`, `RocksDBClaimSavepointThenCheckpointRestoreTest#testFirstCheckpointSurvivesMetadataRoundTrip`.
- **State & Iterator Semantics (50 `must_have`):** All `Value`/`List`/`Map`/`Reducing`/`Aggregating` CRUD, null-guard, `mergeNamespaces`, `applyToAllKeys`, `getKeys*`, and priority-queue tests in `StateBackendTestBase` + neighbor-tombstone guards (`RocksDBMapStateTest#testEmptyMapDoesNotScanDeletedEntriesOfNextKey`, `testClearDoesNotScanDeletedEntriesOfNextKey`, `testIteratorCacheReloadDoesNotScanDeletedEntriesOfNextKey`) + 1-/2-byte key-group prefix decoding (`RocksDBRocksStateKeysIteratorTest#testIterator`).
- **Rescaling & Schema Evolution (18 `must_have`):** `StateBackendTestBase` Kryo/POJO registration-order resilience + uneven `15↔77` key-group rescale tests + `RocksDBRecoveryTest` (`1→2`, `2↔8`, `2↔7`, `2↔3`, `2→1`) + `RocksIncrementalCheckpointRescalingTest` (`testScalingUp`, `testScalingDown`).
- **Concurrency, Cancellation & Disposal (8 `must_have`):** `StateBackendTestBase#testValueStateRace`, `testCheckConcurrencyProblemWhenPerformingCheckpointAsync`, `RocksDBAsyncSnapshotTest#testFullyAsyncSnapshot`, `testCancelFullyAsyncCheckpoints`, and `EmbeddedRocksDBStateBackendTest` snapshot cancel/dispose suite (`testDismissingSnapshot`, `testDismissingSnapshotNotRunnable`, `testCancelRunningSnapshot`, `testReleasingSnapshotAfterBackendClosed`).

---

## 5. Deep-Dive References

- **Interface & Runtime Wiring:** [StateBackend Interface Audit](../sources/flink-statebackend-interface-audit.md) (22 classes)
- **Bug & Performance Blueprints (499-Commit Census):** [RocksDB Data-Loss History](../sources/flink-rocksdb-dataloss-history.md) · [RocksDB Perf & Resource Learnings](../sources/flink-rocksdb-perf-history.md) · [499-Commit Cluster Report](../experiments/rocksdb-full-499/CLUSTER_REPORT.md)
- **What NOT to Repeat (ForStDB):** [ForStDB Architectural Critique](forstdb-architectural-critique.md) · [ForSt vs. RocksDB Bug Gap Audit](../sources/forst-vs-rocksdb-bug-gap-audit.md)
