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
  - ../sources/flink-2.4-correctness-and-dataloss-audit.md
related:
  - checkpointing-and-state-overview.md
  - disaggregated-state-and-forst.md
  - forstdb-architectural-critique.md
tags: [state-backend, custom-state-backend, checkpointing, durability, data-loss, architecture]
---

# Flink `StateBackend` Interface, Integration & Data-Loss Prevention

Canonical blueprint for understanding how Apache Flink's `StateBackend` abstraction integrates with `StreamTask` execution, what is required to implement a custom `StateBackend`, and which protocol invariants prevent silent data loss or checkpoint corruption.

> **Version Boundary (`1.20` vs. `2.0+`):**
> - **Flink `1.20` & `2.0+`:** `StateBackend`, `StateBackendFactory`, `ConfigurableStateBackend`, `AbstractKeyedStateBackend`, `SnapshotStrategy`, `SnapshotStrategyRunner`, `CheckpointStateOutputStream`, `SharedStateRegistry`, and `RecoveryClaimMode` (`NO_CLAIM` / `CLAIM`).
> - **Flink `2.0+` only:** `AsyncKeyedStateBackend` (`State V2` / AEC), `AsyncKeyedStateBackendAdaptor` fallback, and removal of application-defined `StateBackend` configuration in favor of `StateBackendFactory` via `state.backend.type`.

---

## 1. Requirements to Implement a Custom `StateBackend`

Flink separates the **serializable factory** (`StateBackend`) from the **per-subtask runtime engines** (`CheckpointableKeyedStateBackend`, `AsyncKeyedStateBackend`, and `OperatorStateBackend`).

### Minimum Checklist for a Production Custom Backend

1. **Factory & Configuration (`StateBackend` + `StateBackendFactory`)**
   - Implement `StateBackend` (`Serializable`, thread-safe) declaring:
     - `useManagedMemory()` — whether Flink reserves TaskManager managed memory for native buffers/caches.
     - `supportsNoClaimRestoreMode()` — must return `true` only if your backend guarantees it never mutates or deletes restored external snapshot files.
     - `supportsSavepointFormat(SavepointFormatType)` — `CANONICAL` (portable cross-backend format) and/or `NATIVE`.
     - `supportsAsyncKeyedStateBackend()` — `true` only if you implement `AsyncKeyedStateBackend<K>`.
   - Implement `StateBackendFactory<MyBackend>` with a **public zero-argument constructor** so `StateBackendLoader` can instantiate it from `state.backend.type: com.example.MyStateBackendFactory`.
   - Optionally implement `ConfigurableStateBackend` to merge cluster/job `ReadableConfig` options.

2. **Operator State Backend (Reuse Built-In)**
   - Do **not** reimplement operator list/broadcast state from scratch. Delegate `createOperatorStateBackend(...)` to Flink's `DefaultOperatorStateBackendBuilder` (the same pattern used by `HashMapStateBackend`, `EmbeddedRocksDBStateBackend`, and `ForStStateBackend`).

3. **Sync Keyed State Engine (`AbstractKeyedStateBackend<K>`)**
   - Extend `AbstractKeyedStateBackend<K>` to inherit `InternalKeyContext`, `TtlStateFactory` wrapping, latency/size metrics wrapping, `cancelStreamRegistry`, and `InternalCheckpointListener`.
   - Implement `KeyedStateFactory.createOrUpdateInternalState(...)` returning `InternalKvState` implementations for all 5 Flink state types (`ValueState`, `ListState`, `MapState`, `ReducingState`, `AggregatingState`).
   - Partition all stored entries by **KeyGroup** (`[0..maxParallelism)` sliced to `keyGroupRange`) so rescaling works via key-group redistribution.
   - Implement key/namespace iterators (`getKeys`, `getKeysAndKeyGroups`, `getKeysAndNamespaces`), `PriorityQueueSetFactory.create(...)` for timers (either heap-backed or backend-backed), `snapshot(...)`, and `savepoint()` (`FullSnapshotResources` for `CANONICAL` savepoints).
   - Persist `StateMetaInfoSnapshot` (key, namespace, and value `TypeSerializerSnapshot`s) inside checkpoint metadata so schema evolution and serializer compatibility checks run on restore.

4. **Async Keyed State Engine (`AsyncKeyedStateBackend<K>`, Optional in `2.0+`)**
   - Only required if you want native non-blocking execution under State V2 / `AsyncExecutionController`.
   - Otherwise return `supportsAsyncKeyedStateBackend() = false`; `StreamTaskStateInitializerImpl` automatically wraps your sync backend in `AsyncKeyedStateBackendAdaptor`.
   - If implementing natively, you must implement `setup(StateRequestHandler)`, `createStateExecutor()`, `switchContext(RecordContext)`, and `snapshot(...)`. Note that as of `2.5-SNAPSHOT`, `StreamOperatorStateHandler` still throws `UnsupportedOperationException` for `CANONICAL` savepoints on `AsyncKeyedStateBackend`.

5. **Snapshot Execution (`SnapshotStrategy` + `SnapshotStrategyRunner`)**
   - Implement `SnapshotStrategy<KeyedStateHandle, SR>` and run it through `SnapshotStrategyRunner` so Flink manages async execution, `AsyncSnapshotCallable` cancellation, `CloseableRegistry` stream unblocking, and guaranteed `SnapshotResources.release()` cleanup.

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

Key integration detail on shutdown (`StreamOperatorStateHandler.dispose()`): Flink uses Guava `Closer` in reverse registration order to guarantee `close()` runs **before** `dispose()`. This ensures blocked checkpoint uploads abort before native memory or file handles are destroyed.

---

## 3. Five Protocol Invariants That Prevent Data Loss

Flink's `StateBackend` contract prevents data loss **only when both Flink and the custom backend uphold these five invariants**:

| # | Invariant | Flink Mechanism | What a Custom Backend Must Guarantee |
|---|---|---|---|
| **1** | **Point-in-time snapshot isolation** | `SnapshotStrategy.syncPrepareResources(chkId)` runs on the task mailbox thread between barrier alignment and post-barrier record processing; `asyncSnapshot(...)` runs off-thread. | Post-barrier writes must **never** mutate the frozen `SnapshotResources` view (use COW maps, LSM hardlinks/snapshots, or immutable MVCC epochs). |
| **2** | **Atomic output materialization** | `CheckpointStateOutputStream` separates `closeAndGetHandle()` (commit/retain) from `close()` (delete partial artifact on error/cancel). `AsyncSnapshotCallable` closes `snapshotCloseableRegistry` on abort. | Always register open streams with `snapshotCloseableRegistry`, call `closeAndGetHandle()` strictly on complete writes, and never publish partial files into a live cache or manifest before durable close. |
| **3** | **JM-authoritative shared file ownership** | `IncrementalRemoteKeyedStateHandle.discardState()` deletes shared files **only if `!isRegistered`** (TM-side pre-ACK failure). Once JM registers handles in `SharedStateRegistryImpl`, only JM deletes files when `lastUsedCheckpointID < lowestCheckpointID`. `AsyncCheckpointRunnable` calls `declineWithoutDiscard()` if the ACK RPC throws. | **Never** let a TaskManager delete remote files that may already be referenced by a completed or in-flight JM checkpoint. Transfer ownership cleanly and wait for JM subsumption/GC. |
| **4** | **`RecoveryClaimMode.NO_CLAIM` immutability** | `SharedStateRegistryImpl` tracks `highestNotClaimedCheckpointID` so JM never deletes files belonging to the restored external snapshot. | Never overwrite, compact-in-place, or delete restored remote files on startup or restore; write new files (or claim via full copy) so the original snapshot remains restorable. |
| **5** | **Lossless rescaling & schema evolution** | `KeyedStateHandle.getIntersection(KeyGroupRange)` + stable `StateHandleID` + persisted `StateMetaInfoSnapshot` (`TypeSerializerSnapshot`). | Key-group intersections must be exact (no dropped/duplicated keys across subtasks), `StateHandleID` must survive serialization unchanged, and serializer metadata must be validated on restore. |

---

## 4. Lessons from Verified ForStDB Violations (`release-2.4.0`)

Several verified correctness and data-loss bugs in Flink `2.4.0`'s `ForStStateBackend` (see [Correctness & Data-Loss Audit](../sources/flink-2.4-correctness-and-dataloss-audit.md) and [Correctness Reproducers](../experiments/forst-2.4-correctness-repros.md)) happen specifically where the implementation bypasses these core `StateBackend` invariants:

- **Invariant 2 violation (`CachedDataOutputStream`):** Publishes a cache entry to `FileBasedCache` during construction/write *before* `close()` succeeds, serving truncated/corrupt bytes to subsequent readers on failed writes.
- **Invariant 3 violation (`FileMappingManager.giveUpOwnership()`):** Splits file-deletion authority between TM-side reference counting (`FileMappingManager`) and JM-side `SharedStateRegistry`, causing either orphaned remote files on rollback or `FileNotFoundException` read crashes when ownership flips irreversibly.
- **Async boundary violation (`pipeline.object-reuse`):** Deferring record/key access into `AsyncExecutionController` without copying mutable reused objects silently overwrites queued records before the state callback executes.

### Historical RocksDB Failure Modes Across These Exact Boundaries (`2017–2026`)

Nine years of `apache/flink` git history confirm that **~70% of RocksDB's data-loss bugs occurred at the TM↔JM incremental SST ownership boundary** rather than inside RocksDB C++ (see [RocksDB Historical Data-Loss Audit](../sources/flink-rocksdb-dataloss-history.md)):

- **Delayed notification vs. JM subsumption (`FLINK-38574`):** Reusing a confirmed CP1 SST that CP2 re-uploaded and JM later deleted when subsuming CP1 → unrestorable checkpoint.
- **Relative path corruption on `CLAIM` restore (`FLINK-39964`):** Reused native savepoint SSTs serialized as relative handles resolved against the wrong checkpoint directory.
- **Registry key collision (`FLINK-29913`) & `NO_CLAIM` deletion (`FLINK-26985`):** Keying `SharedStateRegistry` by local filename or failing to guard `highestNotClaimedCheckpointID` caused JM to delete live or external-backup SSTs.
- **Local directory collision (`FLINK-12296`) & iterator/serializer bugs (`FLINK-40584`, `FLINK-17800`, `FLINK-12064`):** Missing `operatorId` scoping wiped chained operators' local state; inherited `ReadOptions` seek bounds or stale key serializers silently dropped or corrupted keys.

---

## 5. Related Notes

- [Source Audit: Flink `StateBackend` Interface, Integration & Durability Protocol](../sources/flink-statebackend-interface-audit.md) — Class-by-class line citations from `apache/flink` `master` (`f3753791160`).
- [Source Audit: Flink RocksDB StateBackend Historical Data-Loss Bugs (2017–2026)](../sources/flink-rocksdb-dataloss-history.md) — 13 commit-verified RocksDB data-loss and unrestorable-checkpoint bugs.
- [Source Audit: Flink RocksDB Performance Issues & Fixes (2017–2026)](../sources/flink-rocksdb-perf-history.md) — 10-year catalog of RocksDB memory, compaction, JNI/serialization, and rescale bottlenecks + 5 design principles for new StateBackends.
- [Checkpointing & State Backends Overview](checkpointing-and-state-overview.md) — Aligned/unaligned checkpoints and Heap vs. RocksDB vs. ForSt comparison.
- [ForStDB Architectural Critique (2.0–2.4.0)](forstdb-architectural-critique.md) — Full synthesis of ForStDB's design flaws.
