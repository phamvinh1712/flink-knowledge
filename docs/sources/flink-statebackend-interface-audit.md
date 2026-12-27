---
title: "Source Audit: Flink StateBackend Interface, Integration & Durability Protocol"
category: source
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
last_verified: 2026-12-27
sources:
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/StateBackend.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/ConfigurableStateBackend.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/StateBackendFactory.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/StateBackendLoader.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/AbstractStateBackend.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/KeyedStateBackend.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/KeyedStateFactory.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/CheckpointableKeyedStateBackend.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/AbstractKeyedStateBackend.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/AsyncKeyedStateBackend.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/SnapshotStrategy.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/SnapshotStrategyRunner.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/AsyncSnapshotCallable.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/CheckpointStateOutputStream.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/KeyedStateHandle.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/IncrementalRemoteKeyedStateHandle.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/SharedStateRegistry.java"
  - "apache/flink master (f3753791160): flink-runtime/.../runtime/state/SharedStateRegistryImpl.java"
  - "apache/flink master (f3753791160): flink-runtime/.../streaming/api/operators/StreamTaskStateInitializerImpl.java"
  - "apache/flink master (f3753791160): flink-runtime/.../streaming/api/operators/StreamOperatorStateHandler.java"
  - "apache/flink master (f3753791160): flink-runtime/.../streaming/runtime/tasks/SubtaskCheckpointCoordinatorImpl.java"
  - "apache/flink master (f3753791160): flink-runtime/.../streaming/runtime/tasks/AsyncCheckpointRunnable.java"
related:
  - ../topics/statebackend-interface-and-durability.md
  - ../topics/checkpointing-and-state-overview.md
  - flink-2.4-correctness-and-dataloss-audit.md
tags: [source-audit, state-backend, checkpointing, durability, data-loss, flink-runtime]
---

# Source Audit: Flink `StateBackend` Interface, Integration & Durability Protocol

Direct Java source audit of `apache/flink` (`master` commit `f3753791160`, `2.5-SNAPSHOT`; sync contracts apply across `1.20` and `2.0+`, while `AsyncKeyedStateBackend` and `StateBackendLoader` application-defined removal apply to `2.0+`).

---

## 1. Core `StateBackend` & Factory Contracts

| Class / Interface | Key Methods & Lines | Verified Behavior |
|---|---|---|
| `org.apache.flink.runtime.state.StateBackend` | `createKeyedStateBackend`, `createAsyncKeyedStateBackend`, `createOperatorStateBackend`, `supportsAsyncKeyedStateBackend`, `supportsNoClaimRestoreMode`, `supportsSavepointFormat`, `useManagedMemory` (`L45–L254`) | `Serializable`, thread-safe factory distributed with job config; defaults `supportsAsyncKeyedStateBackend() = false`, `supportsNoClaimRestoreMode() = false`, `supportsSavepointFormat(CANONICAL) = true`. |
| `org.apache.flink.runtime.state.StateBackendFactory<T>` | `createFromConfig(ReadableConfig, ClassLoader)` (`L34–L51`) | Required SPI entry point when configuring `state.backend.type` to a custom FQCN; instantiated via zero-arg constructor reflection. |
| `org.apache.flink.runtime.state.ConfigurableStateBackend` | `configure(ReadableConfig, ClassLoader)` (`L25–L46`) | Optional hook for backends needing cluster/job config parameters merged into an existing instance. |
| `org.apache.flink.runtime.state.StateBackendLoader` | `loadStateBackendFromConfig` (`L103–L165`), `fromApplicationOrConfigOrDefault` (`L261–L291`) | Resolves shortcuts (`hashmap`, `rocksdb`, `forst`) or loads custom `StateBackendFactory` via `Class.forName(...).asSubclass(StateBackendFactory.class).newInstance()`. Wraps with `ChangelogStateBackend` if `state.changelog.enabled` is true. Note at `L206`: Flink 2.0+ drops application-defined `StateBackend` instances. |
| `org.apache.flink.runtime.state.AbstractStateBackend` | `getCompressionDecorator`, abstract `createKeyedStateBackend` & `createOperatorStateBackend` (`L31–L65`) | Thin compatibility base class exposing `LatencyTrackingStateConfig.Builder` and `SizeTrackingStateConfig.Builder`. |

---

## 2. Sync vs. Async Keyed State Backends

| Class / Interface | Key Methods & Lines | Verified Behavior |
|---|---|---|
| `org.apache.flink.runtime.state.KeyedStateFactory` | `createOrUpdateInternalState(namespaceSerializer, stateDesc, snapshotTransformFactory, allowFutureMetadataUpdates)` (`L31–L97`) | Single factory method every keyed backend must implement to materialize `InternalKvState` (`Value`, `List`, `Map`, `Reducing`, `Aggregating`). |
| `org.apache.flink.runtime.state.KeyedStateBackend<K>` | `setCurrentKey`, `setCurrentKeyAndKeyGroup`, `getKeys`, `getKeysAndKeyGroups`, `getKeysAndNamespaces`, `getOrCreateKeyedState`, `getPartitionedState`, `applyToAllKeys`, `registerKeySelectionListener`, `getBackendTypeIdentifier` (`L34–L217`) | Extends `KeyedStateFactory`, `PriorityQueueSetFactory`, and `Disposable`. `getKeysAndKeyGroups` (`L121`) exists so callers can restore exact physical key-groups when `hashCode()` is non-deterministic across JVM runs. |
| `org.apache.flink.runtime.state.CheckpointableKeyedStateBackend<K>` | `getKeyGroupRange`, `savepoint(): SavepointResources<K>` (`L26–L49`) | Combines `KeyedStateBackend<K>` + `Snapshotable<SnapshotResult<KeyedStateHandle>>` + `Closeable`. |
| `org.apache.flink.runtime.state.AbstractKeyedStateBackend<K>` | `getOrCreateKeyedState` (`L372–L402`), `setCurrentKey` (`L255–L275`), `dispose` (`L235–L250`) | Automatically wraps created `InternalKvState` with `TtlStateFactory` and `MetricsTrackingStateFactory`, manages `keyValueStatesByName`, `cancelStreamRegistry`, `keyContext`, `keyGroupCompressionDecorator`, and `InternalCheckpointListener`. |
| `org.apache.flink.runtime.state.AsyncKeyedStateBackend<K>` (`2.0+`) | `setup(StateRequestHandler)`, `getOrCreateKeyedState`, `createStateInternal`, `createStateExecutor()`, `switchContext`, `requiresLegacySynchronousTimerSnapshots` (`L41–L151`) | Extends `Snapshotable<SnapshotResult<KeyedStateHandle>>`, `InternalCheckpointListener`, `PriorityQueueSetFactory`, `Disposable`, `Closeable`, `AsyncExecutionController.SwitchContextListener<K>`. |

---

## 3. Task Integration & Checkpoint Lifecycle

- **Initialization & Restore (`StreamTaskStateInitializerImpl.java`, `L170–L350`):**
  - Fetches `PrioritizedOperatorSubtaskState` from `TaskStateManager` (preferring task-local recovery copies over remote JM state).
  - If `isAsyncState == true` and `stateBackend.supportsAsyncKeyedStateBackend() == false`, automatically wraps the sync backend in `AsyncKeyedStateBackendAdaptor` (`L193–L215`).
  - Registers all backends and raw state input streams with `streamTaskCloseableRegistry` and cleans up (`close()` then `dispose()`) on any init failure (`L314–L350`).
- **Operator State Handler (`StreamOperatorStateHandler.java`, `L152–L360`):**
  - `dispose()` (`L152–L176`) uses Guava `Closer` (reverse execution order) so `close()` runs **before** `dispose()` — cancelling blocked I/O before native resources are freed.
  - `snapshotState(...)` (`L230–L320`) snapshots legacy sync timers (if `requiresLegacySynchronousTimerSnapshots`), invokes `streamOperator.snapshotState(snapshotContext)`, triggers `operatorStateBackend.snapshot(...)`, and triggers keyed backend `snapshot(...)` (or `prepareCanonicalSavepoint(...)` via `SavepointSnapshotStrategy` for canonical savepoints on sync backends; throws `UnsupportedOperationException("Not supported yet.")` for canonical savepoints on `AsyncKeyedStateBackend` at `L280–L282`).
  - Forwards `notifyCheckpointComplete` and `notifyCheckpointAborted` to `CheckpointListener` / `AsyncKeyedStateBackend` (`L343–L359`).
- **Subtask Coordinator (`SubtaskCheckpointCoordinatorImpl.java`, `L349–L540`):**
  - Enforces exact single-threaded mailbox order:
    1. `operatorChain.prepareSnapshotPreBarrier(checkpointId)` (`L351`)
    2. `operatorChain.broadcastEvent(CheckpointBarrier, isUnaligned)` (`L361`)
    3. `channelStateWriter.finishOutput(checkpointId)` (for unaligned checkpoints, `L369`)
    4. `takeSnapshotSync(...)` (`L377`) → collects `Map<OperatorID, OperatorSnapshotFutures>`
    5. `finishAndReportAsync(...)` (`L379`) → hands off to `AsyncCheckpointRunnable` on the async I/O thread pool.
  - On `ABORT` notification (`L482–L503`), cancels the in-flight `AsyncCheckpointRunnable`, records future aborted checkpoint IDs in `abortedCheckpointIds`, aborts `channelStateWriter`, and invokes `operatorChain.notifyCheckpointAborted(checkpointId)`.

---

## 4. Data-Loss Prevention Mechanisms (Verified Code Paths)

1. **Two-Phase Snapshot Isolation (`SnapshotStrategy.java` `L54–L86`, `SnapshotStrategyRunner.java` `L65–L114`):**
   - `syncPrepareResources(checkpointId)` runs synchronously on the task thread while stream processing is paused at the barrier, capturing an immutable point-in-time view (`SR extends SnapshotResources`).
   - `asyncSnapshot(snapshotResources, ...)` runs inside `AsyncSnapshotCallable` on a background thread and always invokes `snapshotResources.release()` in `finally` (`AsyncSnapshotCallable.java` `L73–L92`).
2. **Cancellation & Atomic Cleanup (`AsyncSnapshotCallable.java` `L59–L134`, `CheckpointStateOutputStream.java` `L36–L71`):**
   - `AsyncSnapshotTask` registers itself in the task's `CloseableRegistry`; cancellation closes `snapshotCloseableRegistry`, unblocking I/O streams.
   - `CheckpointStateOutputStream` enforces two distinct close paths: `closeAndGetHandle()` durably flushes and retains the artifact; `close()` (used by try-with-resources on exception/abort) deletes the incomplete file.
3. **Never-Discard-After-Upload Race Guard (`AsyncCheckpointRunnable.java` `L130–L157`):**
   - After `finalizeNonFinishedSnapshots()` succeeds, `AsyncCheckpointRunnable` transitions `RUNNING -> COMPLETED` and sends the ACK via `reportCompletedSnapshotStates(...)`.
   - If the ACK RPC throws, Flink explicitly calls `declineWithoutDiscard(reportFailure)` (`L147`) instead of deleting uploaded files, because the JobManager may have already applied the ACK and committed the checkpoint while only the response RPC failed.
4. **JobManager-Authoritative Shared State Ownership (`IncrementalRemoteKeyedStateHandle.java` `L199–L296`, `SharedStateRegistryImpl.java` `L78–L195`):**
   - `IncrementalRemoteKeyedStateHandle.discardState()` (`L224`) deletes `sharedState` **only if `!isRegistered`** (i.e. TM-side cleanup before JM registration). Once JM calls `registerSharedStates(...)`, TM never deletes shared files.
   - `SharedStateRegistryImpl.unregisterUnusedState(lowestCheckpointID)` (`L164–L195`) deletes a shared file only when `entry.lastUsedCheckpointID < lowestCheckpointID` **and** `entry.createdByCheckpointID > highestNotClaimedCheckpointID`.
   - Under `RecoveryClaimMode.NO_CLAIM`, `highestNotClaimedCheckpointID` prevents JM from deleting any file owned by the restored external checkpoint/savepoint.
5. **Key-Group Intersection & Handle Identity (`KeyedStateHandle.java` `L31–L54`):**
   - `getIntersection(KeyGroupRange)` ensures rescaled subtasks receive strictly non-overlapping slices of state without dropping or duplicating keys.
   - `getStateHandleId()` must remain constant across checkpoint serialization/deserialization (critical for `ChangelogStateBackendHandle` materialization).
