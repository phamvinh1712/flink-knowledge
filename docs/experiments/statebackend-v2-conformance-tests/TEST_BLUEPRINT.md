---
title: "StateBackend Conformance & Regression Test Blueprint (6 Tests)"
category: experiment
flink_versions: ["2.5-SNAPSHOT"]
status: verified
last_verified: 2026-12-27
tags: [experiment, test-blueprint, lancedb, repo-miner]
---

# StateBackend Conformance & Regression Test Blueprint

- **Tests classified:** **6 / 6 (100.0% accounted)**
- **Portability to new StateBackends:** **6 `must_have`**, **0 `recommended`**, **0 `engine_specific`**
- **Classifier model:** `direct-verified`

## Cluster Summary

| Cluster | Total | `must_have` | `recommended` | `engine_specific` |
|---|---:|---:|---:|---:|
| `data_loss_and_checkpoint_durability` | 1 | 1 | 0 | 0 |
| `state_correctness_and_semantics` | 3 | 3 | 0 | 0 |
| `rescale_and_recovery` | 2 | 2 | 0 | 0 |
| `concurrency_cancellation_and_lifecycle` | 0 | 0 | 0 | 0 |
| `memory_and_resource_management` | 0 | 0 | 0 | 0 |
| `performance_and_config` | 0 | 0 | 0 | 0 |
| **TOTAL** | **6** | **6** | **0** | **0** |

## Cluster: `data_loss_and_checkpoint_durability` (1)

| Test ID | Portability | JIRA | Invariant Tested | Failure Prevented | Evidence |
|---|---|---|---|---|---|
| `StateBackendTestV2Base#testAsyncKeyedStateBackendSnapshot` | `must_have` | - | An AsyncKeyedStateBackend wired to StateExecutionController accurately snapshots and restores async ValueState updates into a valid KeyedStateHandle without state loss. | Dropped or corrupted asynchronous state updates across checkpoint snapshot and recovery on State V2 backends. | `void testAsyncKeyedStateBackendSnapshot() throws Exception` |

## Cluster: `state_correctness_and_semantics` (3)

| Test ID | Portability | JIRA | Invariant Tested | Failure Prevented | Evidence |
|---|---|---|---|---|---|
| `StateBackendTestV2Base#testKeyGroupedInternalPriorityQueue` | `must_have` | - | KeyGroupedInternalPriorityQueue created by an AsyncKeyedStateBackend preserves element ordering, polling, and key-group partitioning for single-element insertions. | Lost timers, out-of-order timer firing, or cross-key-group timer leaks in async State V2 operators. | `testKeyGroupedInternalPriorityQueue(false);` |
| `StateBackendTestV2Base#testKeyGroupedInternalPriorityQueueAddAll` | `must_have` | - | KeyGroupedInternalPriorityQueue created by an AsyncKeyedStateBackend preserves ordering, deduplication, and key-group partitioning under bulk addAll insertions. | Corrupted or dropped timer entries during bulk priority-queue restore or batch insertion on State V2 backends. | `testKeyGroupedInternalPriorityQueue(true);` |
| `StateBackendTestV2Base#testValueStateWorkWithTtl` | `must_have` | - | Async ValueState configured with StateTtlConfig executes updates and reads cleanly through StateExecutionController without serializer or wrapper failures. | Crashes, broken TTL wrappers, or corrupted values when enabling StateTtlConfig on State V2 ValueState. | `kvId.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofSeconds(1)).build());` |

## Cluster: `rescale_and_recovery` (2)

| Test ID | Portability | JIRA | Invariant Tested | Failure Prevented | Evidence |
|---|---|---|---|---|---|
| `StateBackendTestV2Base#testAsyncStateBackendScaleUp` | `must_have` | - | Async keyed state snapshotted at parallelism 2 across 10 key groups is accurately repartitioned and restored when scaling up to parallelism 5. | State loss, duplicate key ownership, or key-group boundary corruption when scaling up an AsyncKeyedStateBackend. | `testKeyGroupSnapshotRestore(2, 5, 10);` |
| `StateBackendTestV2Base#testAsyncStateBackendScaleDown` | `must_have` | - | Async keyed state snapshotted at parallelism 4 across 10 key groups is accurately merged and clipped when scaling down to parallelism 3. | Dropped keys, overlapping partition corruption, or failed multi-handle merges when scaling down an AsyncKeyedStateBackend. | `testKeyGroupSnapshotRestore(4, 3, 10);` |

