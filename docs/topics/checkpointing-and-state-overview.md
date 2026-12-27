---
title: Checkpointing & State Backends Overview
category: topic
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-27
sources:
  - sources/flip-423-disaggregated-state.md
  - sources/flink-2.4-forst-source-audit.md
  - sources/flink-2.4-checkpoint-and-transfer-audit.md
  - sources/flink-statebackend-interface-audit.md
  - experiments/aec-commits/CLUSTER_REPORT.md
related:
  - topics/disaggregated-state-and-forst.md
  - topics/forstdb-architectural-critique.md
  - topics/statebackend-interface-and-durability.md
  - OPEN_QUESTIONS.md
tags: [checkpointing, state-backend, rocksdb, forst, chandy-lamport, flip-455, aec]
---

# Checkpointing & State Backends Overview

## Summary

Apache Flink achieves fault-tolerant stateful stream processing via periodic distributed snapshots based on Asynchronous Barrier Snapshotting (ABS, a variant of Chandy-Lamport). State is managed locally by pluggable state backends in Flink 1.20 (`HashMapStateBackend`, `EmbeddedRocksDBStateBackend`) and extended in Flink 2.0–2.5 with disaggregated remote state (`ForStStateBackend`) paired with asynchronous state execution (`AsyncExecutionController`).

## Checkpointing Modes

### Aligned Checkpoints (Default)
- Checkpoint barriers flow inline with records.
- Operators with multiple input channels pause already-aligned channels until barriers arrive on all channels.
- **Trade-off:** Minimal checkpoint size (no in-flight buffers persisted), but barrier alignment time spikes under heavy backpressure.

### Unaligned Checkpoints
- Enabled via `execution.checkpointing.unaligned.enabled: true` (often paired with `execution.checkpointing.aligned-checkpoint-timeout`).
- Barriers overtake in-flight network buffers; buffered records are snapshotted as part of channel state.
- **Trade-off:** Predictable checkpoint completion under network backpressure, at the cost of larger checkpoint payloads and higher I/O.

### Async State Checkpointing (`FLIP-455`, Verified in `2.4.0`–`master`)

Flink `2.0–2.5` does **not** serialize in-flight `RecordContext` or `StateFuture` queues into checkpoint snapshots. Instead, it guarantees point-in-time correctness by **synchronously draining all in-flight and incomplete async requests to `0`** on the Task mailbox thread *before* broadcasting the checkpoint barrier or freezing ForSt's SST files:

```mermaid
sequenceDiagram
    participant Coord as SubtaskCheckpointCoordinator (Mailbox)
    participant Op as AsyncOperator / AEC
    participant ForSt as ForSt DB (C++ / JNI)
    participant IO as Async I/O Pool

    Coord->>Op: 1. prepareSnapshotPreBarrier(chkId)
    loop drainInflightRecords(0, forceToWait=true) until inFlightRecordNum == 0
        Op->>Op: mailboxExecutor.tryYield() (run ready callbacks & derived futures)
        Op->>ForSt: triggerIfNeeded(true) (force-flush bypassing batchSize/timeout)
        Op->>Op: waitForNewMails() (notifyLock.wait(1))
    end
    Coord->>Coord: 2. broadcastEvent(CheckpointBarrier, isUnaligned)
    Coord->>Op: 3. takeSnapshotSync() -> userFunction.snapshotState()
    Op->>Op: Second drainInflightRecords(0) for UDF-issued async writes (FLINK-36823)
    Coord->>ForSt: 4. syncPrepareResources(): ResourceGuard lease + disableFileDeletions() + getLiveFiles(true)
    Note over Coord,Op: Post-barrier records resume immediately on Mailbox thread
    Coord->>IO: 5. asyncSnapshot(): giveUpOwnership() or 64 KB CopyDataTransferStrategy
    IO->>ForSt: 6. finally: enableFileDeletions(false) + lease.close()
```

#### Verified Code Paths & Failure Modes (`release-2.4.0`–`master`)
1. **Unaligned checkpoint stall (`AbstractAsyncKeyOrderedStreamOperator.java:256-260`, `SubtaskCheckpointCoordinatorImpl.java:351-361`):** Because `drainInflightRecords(0)` executes *before* `broadcastEvent()`, slow remote S3 reads or hot keys serialized 1-by-1 in `KeyAccountingUnit` stall barrier forwarding even when unaligned checkpoints are enabled.
2. **Checkpoint hang on leaked `RecordContext` / key lock (`AsyncExecutionController.java:441-485`):** With `forceToWait = true`, `drainInflightRecords(0)` never bails out (comment at `L475-476`: *"What if we force to wait here but cannot make any progress? There must be a bug."*). Any leaked key lock (such as the `pipeline.object-reuse` bug in [ForSt 2.4 Reproducers](../experiments/forst-2.4-correctness-repros.md)) hangs checkpoints until timeout.
3. **Irreversible `giveUpOwnership()` after drain succeeds:** Even though Steps 1–4 capture a clean point-in-time DB view, Step 5 flips SST ownership to `NOT_OWNED` with no rollback on checkpoint abort—causing orphaned SSTs or JM-deleted-file races (`FLINK-37686`).
4. **Canonical savepoints unsupported (`StreamOperatorStateHandler.java:280-282`):** `AsyncKeyedStateBackend` throws `UnsupportedOperationException` on canonical savepoint requests, forcing full-copy native savepoints while holding `db.disableFileDeletions()`.

## State Backends (`1.20` vs. `2.0–2.5`)

| Backend | Primary Storage | Flink Version | Savepoint Formats | Key Characteristic |
| :--- | :--- | :--- | :--- | :--- |
| `HashMapStateBackend` | JVM Heap | 1.20 / 2.0–2.5 | Canonical + Native | Fast object access, GC-sensitive, bounded by TaskManager heap |
| `EmbeddedRocksDBStateBackend` | Local NVMe/SSD + off-heap | 1.20 / 2.0–2.5 | Canonical + Native | Out-of-core LSM-tree, supports State Processor API, bounded by local disk |
| `ForStStateBackend` | Remote DFS/S3 + local `FileBasedCache` | 2.0–2.5 | **Native only** (`ForStStateBackend.java:638-640`) | Conditional zero-copy incremental checkpoints (`FLIP-428`), but TaskManager-local compaction (`FLIP-430` absent in `2.4.0`), full-copy savepoints, and local-disk sync fallbacks — see [Disaggregated State & ForSt](disaggregated-state-and-forst.md) and [ForSt Critique](forstdb-architectural-critique.md) |

## Key Config Keys
- `state.backend.type` (`hashmap`, `rocksdb`, `forst`)
- `execution.checkpointing.interval`
- `execution.checkpointing.unaligned.enabled`
- `execution.checkpointing.incremental`
- `taskmanager.network.memory.buffer-debloat.enabled`

## Open Questions
- See [Open Questions](../OPEN_QUESTIONS.md) for empirical buffer-debloating vs. unaligned-checkpoint interaction under skewed joins and ForSt vs. RocksDB P99 crossover thresholds.
