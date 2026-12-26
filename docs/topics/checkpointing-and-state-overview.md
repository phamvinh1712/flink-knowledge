---
title: Checkpointing & State Backends Overview
category: topic
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4"]
status: verified
confidence: high
last_verified: 2026-12-26
sources:
  - sources/flip-423-disaggregated-state.md
  - sources/flink-2.4-forst-source-audit.md
  - sources/flink-2.4-checkpoint-and-transfer-audit.md
related:
  - topics/disaggregated-state-and-forst.md
  - topics/forstdb-architectural-critique.md
  - OPEN_QUESTIONS.md
tags: [checkpointing, state-backend, rocksdb, forst, chandy-lamport, flip-455]
---

# Checkpointing & State Backends Overview

## Summary

Apache Flink achieves fault-tolerant stateful stream processing via periodic distributed snapshots based on Asynchronous Barrier Snapshotting (ABS, a variant of Chandy-Lamport). State is managed locally by pluggable state backends in Flink 1.20 (`HashMapStateBackend`, `EmbeddedRocksDBStateBackend`) and extended in Flink 2.0–2.4 with disaggregated remote state (`ForStStateBackend`) paired with asynchronous state execution (`AsyncExecutionController`).

## Checkpointing Modes

### Aligned Checkpoints (Default)
- Checkpoint barriers flow inline with records.
- Operators with multiple input channels pause already-aligned channels until barriers arrive on all channels.
- **Trade-off:** Minimal checkpoint size (no in-flight buffers persisted), but barrier alignment time spikes under heavy backpressure.

### Unaligned Checkpoints
- Enabled via `execution.checkpointing.unaligned.enabled: true` (often paired with `execution.checkpointing.aligned-checkpoint-timeout`).
- Barriers overtake in-flight network buffers; buffered records are snapshotted as part of channel state.
- **Trade-off:** Predictable checkpoint completion under network backpressure, at the cost of larger checkpoint payloads and higher I/O.

### Async State Checkpointing (`FLIP-455`, Verified in `release-2.4.0`)
- In `AbstractAsyncKeyOrderedStreamOperator.java:256-260`, `prepareSnapshotPreBarrier()` calls `asyncExecutionController.drainInflightRecords(0)`.
- Rather than snapshotting in-flight async `RecordContext` / `StateFuture` queues, Flink `2.4.0` **synchronously drains all in-flight async records and remote S3/DFS callbacks to `0`** before forwarding the barrier and starting `snapshotState()`.
- Consequence: slow remote reads or skewed hot-key queues in AEC directly stall checkpoint start even when unaligned checkpoints are enabled.

## State Backends (`1.20` vs. `2.0–2.4`)

| Backend | Primary Storage | Flink Version | Savepoint Formats | Key Characteristic |
| :--- | :--- | :--- | :--- | :--- |
| `HashMapStateBackend` | JVM Heap | 1.20 / 2.0–2.4 | Canonical + Native | Fast object access, GC-sensitive, bounded by TaskManager heap |
| `EmbeddedRocksDBStateBackend` | Local NVMe/SSD + off-heap | 1.20 / 2.0–2.4 | Canonical + Native | Out-of-core LSM-tree, supports State Processor API, bounded by local disk |
| `ForStStateBackend` | Remote DFS/S3 + local `FileBasedCache` | 2.0–2.4 | **Native only** (`ForStStateBackend.java:638-640`) | Conditional zero-copy incremental checkpoints (`FLIP-428`), but TaskManager-local compaction (`FLIP-430` absent in `2.4.0`), full-copy savepoints, and local-disk sync fallbacks — see [Disaggregated State & ForSt](disaggregated-state-and-forst.md) and [ForSt Critique](forstdb-architectural-critique.md) |

## Key Config Keys
- `state.backend.type` (`hashmap`, `rocksdb`, `forst`)
- `execution.checkpointing.interval`
- `execution.checkpointing.unaligned.enabled`
- `execution.checkpointing.incremental`
- `taskmanager.network.memory.buffer-debloat.enabled`

## Open Questions
- See [Open Questions](../OPEN_QUESTIONS.md) for empirical buffer-debloating vs. unaligned-checkpoint interaction under skewed joins and ForSt vs. RocksDB P99 crossover thresholds.
