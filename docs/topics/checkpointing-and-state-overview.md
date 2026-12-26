---
title: Checkpointing & State Backends Overview
category: topic
flink_versions: ["1.20", "2.0"]
status: draft
confidence: medium
last_verified: 2026-12-26
sources:
  - sources/flip-423-disaggregated-state.md
related:
  - topics/disaggregated-state-and-forst.md
  - OPEN_QUESTIONS.md
tags: [checkpointing, state-backend, rocksdb, forst, chandy-lamport]
---

# Checkpointing & State Backends Overview

> **Seed note (`draft`):** Verify code pointers and exact config defaults against your target Flink source checkout before promoting to `verified`.

## Summary

Apache Flink achieves fault-tolerant stateful stream processing via periodic distributed snapshots based on Asynchronous Barrier Snapshotting (ABS, a variant of Chandy-Lamport). State is managed locally by pluggable state backends in Flink 1.x (`HashMapStateBackend`, `EmbeddedRocksDBStateBackend`) and extended in Flink 2.0 with disaggregated remote state (`ForStStateBackend`) backed by async state execution.

## Checkpointing Modes

### Aligned Checkpoints (Default)
- Checkpoint barriers flow inline with records.
- Operators with multiple input channels pause already-aligned channels until barriers arrive on all channels.
- **Trade-off:** Minimal checkpoint size (no in-flight buffers persisted), but barrier alignment time spikes under heavy backpressure.

### Unaligned Checkpoints
- Enabled via `execution.checkpointing.unaligned.enabled: true` (often paired with `execution.checkpointing.aligned-checkpoint-timeout`).
- Barriers overtake in-flight buffers; buffered records are snapshotted as part of channel state.
- **Trade-off:** Predictable checkpoint completion under backpressure, at the cost of larger checkpoint payloads and higher I/O.

## State Backends (1.20 vs. 2.0)

| Backend | Primary Storage | Flink Version | Key Characteristic |
| :--- | :--- | :--- | :--- |
| `HashMapStateBackend` | JVM Heap | 1.20 / 2.0 | Fast object access, GC-sensitive, bounded by TaskManager memory |
| `EmbeddedRocksDBStateBackend` | Local NVMe/SSD + off-heap | 1.20 / 2.0 | Out-of-core LSM-tree, supports incremental checkpoints, tightly coupled to local disk capacity |
| `ForStStateBackend` | Disaggregated remote storage (DFS/S3) + local cache | 2.0+ | Decouples compute from local disk via async state APIs (FLIP-423..430, FLIP-455; see [Disaggregated State & ForSt](disaggregated-state-and-forst.md)) |

## Key Config Keys to Track
- `state.backend.type` (`hashmap`, `rocksdb`, `forst`)
- `execution.checkpointing.interval`
- `execution.checkpointing.unaligned.enabled`
- `execution.checkpointing.incremental`
- `taskmanager.network.memory.buffer-debloat.enabled`

## Open Questions
- See [Open Questions](../OPEN_QUESTIONS.md) for ForSt vs. RocksDB latency crossover and buffer debloating interactions.
