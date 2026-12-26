---
title: Disaggregated State & ForSt Architecture
category: topic
flink_versions: ["2.0", "2.1", "2.2"]
status: partial
confidence: high
last_verified: 2026-12-26
sources:
  - sources/flip-423-disaggregated-state.md
  - sources/vldb-2025-flink-disaggregated-state.md
related:
  - topics/checkpointing-and-state-overview.md
  - OPEN_QUESTIONS.md
tags: [disaggregated-state, forst, async-state, aec, state-backend, flink-2.0]
---

# Disaggregated State & ForSt Architecture

## Summary

Introduced in **Apache Flink 2.0** (umbrella **FLIP-423**), disaggregated state management decouples compute (TaskManagers) from primary state storage (remote DFS / object storage). It combines three pillars: an **Asynchronous Execution Model & State API** (FLIP-424/425/426/455), the **ForSt ("For Streaming")** disaggregated LSM state store (FLIP-427/428/429/430), and **async-state SQL operators** (FLIP-473).

## Architecture Overview

```mermaid
flowchart LR
    Rec["Incoming Records"] --> AEC["Async Execution Controller (FLIP-425 / 455)"]
    AEC -->|"StateFuture (FLIP-424)"| Batch["Remote State Grouping / Batching (FLIP-426)"]
    Batch --> ForSt["ForSt State Backend (FLIP-427)"]
    ForSt <-->|"Hot Path"| Cache["Local SSD/NVMe Secondary Cache (FLIP-429)"]
    ForSt <-->|"Primary State & Zero-Copy Checkpoints (FLIP-428)"| DFS["Remote DFS / Object Store"]
    DFS <-->|"Offloaded LSM Compaction"| Compact["Remote Compaction Workers (FLIP-430)"]
```

## Key Subsystems

### 1. Asynchronous Execution & State APIs (FLIP-424, 425, 426, 455)
- **Why required:** Accessing remote DFS synchronously stalls the TaskManager thread on network RTT and collapses throughput.
- **How it works:** Operators issue non-blocking `StateFuture` requests; the runtime batches concurrent requests across keys (FLIP-426) and continues processing other records while waiting for remote I/O.
- **Checkpointing in-flight requests (FLIP-455):** Operators explicitly declare async state processing so checkpoint barriers cleanly handle in-flight asynchronous state requests.

### 2. ForSt State Store (FLIP-427, 428, 429, 430)
- **Unified FS layout (FLIP-427):** Derived from RocksDB concepts with a unified filesystem abstraction so SST files live primarily on remote DFS.
- **Fast checkpoint & rescale (FLIP-428):** Working state files and checkpoint files share physical files on remote storage (zero-copy), avoiding full checkpoint uploads and full local state downloads on failover/rescale.
- **Tiered local cache (FLIP-429):** Local TaskManager disk acts only as an optional hot cache rather than the durable source of truth.
- **Remote compaction (FLIP-430):** Offloads CPU/IO-intensive LSM compaction off TaskManagers to dedicated remote compaction workers.
- **Sync compatibility:** `ForStStateBackend` includes a synchronous execution path (`ForStSyncKeyedStateBackend`) alongside the async path (`ForStKeyedStateBackend`) for compatibility with operators not yet migrated to async state.

### 3. SQL Operator Adoption (FLIP-473)
- Stateful Flink SQL operators (such as joins and aggregations) can opt into async state execution transparently via `table.exec.async-state.enabled` without rewriting SQL queries.

## Key Configs & Code Pointers (Verify in Target Release)
- `state.backend.type: forst`
- `table.exec.async-state.enabled`
- Core backend classes: `ForStStateBackend`, `ForStKeyedStateBackend`, `ForStSyncKeyedStateBackend` *(exact package paths to be verified against Flink 2.x source checkout)*

## Open Questions
- See [Open Questions](../OPEN_QUESTIONS.md) for exact release-by-release status of FLIP-429 (local cache), FLIP-430 (remote compaction), and FLIP-473 SQL operator coverage in Flink 2.0 vs. 2.1 vs. 2.2.
