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
tags: [disaggregated-state, forst, async-state, aec, state-backend, savepoints, rescaling, compaction, flink-2.0]
---

# Disaggregated State & ForSt Architecture

## Summary

Introduced in **Apache Flink 2.0** (umbrella **FLIP-423**), disaggregated state management decouples compute (TaskManagers) from primary state storage (remote DFS / object storage). It combines three pillars: an **Asynchronous Execution Model & State API** (FLIP-424/425/426/455), the **ForSt ("For Streaming")** disaggregated LSM state store (FLIP-427/428/429/430), and **async-state SQL operators** (FLIP-473).

While ForSt dramatically cuts checkpoint upload duration and pre-startup recovery/rescaling downtime, it remains a **RocksDB-derived LSM engine** in Flink 2.0–2.2 and **does not eliminate local disk reliance, compaction storms, or LSM operational painpoints**—it shifts several of them from pre-start/capacity walls into runtime cache, network, and post-rescale compaction taxes.

## Architecture Overview

```mermaid
flowchart LR
    Rec["Incoming Records"] --> AEC["Async Execution Controller (FLIP-425 / 455)"]
    AEC -->|"StateFuture (FLIP-424)"| Batch["Remote State Grouping / Batching (FLIP-426)"]
    Batch --> ForSt["ForSt State Backend (FLIP-427)"]
    ForSt <-->|"Hot Path"| Cache["Local SSD/NVMe Secondary Cache (FLIP-429)"]
    ForSt <-->|"Primary State & Zero-Copy Checkpoints (FLIP-428)"| DFS["Remote DFS / Object Store"]
    DFS <-->|"Offloaded LSM Compaction (WIP)"| Compact["Remote Compaction Workers (FLIP-430)"]
```

## Key Subsystems

### 1. Asynchronous Execution & State APIs (FLIP-424, 425, 426, 455)
- **Why required:** Accessing remote DFS synchronously stalls the TaskManager thread on network RTT (naive blocking remote access degrades throughput by up to ~95%).
- **How it works:** Operators issue non-blocking `StateFuture` requests; the runtime batches concurrent requests across keys (FLIP-426) and continues processing other records while waiting for remote I/O.
- **Checkpointing in-flight requests (FLIP-455):** Operators explicitly declare async state processing so checkpoint barriers cleanly handle in-flight asynchronous state requests.

### 2. ForSt State Store (FLIP-427, 428, 429, 430)
- **Unified FS layout (FLIP-427):** RocksDB-derived LSM engine with a unified filesystem abstraction (`ForStFlinkFileSystem`) so SST files live primarily on remote DFS (`state.backend.forst.primary-dir`).
- **Fast checkpoint & rescale (FLIP-428):** Working state files and checkpoint files share physical files on remote storage (zero-copy), avoiding full checkpoint uploads and full local state downloads on failover/rescale.
- **Tiered local cache (FLIP-429):** Local TaskManager disk (`state.backend.forst.local-dir` / `FileBasedCache`) acts as a secondary hot SST/segment cache beneath remote DFS.
- **Remote compaction (FLIP-430 — WIP in 2.0–2.2):** Proposes offloading LSM compaction from TaskManagers to dedicated compaction workers; **not yet production-shipped across Flink 2.0–2.2**.
- **Sync compatibility:** `ForStStateBackend` routes unmigrated State V1 / synchronous operators through `ForStSyncKeyedStateBackend`, which defaults (`state.backend.forst.sync.enforce-local`) to local disk.

### 3. SQL Operator Adoption (FLIP-473)
- Stateful Flink SQL operators (e.g., joins, aggregations) opt into async state execution via `table.exec.async-state.enabled` without rewriting SQL queries.

---

## Weak Points & Remaining Disk / RocksDB Bottlenecks

### Why ForSt Still Relies Heavily on Local Disk
1. **Compaction still executes on TaskManagers (`FLIP-430` WIP in 2.0–2.2):** Until remote compaction ships, LSM compaction still runs inside TaskManagers—preserving **10×–30× write amplification, L0 write stalls, CPU spikes, and local/network I/O contention**.
2. **Local SSD shifts from *capacity wall* to *performance cliff* (`FileBasedCache`):** Remote DFS/S3 is ~100× slower than local NVMe, and RAM alone cannot hold TB-scale working sets. High working-set churn still requires fast local SSDs (`state.backend.forst.local-dir`), careful cache sizing, and absorbs local disk I/O churn from cache fills and evictions.
3. **Sync fallback keeps classic local-disk risk (`state.backend.forst.sync.enforce-local`):** Any unmigrated DataStream/custom `KeyedProcessFunction` or non-async SQL operator falls back to local-disk execution via `ForStSyncKeyedStateBackend`.
4. **Full RocksDB C++/JNI tax remains:** JNI boundary overhead, key/value byte serialization on every access, off-heap managed-memory tuning (container OOM-kill risk), and LSM tombstone buildup under TTL/deletes remain unchanged.
5. **LSM-on-Object-Store impedance mismatch (S3/OSS):** High-frequency SST flushes, deletes, and manifest updates clash with object-store latency, prefix rate limits, and per-request API billing—pushing production deployments back toward local disk staging or POSIX-like DFS layers.

### New Failure Modes Introduced by Disaggregation
- **Cold-cache failover latency cliff:** Tasks flip to `RUNNING` fast after recovery, but `FileBasedCache` starts empty, driving sharp P99 spikes until hot SSTs warm up.
- **Network saturation replaces local disk saturation:** Continuous state streaming + cache misses + compaction uploads require high-bandwidth NICs (25–100 GbE) or trigger backpressure.
- **Remote DFS/S3 enters the live critical path:** Unlike local RocksDB (where S3 hiccups only delayed checkpoints), remote storage latency spikes or outages stall active stream processing directly.
- **Rewrite & maturity tax:** Custom stateful operators must migrate to `StateFuture` (State V2), SQL coverage is partial, and ForSt remains experimental/evolving across Flink 2.0–2.2.

---

## Savepoints in ForSt vs. RocksDB

### Mechanics (Flink 2.0–2.2)
- **Native savepoints only:** `ForStStateBackend` **does not support canonical savepoints**, full snapshots, changelog state backend, or file-merging checkpoints.
- **Remote-first snapshotting & lazy restore:** Because SSTs already stream to remote storage, native snapshots skip RocksDB's local→DFS upload storm and `--fromSavepoint` avoids bulk local SSD download before startup.

### Remaining / Worse Painpoints
1. **Harder backend lock-in (worse than RocksDB):** Without canonical savepoints, there is no portable canonical migration path for `RocksDB ↔ ForSt` or `HashMap ↔ ForSt`.
2. **State Processor API incompatibility:** Offline state inspection, patching, and bootstrapping rely on canonical layouts unsupported by `ForStStateBackend`.
3. **Post-restore cold-cache cliff & rescale compaction:** Fast startup does not mean fast steady-state latency until `FileBasedCache` warms and compaction clears overlapping SST ranges.
4. **Self-containment copy cost *(needs source verification)*:** Isolating remote SSTs into an independent user savepoint path/bucket can still trigger remote object copies/costs unless same-FS fast copy or linking is used.

---

## Rescaling (Scale-Up & Scale-Down) vs. RocksDB

### Mechanics (`FLIP-428` / `ForStIncrementalRestoreOperation`)
- **Metadata remapping first:** Subtasks inherit overlapping remote state handles for their new key-group ranges without pre-downloading TB of SSTs locally (avoiding RocksDB's download freeze and 2×–3× local disk headroom spike).
- **Scale-Up (1 handle → N subtasks):** Multiple subtasks reference the same shared remote SSTs (via refcounting) and run `clip` / `deleteRange` / `DeleteFilesInRange` to logically drop out-of-range keys; physical removal waits for LSM compaction.
- **Scale-Down (N handles → 1 subtask):** Subtasks pick a base handle and merge other remote handles via native SST `ingest` + range clipping over `ForStFlinkFileSystem`.

### Remaining / Shifted Painpoints
1. **Post-rescale compaction storm still hits TaskManagers (`FLIP-430` WIP):** Scale-up leaves dead out-of-range keys behind range tombstones across every new subtask; scale-down `ingest` piles up overlapping L0/L1 files.
2. **Read & space amplification until compaction finishes:** N scaled-up subtasks read past tombstones in shared bloated SSTs, and remote DFS cannot GC shared SSTs until all referencing subtasks compact them out.
3. **Remote metadata (`HEAD`/`GET`) storm on startup:** Large rescales open thousands of remote manifests/SST footers concurrently, risking S3/DFS throttling (e.g., `FLINK-42064`).
4. **Cold cache collides with compaction peak:** Empty `FileBasedCache` right after rescale hits 0% local cache hit rate at the exact moment tombstone scanning and compaction peak.
5. **Summary shift:** ForSt converts classic RocksDB's **pre-startup downtime** (download + rebuild) into **post-startup runtime tax** (remote reads + TaskManager compaction + cache warm-up).

---

## Key Configs & Code Pointers (Verify in Target Release)
- `state.backend.type: forst`
- `state.backend.forst.primary-dir`
- `state.backend.forst.local-dir`
- `state.backend.forst.sync.enforce-local`
- `table.exec.async-state.enabled`
- Core classes to verify in `apache/flink`: `ForStStateBackend`, `ForStKeyedStateBackend`, `ForStSyncKeyedStateBackend`, `ForStIncrementalRestoreOperation`, `ForStFlinkFileSystem`, `FileBasedCache`

## Open Questions
- See [Open Questions](../OPEN_QUESTIONS.md) for source-level verification items (`ForStIncrementalRestoreOperation` `clip`/`ingest` thresholds, native savepoint self-containment copy mechanics, `FLIP-429`/`430` release milestones, and `FLIP-473` SQL operator coverage).
