---
title: "FLIP-423..430, 455, 473: Disaggregated State & ForSt FLIP Roadmap"
category: source
flink_versions: ["2.0", "2.1", "2.2"]
status: partial
confidence: high
last_verified: 2026-12-26
sources:
  - https://cwiki.apache.org/confluence/display/FLINK/FLIP-423%3A+Disaggregated+State+Storage+and+Management
  - sources/vldb-2025-flink-disaggregated-state.md
related:
  - topics/disaggregated-state-and-forst.md
  - topics/checkpointing-and-state-overview.md
  - OPEN_QUESTIONS.md
tags: [flip-423, flip-424, flip-425, flip-426, flip-427, flip-428, flip-429, flip-430, flip-455, flip-473, disaggregated-state, forst, async-state, flink-2.0]
---

# FLIP-423: Disaggregated State Storage and Management (Complete FLIP Map)

> **Status (`partial`):** FLIP numbers, titles, and architectural roles are verified against Apache Flink FLIP documentation and the PVLDB 2025 paper. Individual FLIP implementation status per Flink release (`2.0` vs. `2.1` vs. `2.2`) and exact Java class paths remain to be verified against the Flink source tree.

## Motivation

Traditional Flink 1.x deployments couple state storage to local TaskManager disks (`EmbeddedRocksDBStateBackend`), creating cloud-native scaling bottlenecks:
1. Local disk capacity caps state size per slot, forcing compute over-provisioning for large states.
2. Checkpoint uploads duplicate I/O between local LSM compaction and remote DFS.
3. Recovery and rescaling require downloading and rebuilding large local state files before processing resumes.

## Complete FLIP Map

### 1. Core Architecture & Asynchronous Runtime
| FLIP | Official Title | Role |
| :--- | :--- | :--- |
| **FLIP-423** | Disaggregated State Storage and Management | Umbrella FLIP defining compute/storage decoupling and sub-FLIP roadmap. |
| **FLIP-424** | Asynchronous State APIs | Introduces non-blocking state APIs (`StateFuture`) replacing synchronous blocking `get`/`update`. |
| **FLIP-425** | Asynchronous Execution Model | Redesigns runtime execution (AEC) to overlap CPU record processing with remote state I/O. |
| **FLIP-426** | Grouping Remote State Access | Batches concurrent state requests to amortize remote storage / RPC round-trip latency. |
| **FLIP-455** | Declare async state processing and checkpoint the in-flight requests | Operator declaration of async state mode and checkpointing of in-flight asynchronous state requests. |

### 2. ForSt Store, Fault Tolerance, Cache & Compaction
| FLIP | Official Title | Role |
| :--- | :--- | :--- |
| **FLIP-427** | ForSt - Disaggregated State Store | Introduces **ForSt** ("For Streaming"), a RocksDB-derived unified-FS state backend storing primary state on remote DFS. |
| **FLIP-428** | Fault Tolerance / Rescale Integration for Disaggregated State | Zero-copy snapshot file sharing between working dir and checkpoint dir for fast recovery and elastic rescaling. |
| **FLIP-429** | Local Disk as a Secondary Cache for Disaggregated State | Uses local TaskManager SSD/NVMe strictly as a secondary hot cache beneath remote DFS. |
| **FLIP-430** | Remote Compaction For Disaggregated State | Offloads heavy LSM-tree compactions from TaskManagers to dedicated remote compaction workers. |

### 3. SQL & Table API Integration
| FLIP | Official Title | Role |
| :--- | :--- | :--- |
| **FLIP-473** | Introduce New SQL Operators Based on Asynchronous State APIs | Migrates stateful streaming SQL operators (e.g., joins, aggregations) onto async state APIs (`table.exec.async-state.enabled`). |

## Primary Companion Paper
- See [PVLDB 2025: Disaggregated State Management in Apache Flink 2.0](vldb-2025-flink-disaggregated-state.md).
