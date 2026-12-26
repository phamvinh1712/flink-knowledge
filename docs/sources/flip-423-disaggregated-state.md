---
title: "FLIP-423: Disaggregated State Storage and Management"
category: source
flink_versions: ["2.0"]
status: draft
confidence: medium
last_verified: 2026-12-26
sources:
  - https://cwiki.apache.org/confluence/display/FLINK/FLIP-423%3A+Disaggregated+State+Storage+and+Management
related:
  - topics/checkpointing-and-state-overview.md
tags: [flip-423, disaggregated-state, forst, flink-2.0, async-state]
---

# FLIP-423: Disaggregated State Storage and Management

> **Immutable source summary (`draft`):** Populate exact code references and benchmark citations after reading the primary FLIP and Flink 2.0 implementation.

## Core Motivation

Traditional Flink 1.x deployments couple state storage to local TaskManager disks (e.g., RocksDB on local SSDs), creating three scaling bottlenecks in cloud-native environments:
1. Local disk capacity caps maximum state per slot.
2. Recovery and rescaling require downloading large state files across the network before processing resumes.
3. Checkpoint uploads duplicate I/O between local LSM compaction and remote DFS.

## Architectural Pillars
- **Disaggregated storage (`ForSt`):** Primary state files live on remote distributed storage (DFS/object store) with local disk acting as an optional cache rather than the durable source of truth.
- **Asynchronous Execution Model (AEC):** Operators issue non-blocking state requests (`StateFuture`) so a single thread can pipeline many remote I/O operations concurrently without stalling on network latency.
- **Fast rescaling & recovery:** TaskManagers access remote state directly without full local state pre-download.

## Follow-Up FLIPs to Ingest
- FLIP-424: Asynchronous State APIs
- FLIP-425: Asynchronous Execution Model
- FLIP-427: Disaggregated State — ForSt State Backend
- FLIP-428: Fault Tolerance for Disaggregated State
