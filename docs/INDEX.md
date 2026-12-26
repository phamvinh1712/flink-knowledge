---
title: Knowledge Index
category: index
flink_versions: ["1.20", "2.0", "2.1", "2.2"]
status: verified
last_verified: 2026-12-26
tags: [index, navigation]
---

# Knowledge Index

One-line map of all curated Apache Flink research notes. Read this file first before opening deeper documents.

## Topics
- `topics/checkpointing-and-state-overview.md` — `[draft]` `[1.20, 2.0]` Overview of Chandy-Lamport barriers, aligned vs. unaligned checkpoints, and RocksDB vs. ForSt state backends.
- `topics/disaggregated-state-and-forst.md` — `[partial]` `[2.0, 2.1, 2.2]` Architecture of Flink 2.0+ disaggregated state, Async Execution Model (AEC), ForSt state backend, local cache, remote compaction, and async SQL operators.

## Sources
- `sources/flip-423-disaggregated-state.md` — `[partial]` `[2.0, 2.1, 2.2]` Complete map of Disaggregated State & ForSt FLIPs (`FLIP-423..430`, `FLIP-455`, `FLIP-473`).
- `sources/vldb-2025-flink-disaggregated-state.md` — `[partial]` `[2.0]` Summary of PVLDB 2025 paper *"Disaggregated State Management in Apache Flink 2.0"* (Mei et al.) and reported production benchmarks.

## Experiments
- `experiments/README.md` — Structure and checklist for reproducible Flink benchmarks and config experiments.

## Research Log
- `log/2026-12-26.md` — Repository initialization and ingestion of Disaggregated State / ForSt FLIP roadmap + PVLDB 2025 paper.
