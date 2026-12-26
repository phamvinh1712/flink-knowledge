---
title: Knowledge Index
category: index
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4"]
status: verified
last_verified: 2026-12-26
tags: [index, navigation]
---

# Knowledge Index

One-line map of all curated Apache Flink research notes. Read this file first before opening deeper documents.

## Topics
- `topics/checkpointing-and-state-overview.md` — `[draft]` `[1.20, 2.0]` Overview of Chandy-Lamport barriers, aligned vs. unaligned checkpoints, and RocksDB vs. ForSt state backends.
- `topics/disaggregated-state-and-forst.md` — `[verified]` `[2.0–2.4]` Source-verified ForSt & AEC architecture, local-disk/compaction weak points, full-copy native savepoints, and `clip`/`ingest`/key-by-key rescale mechanics vs. RocksDB.

## Sources
- `sources/flink-2.4-forst-source-audit.md` — `[verified]` `[2.4]` Direct `apache/flink` `release-2.4.0` Java source audit (`ForStStateBackend`, `DataTransferStrategyBuilder`, `ForStIncrementalRestoreOperation`, `FileBasedCache`, `ForStOptions`).
- `sources/flink-2.4-aec-and-forstfs-audit.md` — `[verified]` `[2.4]` Source audit of `AsyncExecutionController` (watermark drain, hot-key collapse, +100ms timeout jitter) and `ForStFlinkFileSystem` (global `synchronized` over S3 RPCs, N+1 `HEAD` storm, double-writes).
- `sources/flip-473-async-sql-operators.md` — `[verified]` `[2.0–2.4]` Source audit of `FLIP-473` async-state SQL operators, silent sync fallbacks (MiniBatch, `DataView`, Session, Retract Top-N), and unsupported operators.
- `sources/flip-423-disaggregated-state.md` — `[partial]` `[2.0–2.4]` Complete map of Disaggregated State & ForSt FLIPs (`FLIP-423..430`, `FLIP-455`, `FLIP-473`).
- `sources/vldb-2025-flink-disaggregated-state.md` — `[partial]` `[2.0]` Summary of PVLDB 2025 paper *"Disaggregated State Management in Apache Flink 2.0"* (Mei et al.) and reported production benchmarks.

## Experiments
- `experiments/README.md` — Structure and checklist for reproducible Flink benchmarks and config experiments.

## Research Log
- `log/2026-12-26.md` — Repo init, ForSt FLIP roadmap, critical analyses, and `release-2.4.0` source verification.
