---
title: Knowledge Index
category: index
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4"]
status: verified
last_verified: 2026-12-27
tags: [index, navigation]
---

# Knowledge Index

One-line map of all curated Apache Flink research notes. Read this file first before opening deeper documents.

## Topics
- `topics/checkpointing-and-state-overview.md` — `[verified]` `[1.20, 2.0–2.4]` Aligned/unaligned checkpoints, `FLIP-455` pre-barrier async drain (`drainInflightRecords(0)`), and Heap vs. RocksDB vs. ForSt comparison.
- `topics/disaggregated-state-and-forst.md` — `[verified]` `[2.0–2.4]` Source-verified ForSt & AEC architecture, local-disk/compaction weak points, full-copy native savepoints, and `clip`/`ingest`/key-by-key rescale mechanics vs. RocksDB.
- `topics/forstdb-architectural-critique.md` — `[verified]` `[2.0–2.4]` Shareable executive critique synthesizing all `release-2.4.0` code-verified flaws of ForStDB with line-level citation index.
- `topics/statebackend-interface-and-durability.md` — `[verified]` `[1.20, 2.0–2.5]` Custom `StateBackend` implementation blueprint, `StreamTask` integration lifecycle, and the 5 checkpoint durability/data-loss prevention invariants.

## Sources
- `sources/flink-2.4-forst-source-audit.md` — `[verified]` `[2.4]` Direct `apache/flink` `release-2.4.0` Java source audit (`ForStStateBackend`, `DataTransferStrategyBuilder`, `ForStIncrementalRestoreOperation`, `FileBasedCache`, `ForStOptions`).
- `sources/flink-2.4-aec-and-forstfs-audit.md` — `[verified]` `[2.4]` Source audit of `AsyncExecutionController` (watermark drain, hot-key collapse, +100ms timeout jitter) and `ForStFlinkFileSystem` (global `synchronized` over S3 RPCs, N+1 `HEAD` storm, double-writes).
- `sources/flink-2.4-checkpoint-and-transfer-audit.md` — `[verified]` `[2.4]` Source audit of `FLIP-455` barrier drains, `CopyDataTransferStrategy` 64 KB TM byte-copies, `FileMappingManager` (`FLINK-37442`), and Oct–Dec 2026 native/stream leak commits.
- `sources/flink-2.4-correctness-and-dataloss-audit.md` — `[verified]` `[2.0–2.4]` Live `release-2.4.0` correctness & data-loss flaws (`CachedDataOutputStream` publish-before-close, `giveUpOwnership()` split-brain, `object-reuse` overwrite) plus 2024–2026 historical bugs.
- `sources/flink-statebackend-interface-audit.md` — `[verified]` `[1.20, 2.0–2.5]` Direct `apache/flink` `master` (`f3753791160`) audit of 22 `StateBackend`, `SnapshotStrategy`, `SharedStateRegistry`, and `StreamTask` checkpoint integration classes.
- `sources/flink-rocksdb-dataloss-history.md` — `[verified]` `[1.8–2.5]` Commit-verified 9-year (`2017–2026`) audit of 13 RocksDB data-loss, unrestorable-checkpoint, and silent corruption bugs (`FLINK-38574`, `FLINK-39964`, `FLINK-29913`, `FLINK-26985`, `FLINK-25395`, `FLINK-12296`, `FLINK-40584`, etc.).
- `sources/forst-vs-rocksdb-bug-gap-audit.md` — `[verified]` `[2.0–2.5]` Gap audit proving 4 post-fork RocksDB data-loss/corruption fixes (`FLINK-38415`, `FLINK-40584`, `FLINK-35580` `WriteBatchWrapper`, `FLINK-40297`) remain unfixed in ForStDB `master`, plus TM-side ownership regression (`FileMappingManager`).
- `sources/flink-rocksdb-perf-history.md` — `[verified]` `[1.8–2.5]` 10-year (`2017–2026`) catalog of RocksDB memory, native leak, tombstone/compaction, JNI/write-path, and rescale performance fixes + 5 design principles for new StateBackends.
- `sources/flip-473-async-sql-operators.md` — `[verified]` `[2.0–2.4]` Source audit of `FLIP-473` async-state SQL operators, silent sync fallbacks (MiniBatch, `DataView`, Session, Retract Top-N), and unsupported operators.
- `sources/flip-423-disaggregated-state.md` — `[verified]` `[2.0–2.4]` Complete map of Disaggregated State & ForSt FLIPs (`FLIP-423..430`, `FLIP-455`, `FLIP-473`) with `release-2.4.0` status.
- `sources/vldb-2025-flink-disaggregated-state.md` — `[partial]` `[2.0]` Summary of PVLDB 2025 paper *"Disaggregated State Management in Apache Flink 2.0"* (Mei et al.) and reported production benchmarks.

## Experiments
- `experiments/README.md` — Structure and checklist for reproducible Flink benchmarks and config experiments.
- `experiments/forst-2.4-correctness-repros.md` — `[verified]` `[2.4, 2.5-SNAPSHOT]` Executable Maven/JUnit 5 reproducer suite (5/5 reproduced in 0.090s) proving ForSt cache corruption, async `object-reuse` silent data loss, and `giveUpOwnership()` split-brain.
- `experiments/rocksdb-census/RECEIPT.md` — `[verified]` `[1.8–2.5]` 100%-accounting subtractive git census (`671 / 671` RocksDB commits via `tools/git-miner/`) and 36 post-`2024-04-01` unported RocksDB→ForSt gaps.
- `experiments/rocksdb-census/CLUSTER_REPORT.md` — `[verified]` `[2.0–2.5]` Pure-Rust + parallel LLM diff/Jira cluster report (`36/36` accounted, `17` bugs, `11` regex disagreements caught) stored in LanceDB (`search_commits`).
- `experiments/rocksdb-full-499/CLUSTER_REPORT.md` — `[verified]` `[1.2–2.5]` Full 10-year RocksDB `src/main` LLM diff+Jira census (`499/499` accounted, `427/499` Jira-enriched, `151` real bugs, `121` regex disagreements caught; indexed in LanceDB).
- `experiments/rocksdb-tests/TEST_BLUEPRINT.md` — `[verified]` `[2.5-SNAPSHOT]` Full RocksDB StateBackend test blueprint (`158/158` `@Test` methods extracted via `tools/repo-miner`, `24` `must_have`, `39` `recommended`, `95` `engine_specific`; indexed in LanceDB `tests` table).
- `experiments/statebackend-conformance-tests/TEST_BLUEPRINT.md` — `[verified]` `[2.5-SNAPSHOT]` Shared `StateBackendTestBase` conformance blueprint (`73/73` `@Test` methods, `57` `must_have`, `15` `recommended`, `1` `engine_specific`; `231` total tests indexed in LanceDB).

## Research Log
- `log/2026-12-26.md` — Repo init, ForSt FLIP roadmap, `release-2.4.0` source audits (`A–D`), executive critique, and knowledge-base lint.
- `log/2026-12-27.md` — `StateBackend` interface, `StreamTask` integration, and 5 data-loss prevention invariants audit (`apache/flink` `master`).
