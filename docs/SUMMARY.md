# Summary

[Knowledge Index](INDEX.md)
[Open Questions & Hypotheses](OPEN_QUESTIONS.md)

# Part I — Building a Custom StateBackend

- [RFC: Cloud-Native Custom Flink StateBackend Architecture](topics/custom-statebackend-design-rfc.md)
- [StateBackend Interface, Integration & Data-Loss Prevention](topics/statebackend-interface-and-durability.md)
  - [EmbeddedRocksDBStateBackend Internals (Flink 1.20–2.5)](topics/rocksdb-statebackend-internals.md)
  - [Live Docker Benchmark: RocksDB Rescale & Savepoint Disk Sizing (Flink 1.20 & 2.0)](experiments/rocksdb-disk-sizing-bench.md)
  - [Source Audit: StateBackend Interface & Durability Protocol](sources/flink-statebackend-interface-audit.md)
  - [Source Audit: RocksDB Historical Data-Loss & Corruption Bugs (2017–2026)](sources/flink-rocksdb-dataloss-history.md)
  - [Source Audit: RocksDB Performance, Memory & Resource Fixes (2017–2026)](sources/flink-rocksdb-perf-history.md)
- [RocksDB 10-Year Commit Census (499 Commits / 151 Bugs)](experiments/rocksdb-full-499/CLUSTER_REPORT.md)
  - [RocksDB 100% Subtractive Git Census Receipt (671 Commits / 36 Unported)](experiments/rocksdb-full-499/RECEIPT.md)
- [StateBackendTestBase Conformance Blueprint (73 Tests / 57 Must-Have)](experiments/statebackend-conformance-tests/TEST_BLUEPRINT.md)
  - [StateBackendTestBase Extraction Receipt](experiments/statebackend-conformance-tests/TEST_RECEIPT.md)
- [StateBackendTestV2Base Async Conformance Blueprint (6 Tests / 6 Must-Have)](experiments/statebackend-v2-conformance-tests/TEST_BLUEPRINT.md)
  - [StateBackendTestV2Base Extraction Receipt](experiments/statebackend-v2-conformance-tests/TEST_RECEIPT.md)
- [RocksDB Regression Test Blueprint (158 Tests / 24 Must-Have)](experiments/rocksdb-tests/TEST_BLUEPRINT.md)
  - [RocksDB Test Extraction Receipt](experiments/rocksdb-tests/TEST_RECEIPT.md)

# Part II — Disaggregated State & ForStDB Critique (Flink 2.0–2.5)

- [Disaggregated State & ForSt Architecture](topics/disaggregated-state-and-forst.md)
  - [FLIP-423..430, 455, 473: Disaggregated State & ForSt Roadmap](sources/flip-423-disaggregated-state.md)
  - [PVLDB 2025: Disaggregated State Management in Flink 2.0](sources/vldb-2025-flink-disaggregated-state.md)
  - [FLIP-473 Audit: Async-State SQL Operators (2.0–2.4)](sources/flip-473-async-sql-operators.md)
- [ForStDB Architectural Critique (2.0–2.5)](topics/forstdb-architectural-critique.md)
  - [Source Audit: Flink 2.4.0 ForSt Internals](sources/flink-2.4-forst-source-audit.md)
  - [Source Audit: Flink 2.4.0 AEC & ForStFlinkFileSystem](sources/flink-2.4-aec-and-forstfs-audit.md)
  - [Source Audit: Flink 2.4.0 FLIP-455, Transfer & FileMapping](sources/flink-2.4-checkpoint-and-transfer-audit.md)
  - [Source Audit: Flink 2.4.0 Correctness & Data-Loss Risks](sources/flink-2.4-correctness-and-dataloss-audit.md)
  - [Source Audit: FLINK-42064 & High-Parallelism S3 HEAD/LIST Storms](sources/flink-42064-s3-metadata-storm-audit.md)
  - [Source Audit: ForStDB vs. RocksDB Unported Bug Gap](sources/forst-vs-rocksdb-bug-gap-audit.md)
  - [Reproducers & MinIO Benchmark: Flink 2.4.0 ForSt & FLINK-42064 (7/7 JUnit 5)](experiments/forst-2.4-correctness-repros.md)
- [ForStDB Commit Census (139 Commits / 58 Bugs = 41.7%)](experiments/forst-commits/CLUSTER_REPORT.md)
  - [ForStDB 100% Subtractive Git Census Receipt (170 Commits)](experiments/forst-commits/RECEIPT.md)
- [ForStDB Test Blueprint (135 Tests / 12 Must-Have)](experiments/forst-tests/TEST_BLUEPRINT.md)
  - [ForStDB Test Extraction Receipt](experiments/forst-tests/TEST_RECEIPT.md)
- [AEC Runtime Commit Census (97 Commits / 14 Bugs = 14.4%)](experiments/aec-commits/CLUSTER_REPORT.md)
  - [AEC 100% Subtractive Git Census Receipt (112 Commits)](experiments/aec-commits/RECEIPT.md)
- [AEC Runtime Test Blueprint (64 Tests / 29 Must-Have)](experiments/aec-tests/TEST_BLUEPRINT.md)
  - [AEC Test Extraction Receipt](experiments/aec-tests/TEST_RECEIPT.md)

# Part III — Checkpointing Fundamentals, Guides & Log

- [Checkpointing & State Backends Overview](topics/checkpointing-and-state-overview.md)
- [Experiments & Benchmarks Guide](experiments/README.md)
- [Topic Note Template](topics/_template.md)
- [2026-12-26: Repository Initialization & ForSt Source Audits](log/2026-12-26.md)
- [2026-12-27: StateBackend Blueprint, 499-Commit Census & 231-Test Suite](log/2026-12-27.md)
- [2026-12-28: Live Docker RocksDB Disk Benchmark & Autoscaler Disk-Safety Guide](log/2026-12-28.md)
