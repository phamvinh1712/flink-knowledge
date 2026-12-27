# Summary

[Knowledge Index](INDEX.md)
[Open Questions & Hypotheses](OPEN_QUESTIONS.md)

# Topics

- [Checkpointing & State Backends Overview](topics/checkpointing-and-state-overview.md)
- [Disaggregated State & ForSt Architecture](topics/disaggregated-state-and-forst.md)
- [ForStDB Architectural Critique (2.0–2.4.0)](topics/forstdb-architectural-critique.md)
- [StateBackend Interface, Integration & Data-Loss Prevention](topics/statebackend-interface-and-durability.md)
- [Topic Note Template](topics/_template.md)

# Sources (FLIPs, Papers, Code)

- [Source Audit: Flink 2.4.0 ForSt Internals](sources/flink-2.4-forst-source-audit.md)
- [Source Audit: Flink 2.4.0 AEC & ForStFlinkFileSystem](sources/flink-2.4-aec-and-forstfs-audit.md)
- [Source Audit: Flink 2.4.0 FLIP-455, Transfer & FileMapping](sources/flink-2.4-checkpoint-and-transfer-audit.md)
- [Source Audit: Flink 2.4.0 Correctness & Data-Loss Risks](sources/flink-2.4-correctness-and-dataloss-audit.md)
- [Source Audit: Flink StateBackend Interface & Durability Protocol](sources/flink-statebackend-interface-audit.md)
- [Source Audit: RocksDB Historical Data-Loss Bugs (2017–2026)](sources/flink-rocksdb-dataloss-history.md)
- [Source Audit: ForStDB vs. RocksDB Unported Bug Gap](sources/forst-vs-rocksdb-bug-gap-audit.md)
- [Source Audit: RocksDB Performance Issues & Design Learnings (2017–2026)](sources/flink-rocksdb-perf-history.md)
- [FLIP-473 Audit: Async-State SQL Operators (2.0–2.4)](sources/flip-473-async-sql-operators.md)
- [FLIP-423..430, 455, 473: Disaggregated State & ForSt Roadmap](sources/flip-423-disaggregated-state.md)
- [PVLDB 2025: Disaggregated State Management in Flink 2.0](sources/vldb-2025-flink-disaggregated-state.md)

# Experiments & Benchmarks

- [Experiments Guide](experiments/README.md)
- [Flink 2.4.0 ForSt & Async Correctness Reproducers](experiments/forst-2.4-correctness-repros.md)
- [RocksDB 100% Git Commit Census Receipt](experiments/rocksdb-census/RECEIPT.md)
- [RocksDB LLM-Classified Cluster Report (36 Unported)](experiments/rocksdb-census/CLUSTER_REPORT.md)
- [RocksDB Full 10-Year LLM Cluster Report (499 Commits)](experiments/rocksdb-full-499/CLUSTER_REPORT.md)
- [RocksDB StateBackend Test Blueprint (158 Tests)](experiments/rocksdb-tests/TEST_BLUEPRINT.md)
- [StateBackendTestBase Conformance Blueprint (73 Tests)](experiments/statebackend-conformance-tests/TEST_BLUEPRINT.md)

# Research Log

- [2026-12-26: Repository Initialization & ForSt Source Audits](log/2026-12-26.md)
- [2026-12-27: StateBackend Interface, Integration & Durability Audit](log/2026-12-27.md)
