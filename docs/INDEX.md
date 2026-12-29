---
title: Knowledge Index
category: index
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
last_verified: 2026-12-29
tags: [index, navigation]
---

# Knowledge Index

One-line map of all curated Apache Flink research notes, organized by research pillar. Read this file and `OPEN_QUESTIONS.md` first before opening deeper documents.

## Part I — Building a Custom StateBackend (Interfaces, RocksDB Blueprints & Tests)
- `topics/custom-statebackend-design-rfc.md` — `[verified]` `[1.20, 2.0–2.5]` Opinionated Cloud-Native Custom `StateBackend` Architecture RFC synthesizing `702` mined commits + `436` tests into 8 non-negotiable axioms, zero-POSIX-shim manifest protocol, and a 134-test verification gate.
- `topics/statebackend-interface-and-durability.md` — `[verified]` `[1.20, 2.0–2.5]` Canonical custom `StateBackend` blueprint: interface checklist, `StreamTask` lifecycle, 5 durability invariants, and 128 `must_have` conformance/regression tests.
- `topics/rocksdb-architecture-and-flink-fit.md` — `[verified]` `[1.20, 2.0–2.5]` Source-verified RocksDB LSM architecture, byte-level `.sst` (`BlockBasedTable`) / `MANIFEST` / `WAL` file formats (`FRocksDB 6.20.3`/`8.10.0` & upstream `rocksdb`), Flink integration summary, and evidence-backed analysis of why RocksDB was both a good and bad choice for Flink.
- `topics/rocksdb-statebackend-internals.md` — `[verified]` `[1.20, 2.0–2.5]` Source-verified internals of `EmbeddedRocksDBStateBackend`: Column Families, key-group binary layout, `StringAppendOperator` ListState merge, `1.5×` `LRUCache`/`WriteBufferManager` math, C++ `FlinkCompactionFilter`, POSIX hardlink checkpoints, `IngestDB` rescaling, checkpoint-to-disk headroom formulas, and Flink K8s Operator autoscaler disk-safety rules.
- `experiments/rocksdb-disk-sizing-bench.md` — `[verified]` `[1.20, 2.0]` Live multi-TM Docker benchmark (`flink:1.20-java17` & `flink:2.0-java17`, `~200–234 MB` incompressible SSTs, `2` slots/TM) empirically validating normal-ops savepoint/churn peaks (`2.66×` live), `6 → 8` restore spikes (`+48%`), `12 → 6` vs. `8 → 6` scale-down, Flink `1.20` hardcoded-false async compaction (`75.5 MB` stuck), and Flink `2.0` `FLINK-35581` live drop (`112.7 → 42.4 MB`/TM in `2s`).
- `experiments/rocksdb-config-bench.md` — `[verified]` `[1.20, 2.0]` Isolated 13-run Docker benchmark (`flink:2.0-java17`) of 10 RocksDB/FRocksDB disk-reduction configs (`Suite A` normal ops + `Suite B` `6 → 12` / `12 → 6` rescale): proves `Bottommost ZSTD` (`-34%` disk / `-38%` CP), `SmallManifest` (`-98.4%`), `DeleteFiles+AsyncCompact` (`-52%`), `2 MB` SST + `DeleteFiles` (`-32%` zero-IOPS), `IngestDB` (`-15%` peak), L0 bypass of `SstPartitioner(1B)`, and miss-latency penalties of tiny `maxCompactionBytes` (`+167%`) / `OptimizeFiltersForHits` (`+52%`).
- `sources/rocksdb-disk-reduction-config-audit.md` — `[verified]` `[1.20, 2.0–2.5]` 3-repo source audit (`apache/flink`, `FRocksDB-6.20.3`/`8.10.0`, upstream `rocksdb`) of all 10 disk-reduction configs, Flink default rationales (`FLINK-10912`, `33819`, `34050`, `35581`, `37668`), and hidden traps (`BlobDB` full re-upload, `periodic-compaction-time` YAML broken until `2.1+`, `bestHandlePos = 0`).
- `sources/stream-engines-rocksdb-vs-hummock.md` — `[verified]` `[1.20, 2.0–2.5]` Industry comparison of stream engines using RocksDB (`Kafka Streams`/`ksqlDB`, `Spark Structured Streaming`, `Samza`, `Quix`, `Faust`) vs. cloud-native engines avoiding it, plus a side-by-side matrix of Flink RocksDB vs. Flink ForStDB (`2.0–2.4`) vs. RisingWave Hummock (`Meta`/`HummockVersion`/`Compactor`/`Foyer`).
- `sources/flink-statebackend-interface-audit.md` — `[verified]` `[1.20, 2.0–2.5]` Direct `apache/flink` `master` (`f3753791160`) audit of 22 `StateBackend`, `SnapshotStrategy`, `SharedStateRegistry`, and `StreamTask` checkpoint integration classes.
- `sources/flink-rocksdb-dataloss-history.md` — `[verified]` `[1.4–2.5]` Census-backed (`499/499` commits) 9-year audit of RocksDB data-loss, unrestorable-checkpoint, and silent corruption bugs (`FLINK-38574`, `39964`, `35570`, `29913`, `26985`, `25395`, `9373`, `36338`, `40584`, `12296`, `11280`, `11273`, `11094`) + 6 design rules.
- `sources/flink-rocksdb-perf-history.md` — `[verified]` `[1.4–2.5]` Census-backed (`499/499` commits) 10-year catalog of RocksDB memory, native leak (`FLINK-5146`, `39753`, `39923`, `35556`), compaction, JNI, and rescale fixes + 5 design principles.
- `experiments/rocksdb-full-499/CLUSTER_REPORT.md` — `[verified]` `[1.2–2.5]` Full 10-year RocksDB `src/main` diff+Jira LLM census (`499/499` accounted via `tools/repo-miner/`, `427/499` Jira-enriched, `151` real bugs, `121` regex disagreements caught; indexed in LanceDB `search_commits`).
- `experiments/rocksdb-full-499/RECEIPT.md` — `[verified]` `[1.2–2.5]` 100%-accounting subtractive git census (`671/671` RocksDB commits) and the 36 post-`2024-04-01` unported RocksDB→ForSt `src/main` commits.
- `experiments/statebackend-conformance-tests/TEST_BLUEPRINT.md` — `[verified]` `[1.20, 2.0–2.5]` Shared `StateBackendTestBase` conformance blueprint (`73/73` `@Test` methods: `57` `must_have`, `15` `recommended`, `1` `engine_specific`; indexed in LanceDB `search_tests`).
- `experiments/statebackend-conformance-tests/TEST_RECEIPT.md` — `[verified]` `[1.20, 2.0–2.5]` Pure-Rust extraction receipt for `StateBackendTestBase.java` (`73` tests).
- `experiments/statebackend-v2-conformance-tests/TEST_BLUEPRINT.md` — `[verified]` `[2.0–2.5]` Shared async `StateBackendTestV2Base` conformance blueprint (**only `6/6` `@TestTemplate` methods**, all `must_have` — exposes massive State V2 harness gap vs. `73` in V1; indexed in LanceDB `search_tests`).
- `experiments/statebackend-v2-conformance-tests/TEST_RECEIPT.md` — `[verified]` `[2.0–2.5]` Pure-Rust extraction receipt for `StateBackendTestV2Base.java` (`6` tests).
- `experiments/rocksdb-tests/TEST_BLUEPRINT.md` — `[verified]` `[2.5-SNAPSHOT]` Full `flink-statebackend-rocksdb` regression test blueprint (`158/158` `@Test` methods: `24` `must_have`, `39` `recommended`, `95` `engine_specific`; indexed in LanceDB `search_tests`).
- `experiments/rocksdb-tests/TEST_RECEIPT.md` — `[verified]` `[2.5-SNAPSHOT]` Pure-Rust extraction receipt for `flink-statebackend-rocksdb/src/test/java` (`158` tests across `33` classes).

## Part II — Disaggregated State & ForStDB Critique (`Flink 2.0–2.5`)
- `topics/disaggregated-state-and-forst.md` — `[verified]` `[2.0–2.4]` Neutral architecture & operational mechanics reference for AEC, ForSt, `FileBasedCache`, conditional zero-copy checkpoints, native-only savepoints, `clip`/`ingest`/fallback rescaling, and `FLIP-473` SQL operators.
- `topics/forstdb-architectural-critique.md` — `[verified]` `[2.0–2.5]` Shareable executive critique synthesizing all `release-2.4.0` + `master` code-verified flaws of ForStDB (disk reliance, runtime locks, savepoint/rescale regressions, correctness bugs, 5 unported RocksDB bugs) with line-level citation index.
- `sources/flip-423-disaggregated-state.md` — `[verified]` `[2.0–2.4]` Complete map of Disaggregated State & ForSt FLIPs (`FLIP-423..430`, `FLIP-455`, `FLIP-473`) with `release-2.4.0` status.
- `sources/vldb-2025-flink-disaggregated-state.md` — `[partial]` `[2.0]` Summary of PVLDB 2025 paper *"Disaggregated State Management in Apache Flink 2.0"* (Mei et al.) and reported production benchmarks.
- `sources/flip-473-async-sql-operators.md` — `[verified]` `[2.0–2.4]` Source audit of `FLIP-473` async-state SQL operators (6 ExecNodes unchanged `2.0.0→2.4.0`) and silent sync fallbacks.
- `sources/flink-2.4-forst-source-audit.md` — `[verified]` `[2.4]` Direct `apache/flink` `release-2.4.0` Java source audit (`ForStStateBackend`, `DataTransferStrategyBuilder`, `ForStIncrementalRestoreOperation`, `FileBasedCache`, `ForStOptions`).
- `sources/flink-2.4-aec-and-forstfs-audit.md` — `[verified]` `[2.4]` Source audit of `AsyncExecutionController` (watermark drain, hot-key collapse, +100ms timeout jitter) and `ForStFlinkFileSystem` (global `synchronized` over S3 RPCs, N+1 `HEAD` storm, double-writes).
- `sources/flink-2.4-checkpoint-and-transfer-audit.md` — `[verified]` `[2.4]` Source audit of `FLIP-455` barrier drains, `CopyDataTransferStrategy` 64 KB TM byte-copies, `FileMappingManager` (`FLINK-37442`), and Oct–Dec 2026 native/stream leak commits.
- `sources/flink-2.4-correctness-and-dataloss-audit.md` — `[verified]` `[2.0–2.4]` Live `release-2.4.0` correctness & data-loss flaws (`CachedDataOutputStream` publish-before-close, `giveUpOwnership()` split-brain, `object-reuse` overwrite) plus 2024–2026 historical bugs.
- `sources/flink-42064-s3-metadata-storm-audit.md` — `[verified]` `[2.3–2.5]` Source audit + live Docker MinIO benchmark of unfixed `FLINK-42064`: proves exact `10N + 1` serial HTTP `HEAD`s + `2N` `GET`s per `DB::Open` (`20.9s` @ `N=100`, `+15 ms` RTT; `1.54M` S3 RPCs at `P=256 × 500`), hidden `open()`/`toStateHandle()` `HEAD`s, and `FLINK-37686` catch-22.
- `sources/forst-vs-rocksdb-bug-gap-audit.md` — `[verified]` `[2.0–2.5]` Census-backed gap audit proving **5 live unported RocksDB bugs** (`FLINK-38415`, `40584`, `35580`, `39923`, `35556`) in ForStDB `master`, TM↔JM ownership split-brain (`FileMappingManager`), and `FLINK-40297` FLIP-527 parity gap.
- `experiments/forst-2.4-correctness-repros.md` — `[verified]` `[2.4, 2.5-SNAPSHOT]` Executable Maven/JUnit 5 suite (`6/6` offline in `0.45s` + `1/1` live Docker MinIO benchmark = `7/7` passing) proving ForSt cache corruption, async `object-reuse` data loss, `giveUpOwnership()` split-brain, and `FLINK-42064` `10N + 1` HTTP `HEAD` storms.
- `experiments/forst-commits/CLUSTER_REPORT.md` — `[verified]` `[2.0–2.5]` Full `flink-statebackend-forst` `src/main` diff+Jira LLM census (`139/139` accounted via `tools/repo-miner/`, `128/139` Jira-enriched, **`58` real bugs = `41.7%` bug density** vs. `30.3%` in 10-year RocksDB, `43` regex disagreements caught; indexed in LanceDB `search_commits`).
- `experiments/forst-commits/RECEIPT.md` — `[verified]` `[2.0–2.5]` 100%-accounting subtractive git census (`170/170` ForSt commits; `139` `src/main`).
- `experiments/forst-tests/TEST_BLUEPRINT.md` — `[verified]` `[2.5-SNAPSHOT]` Full `flink-statebackend-forst` test blueprint (`135/135` `@Test` methods: `12` `must_have`, `33` `recommended`, `90` `engine_specific`; indexed in LanceDB `search_tests`).
- `experiments/forst-tests/TEST_RECEIPT.md` — `[verified]` `[2.5-SNAPSHOT]` Pure-Rust extraction receipt for `flink-statebackend-forst/src/test/java` (`135` tests across `31` classes).
- `experiments/aec-commits/CLUSTER_REPORT.md` — `[verified]` `[2.0–2.5]` Full `flink-runtime/asyncprocessing` `src/main` diff+Jira LLM census (`97/97` accounted, `93/97` Jira-enriched, **`14` real bugs = `14.4%` bug density** vs. `41.7%` in ForSt — zero bugs since Jan 2025; `702` unique commits indexed in LanceDB `search_commits`).
- `experiments/aec-commits/RECEIPT.md` — `[verified]` `[2.0–2.5]` 100%-accounting subtractive git census (`112/112` AEC commits; `97` `src/main`).
- `experiments/aec-tests/TEST_BLUEPRINT.md` — `[verified]` `[2.5-SNAPSHOT]` Full `flink-runtime/asyncprocessing` test blueprint (`64/64` `@Test` methods: `29` `must_have`, `21` `recommended`, `14` `engine_specific`, `0` `pipeline.object-reuse` tests; `436` total tests indexed in LanceDB `search_tests`).
- `experiments/aec-tests/TEST_RECEIPT.md` — `[verified]` `[2.5-SNAPSHOT]` Pure-Rust extraction receipt for `flink-runtime/asyncprocessing` (`64` tests across `10` classes).

## Part III — Checkpointing Fundamentals, Guides & Research Log
- `topics/checkpointing-and-state-overview.md` — `[verified]` `[1.20, 2.0–2.4]` Aligned/unaligned checkpoints, `FLIP-455` pre-barrier async drain (`drainInflightRecords(0)`), and Heap vs. RocksDB vs. ForSt comparison.
- `experiments/README.md` — `[verified]` `[1.20, 2.0]` Structure and checklist for reproducible Flink benchmarks and config experiments.
- `topics/_template.md` — `[draft]` `[1.20, 2.0]` Reusable YAML-frontmatter template for new topic notes.
- `OPEN_QUESTIONS.md` — `[verified]` `[1.20, 2.0–2.4]` Active hypotheses, unresolved contradictions, and chronological log of resolved questions.
- `log/2026-12-26.md` — `[verified]` `[2.0–2.4]` Repo init, ForSt FLIP roadmap, `release-2.4.0` source audits (`A–D`), executive critique, and knowledge-base lint.
- `log/2026-12-27.md` — `[verified]` `[1.20, 2.0–2.5]` `StateBackend` interface audit, 499-commit RocksDB census, 231-test blueprint, factual reconciliation, and 3-pillar knowledge-base restructure.
- `log/2026-12-28.md` — `[verified]` `[1.20, 2.0–2.5]` Live Docker RocksDB disk-sizing benchmark (`6` scenarios) and Flink K8s Operator autoscaler disk-pressure safety rules.
- `log/2026-12-29.md` — `[verified]` `[1.20, 2.0–2.5]` Knowledge-base lint, 3-repo RocksDB/FRocksDB disk-reduction config audit, and 13-run isolated Docker config benchmark (`Suite A` + `Suite B`).
