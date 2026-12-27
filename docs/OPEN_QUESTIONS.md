---
title: Open Questions & Hypotheses
category: tracker
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4"]
status: verified
last_verified: 2026-12-27
tags: [hypotheses, open-questions, tracker]
---

# Open Questions & Hypotheses

Track unresolved questions, testable hypotheses, and cross-version contradictions here so future sessions do not repeat investigation dead ends.

## Active Research Questions

- [ ] **[Flink 2.4 / ForSt vs. RocksDB Benchmark]** Under what state-size, `FileBasedCache` hit-ratio, and remote-storage latency thresholds does `ForStStateBackend` beat local-disk `EmbeddedRocksDBStateBackend` on P99 latency (not just checkpoint duration)?
- [ ] **[Flink 1.20 / 2.4 / Checkpointing]** How do buffer debloating (`taskmanager.network.memory.buffer-debloat.enabled`) and unaligned checkpoints (`execution.checkpointing.unaligned.enabled`) interact under skewed joins?
- [ ] **[Flink 2.4 / ForSt S3 Metadata]** How does `ForStIncrementalRestoreOperation` handle S3 `HEAD`/`LIST` storms at high parallelism (status of `FLINK-42064` in `2.4.0` vs. `master`)?

## Contradictions to Resolve

- [ ] **ForSt "eliminates local disk" framing vs. `release-2.4.0` implementation:** Paper/blog highlights emphasize compute-storage separation, while `release-2.4.0` source proves LSM compaction still runs on TaskManagers (no `FLIP-430`), `sync.enforce-local` defaults to `true`, `FileBasedCache` defaults to filling local disk down to `256 MiB` reserve, and savepoints force full SST copies while holding `disableFileDeletions()`. Quantify real local SSD IOPS/capacity requirements in `docs/experiments/`.

## Resolved Questions

- [x] **2026-12-26:** Identified the full Disaggregated State & ForSt FLIP suite (`FLIP-423..430`, `FLIP-455`, `FLIP-473`) and primary PVLDB 2025 paper — see [FLIP-423 Roadmap](sources/flip-423-disaggregated-state.md).
- [x] **2026-12-26:** Verified against `apache/flink` `release-2.4.0` that `ForStStateBackend.supportsSavepointFormat` is strictly `NATIVE`-only, savepoints force `CopyDataTransferStrategy` + `disableFileDeletions()`, and default `NO_CLAIM` savepoint restore also forces full copy — see [Source Audit](sources/flink-2.4-forst-source-audit.md).
- [x] **2026-12-26:** Verified `ForStIncrementalRestoreOperation.java` (`release-2.4.0`) rescale paths (`clip` vs. `ingest` vs. `copyToBaseDBUsingTempDBs()` key-by-key fallback when `allInRange() == false`), `FileBasedCache` write-through/cold-link LRU defaults (`reserve-size = 256 MiB`, `access-before-promote = 6`), and absence of `FLIP-430` remote compaction in `2.4.0` — see [Source Audit](sources/flink-2.4-forst-source-audit.md) and [Disaggregated State & ForSt](topics/disaggregated-state-and-forst.md).
- [x] **2026-12-26:** Verified `FLIP-473` SQL operator coverage in `release-2.0.0` vs. `release-2.4.0` (identical 6 ExecNodes, silent MiniBatch / `DataView` / Session / Retract-TopN sync fallbacks, zero new operators added through `2.4.0`) — see [FLIP-473 Audit](sources/flip-473-async-sql-operators.md).
- [x] **2026-12-26:** Verified Track 1 (AEC) and Track 2 (`ForStFlinkFileSystem`) flaws in `release-2.4.0`: hardcoded `SERIAL_BETWEEN_EPOCH` draining to `0` on every watermark, 1-active-per-key `KeyAccountingUnit` hot-key collapse, global `synchronized` monitor across remote S3 RPCs, serial N+1 `HEAD` storm in `listStatus()` (`FLINK-37686`), and synchronous double-write in `CachedDataOutputStream` — see [AEC & ForStFS Audit](sources/flink-2.4-aec-and-forstfs-audit.md).
- [x] **2026-12-26:** Verified `FLIP-455` (`prepareSnapshotPreBarrier` synchronously calls `drainInflightRecords(0)`), `CopyDataTransferStrategy` (64 KB TaskManager byte-copy on `NO_CLAIM` restore / non-fast-dup savepoint), `FileMappingManager` (`O(N)` `listByPrefix`, `FLINK-37442` leaked remote dirs), and Oct–Dec 2026 native/stream leak commits (`FLINK-40327`, `FLINK-40644`, `FLINK-40645`, `FLINK-40952`) — see [Checkpoint & Transfer Audit](sources/flink-2.4-checkpoint-and-transfer-audit.md) and [ForStDB Critique](topics/forstdb-architectural-critique.md).
- [x] **2026-12-26:** Audited live `release-2.4.0` correctness/data-loss risks (`CachedDataOutputStream` publish-before-close, irreversible `giveUpOwnership()` split-brain, `pipeline.object-reuse` deferred record/key mutation, overdraft drain bailout) and 2024–2026 historical bugs (`FLINK-38433`, `FLINK-40157`, `FLINK-37419`, `FLINK-41810`, `FLINK-36875`, `FLINK-36963`) — see [Correctness & Data-Loss Audit](sources/flink-2.4-correctness-and-dataloss-audit.md).
- [x] **2026-12-26:** Built and executed 5 deterministic JUnit 5 reproducers against `org.apache.flink:*:2.4.0` (0.090s, 5/5 reproduced) proving `CachedDataOutputStream` cache corruption, `AsyncKeyOrderedProcessing` silent record overwrite, `KeyAccountingUnit` leaked key lock, and `giveUpOwnership()` orphan/read-crash — see [Correctness Reproducers](experiments/forst-2.4-correctness-repros.md).
- [x] **2026-12-27:** Audited 22 core `StateBackend` and checkpointing classes in `apache/flink` `master` (`f3753791160`), documenting custom backend requirements, `StreamTask`/`StreamOperatorStateHandler` integration, and the 5 durability invariants (`syncPrepareResources`, `CheckpointStateOutputStream`, `SharedStateRegistry`/`declineWithoutDiscard`, `NO_CLAIM`, `KeyedStateHandle` intersection) — see [StateBackend Interface & Durability](topics/statebackend-interface-and-durability.md) and [Source Audit](sources/flink-statebackend-interface-audit.md).
- [x] **2026-12-27:** Audited all `671 / 671` RocksDB commits (`499 / 499` `src/main` diff+Jira classified via pure-Rust `tools/repo-miner`, `151` real bugs, `121` regex disagreements caught) and updated [RocksDB Historical Data-Loss Bugs](sources/flink-rocksdb-dataloss-history.md) + [RocksDB Performance & Resource History](sources/flink-rocksdb-perf-history.md) (reclassifying `FLINK-40297` as a FLIP-527 feature hook and backfilling `FLINK-9373`, `7268`, `6537`, `35570`, `36338`, `11280`, `11273`, `38558`, `11094`, `16686`, `5146`, `35556`, `39923`).
- [x] **2026-12-27:** Verified post-fork (`>= 2024-04-01`) unported RocksDB fixes against live `flink-statebackend-forst` (`master` `f3753791160`): confirmed **5 live unported bugs** (`FLINK-38415`, `FLINK-40584`, `FLINK-35580` `WriteBatchWrapper`, `FLINK-39923` `Statistics` JNI leak, `FLINK-35556` `SLOT_SHARED_MANAGED(false)`), TM↔JM ownership split-brain (`FileMappingManager`), and FLIP-527 migration parity gap (`FLINK-40297`) — see [ForSt vs. RocksDB Bug Gap Audit](sources/forst-vs-rocksdb-bug-gap-audit.md).
- [x] **2026-12-27:** Extracted and classified `366 / 366` Java StateBackend tests (`158` RocksDB + `73` shared `StateBackendTestBase` + `135` ForSt) via `tools/repo-miner`, yielding `93` `must_have` conformance/regression tests indexed in LanceDB (`search_tests`), and proved a 1-to-1 correlation between missing ForSt test suites (`MapState`, `PrefixIterator`, `WriteBatchWrapper`, `SharedResourcesFactory`, `AutoCompactionIngest`, `CachedDataOutputStream`) and live ForSt bugs — see [ForSt vs. RocksDB Bug Gap Audit](sources/forst-vs-rocksdb-bug-gap-audit.md) and [StateBackend Interface & Durability](topics/statebackend-interface-and-durability.md).
