---
title: Open Questions & Hypotheses
category: tracker
flink_versions: ["1.20", "2.0", "2.1", "2.2"]
status: verified
last_verified: 2026-12-26
tags: [hypotheses, open-questions, tracker]
---

# Open Questions & Hypotheses

Track unresolved questions, testable hypotheses, and cross-version contradictions here so future sessions do not repeat investigation dead ends.

## Active Research Questions

- [ ] **[Flink 2.0+ / ForSt vs. RocksDB]** Under what state-size, cache-hit-ratio, and remote-storage latency thresholds does `ForStStateBackend` beat local-disk `EmbeddedRocksDBStateBackend` on P99 latency (not just checkpoint duration)?
- [ ] **[Flink 2.0–2.2 / ForSt Savepoints]** In `apache/flink` source code, does ForSt native savepoint creation deep-copy remote SSTs into the target savepoint directory for self-containment, or use server-side copy/linking when on the same filesystem?
- [ ] **[Flink 2.0–2.2 / ForSt Rescale]** In `ForStIncrementalRestoreOperation.java` (`restoreWithRescaling`), what are the exact conditions for using `clip` vs. `ingest` vs. key-by-key fallback, and how is `FLINK-42064` (S3 `HEAD` storm) fixed?
- [ ] **[Flink 2.0 / 2.1 / 2.2 / FLIP-429 & FLIP-430]** What is the exact implementation status of FLIP-429 (`FileBasedCache` eviction/sizing) and FLIP-430 (remote compaction workers) across Flink 2.0, 2.1, and 2.2?
- [ ] **[Flink 2.0+ / FLIP-473 / SQL]** Which exact stateful SQL operators (Regular Join, Group Aggregate, Window Aggregate, Deduplicate, Top-N) support `table.exec.async-state.enabled` in Flink 2.0 vs. 2.1/2.2?
- [ ] **[Flink 1.20 / 2.0 / Checkpointing]** How do buffer debloating (`taskmanager.network.memory.buffer-debloat.enabled`) and unaligned checkpoints (`execution.checkpointing.unaligned.enabled`) interact under skewed joins?
- [ ] **[Flink 2.0+ / FLIP-455]** How does checkpointing in-flight async state requests affect checkpoint alignment time and tail latency under high key concurrency?

## Contradictions to Resolve

- [ ] **ForSt "eliminates local disk" marketing vs. `FileBasedCache` + local compaction reality:** Paper highlights emphasize compute-storage separation, while Flink 2.0–2.2 still runs LSM compaction on TaskManagers (`FLIP-430` WIP), defaults sync operators to local disk (`state.backend.forst.sync.enforce-local`), and relies on local SSD caching (`FileBasedCache`) to avoid ~100× remote read latency cliffs. Quantify real local SSD IOPS/capacity requirements in `docs/experiments/`.

## Resolved Questions

- [x] **2026-12-26:** Identified the full Disaggregated State & ForSt FLIP suite (`FLIP-423..430`, `FLIP-455`, `FLIP-473`) and primary PVLDB 2025 paper — see [FLIP-423 Roadmap](sources/flip-423-disaggregated-state.md) and [Disaggregated State & ForSt](topics/disaggregated-state-and-forst.md).
- [x] **2026-12-26:** Confirmed `ForStStateBackend` does not support canonical savepoints (native-only), blocking State Processor API and canonical cross-backend migration in Flink 2.0–2.2 — see [Disaggregated State & ForSt](topics/disaggregated-state-and-forst.md).
