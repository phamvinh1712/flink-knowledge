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

- [ ] **[Flink 2.0+ / ForSt]** Under what state-size and remote-storage latency thresholds does `ForStStateBackend` outperform local-disk `EmbeddedRocksDBStateBackend` for P99 throughput and checkpoint duration?
- [ ] **[Flink 2.0 / 2.1 / 2.2 / FLIP-429 & FLIP-430]** Which exact parts of FLIP-429 (local disk secondary cache) and FLIP-430 (remote compaction workers) shipped in Flink 2.0 vs. 2.1/2.2 vs. remain in progress?
- [ ] **[Flink 2.0+ / FLIP-473 / SQL]** Which exact stateful SQL operators (Regular Join, Group Aggregate, Window Aggregate, Deduplicate, Top-N) support `table.exec.async-state.enabled` in Flink 2.0 vs. 2.1/2.2?
- [ ] **[Flink 1.20 / 2.0 / Checkpointing]** How do buffer debloating (`taskmanager.network.memory.buffer-debloat.enabled`) and unaligned checkpoints (`execution.checkpointing.unaligned.enabled`) interact under skewed joins?
- [ ] **[Flink 2.0+ / FLIP-455]** How does checkpointing in-flight async state requests affect checkpoint alignment time and tail latency under high key concurrency?

## Contradictions to Resolve

*(None recorded yet — log conflicting claims between docs, FLIPs, and Flink source code here.)*

## Resolved Questions

- [x] **2026-12-26:** Identified the full Disaggregated State & ForSt FLIP suite (`FLIP-423..430`, `FLIP-455`, `FLIP-473`) and primary PVLDB 2025 paper — see [FLIP-423 Roadmap](sources/flip-423-disaggregated-state.md) and [Disaggregated State & ForSt](topics/disaggregated-state-and-forst.md).
