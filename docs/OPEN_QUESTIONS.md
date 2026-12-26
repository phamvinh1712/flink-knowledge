---
title: Open Questions & Hypotheses
category: tracker
flink_versions: ["1.20", "2.0"]
status: verified
last_verified: 2026-12-26
tags: [hypotheses, open-questions, tracker]
---

# Open Questions & Hypotheses

Track unresolved questions, testable hypotheses, and cross-version contradictions here so future sessions do not repeat investigation dead ends.

## Active Research Questions

- [ ] **[Flink 2.0 / ForSt]** Under what state-size and remote-storage latency thresholds does `ForStStateBackend` outperform local-disk `EmbeddedRocksDBStateBackend` for P99 throughput and checkpoint duration?
- [ ] **[Flink 1.20 / 2.0 / Checkpointing]** How do buffer debloating (`taskmanager.network.memory.buffer-debloat.enabled`) and unaligned checkpoints (`execution.checkpointing.unaligned.enabled`) interact under skewed joins?
- [ ] **[Flink 2.0 / SQL]** Which stateful SQL operators adopt the async state execution model in Flink 2.0 vs. remaining synchronous?

## Contradictions to Resolve

*(None recorded yet — log conflicting claims between docs, FLIPs, and Flink source code here.)*

## Resolved Questions

*(Move verified items here with date and link to the topic/experiment note that settled them.)*
