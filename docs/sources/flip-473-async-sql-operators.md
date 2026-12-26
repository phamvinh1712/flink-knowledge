---
title: "FLIP-473 Audit: Async-State SQL Operator Coverage (Flink 2.0.0–2.4.0)"
category: source
flink_versions: ["2.0", "2.1", "2.2", "2.3", "2.4"]
status: verified
confidence: high
last_verified: 2026-12-26
sources:
  - https://github.com/apache/flink/tree/release-2.4.0/flink-table/flink-table-planner/src/main/java/org/apache/flink/table/planner/plan/nodes/exec/stream
  - https://github.com/apache/flink/tree/release-2.4.0/flink-table/flink-table-runtime/src/main/java/org/apache/flink/table/runtime/operators
related:
  - topics/disaggregated-state-and-forst.md
  - sources/flip-423-disaggregated-state.md
  - OPEN_QUESTIONS.md
tags: [flip-473, sql, async-state, forst, source-audit, flink-2.0, flink-2.4]
---

# FLIP-473 Source Audit: Async-State SQL Operator Coverage (`2.0.0–2.4.0`)

Direct inspection of `flink-table-runtime` and `flink-table-planner` across `apache/flink` tags **`release-2.0.0`** and **`release-2.4.0`** shows **zero new `AsyncState*` SQL operators were added between `2.0.0` and `2.4.0`**.

## 1. Operators Supporting `table.exec.async-state.enabled` (and Silent Sync Fallbacks)

| SQL Operator | ExecNode / Eligibility Check | Async Runtime Operator | Silent Sync Fallbacks (Drop Back to State V1 / Local Disk) |
| :--- | :--- | :--- | :--- |
| **Group Aggregate** | `StreamExecGroupAggregate.java:231-268`, `AggregateUtil.scala:1190-1203` | `AsyncStateGroupAggFunction` | **MiniBatch enabled** (`if (isMiniBatchEnabled)` runs first); **any `DataView` agg** (`COUNT(DISTINCT)`, `LISTAGG`, `COLLECT`, retract `MIN/MAX`, `MapView`/`ListView` UDAFs). |
| **Window TVF Aggregate** | `StreamExecWindowAggregate.java:214-222`, `WindowUtil.scala:378-391` | `AsyncStateWindowAggOperator` (Tumble / Hop / Cumulate) | **Session / unsliced windows** (`!windowAssigner.isInstanceOf[SliceAssigner]`); any `DataView` / `DISTINCT` agg; legacy `StreamExecGroupWindowAggregate`. |
| **Regular Streaming Join** | `StreamExecJoin.java:269-283` | `AsyncStateStreamingJoinOperator` | **MiniBatch join enabled** bypasses async join completely. |
| **Window Join** | `StreamExecWindowJoin.java:186-190` | `AsyncStateWindowJoinOperator` | Sync when `table.exec.async-state.enabled = false`. |
| **Deduplicate** | `StreamExecDeduplicate.java:368-397` | `AsyncStateRowTimeDeduplicateFunction` | **ProcTime dedup**; **MiniBatch dedup**; **rowtime keep-first insert-only** (`// TODO: create async version` at line 372). |
| **Top-N / Rank** | `StreamExecRank.java:242-345` | `AsyncStateFastTop1Function` (Top-1 AppendFast/UpdateFast), `AsyncStateAppendOnlyTopNFunction` | **Retract Top-N**; **UpdateFast Top-N (N > 1)**; **ProcTime AppendOnlyFirstN**. |

## 2. Completely Unsupported Stateful SQL Operators (100% Sync in `2.0.0–2.4.0`)
- `StreamExecIntervalJoin` (Interval Join)
- `StreamExecTemporalJoin` (Temporal Join)
- `StreamExecOverAggregate` (Over Aggregate)
- `StreamExecGlobalGroupAggregate` (Two-Phase / Global MiniBatch Aggregate)
- Window Top-N, Window Deduplicate, and `MATCH_RECOGNIZE` (CEP)

## 3. Interaction with ForSt (`state.backend.forst.sync.enforce-local`)
Because `ForStOptions.SYNC_ENFORCE_LOCAL` defaults to **`true`**, every silent sync fallback above runs on **`ForStSyncKeyedStateBackend` backed by local TaskManager disk**—not disaggregated remote state. Production SQL jobs using MiniBatch, `COUNT(DISTINCT)`, Session Windows, Retract Top-N, Over Aggregates, or Interval/Temporal Joins retain local-disk state risk even when `state.backend.type: forst` and `table.exec.async-state.enabled: true` are both set.
