---
title: "Source Audit: RisingWave Meta Barrier Coordinator Data-Loss & Correctness Bugs (178-Commit Census, 2022–2026)"
category: source
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-30
sources:
  - "../experiments/risingwave-barrier-commits/RECEIPT.md"
  - "../experiments/risingwave-barrier-commits/CLUSTER_REPORT.md"
  - "../experiments/risingwave-barrier-commits/classified_commits.jsonl"
  - "risingwavelabs/risingwave git history (HEAD 81299456436): src/meta/src/barrier"
related:
  - risingwave-hummock-dataloss-audit.md
  - stream-engines-rocksdb-vs-hummock.md
  - ../topics/checkpointing-and-state-overview.md
  - ../topics/statebackend-interface-and-durability.md
tags: [source-audit, risingwave, barrier, checkpointing, recovery, fencing, data-loss, silent-corruption, bug-history]
---

# Source Audit: RisingWave Meta Barrier Coordinator Data-Loss & Correctness Bugs (`2022–2026`)

> **100% Census Coverage Receipt:** Backed by a pure-Rust `tools/repo-miner` subtractive census of all **`651 / 651`** commits touching `src/meta/src/barrier` (`HEAD 81299456436`; `648` Rust prod commits), with **`178 / 178`** `fix(...)` + bug-signal commits diff-classified across 5 batches: **`144` real bugs** (`145` regex vs. LLM disagreements caught), including **`8` `data_loss_or_unrestorable`**, **`22` `silent_corruption_or_wrong_result`**, and **`87` (`60.4%`) `crash_or_recovery_failure`** bugs (`12` of the `30` data-loss/correctness bugs occurred in `2026`). Full dataset: [RECEIPT.md](../experiments/risingwave-barrier-commits/RECEIPT.md) · [CLUSTER_REPORT.md](../experiments/risingwave-barrier-commits/CLUSTER_REPORT.md) · [classified_commits.jsonl](../experiments/risingwave-barrier-commits/classified_commits.jsonl).

---

## 1. Comparative Bug Distribution (RisingWave Barrier vs. Hummock vs. Flink)

| Cluster | RW Meta Barrier *(178 fix/bug of 648)* | RW Hummock *(499 fix/bug of 1,655)* | Flink RocksDB *(499 all `src/main`)* | Flink ForStDB *(139 all `src/main`)* |
|---|---:|---:|---:|---:|
| **`data_loss_or_unrestorable`** | **`8`** *(4 in `2026`)* | **`34`** | `8` | `6` |
| **`silent_corruption_or_wrong_result`** | **`22`** *(8 in `2026`)* | **`52`** | `26` | `9` |
| **`crash_or_recovery_failure`** | **`87`** *(`60.4%` of bugs)* | `100` | `57` | `27` |
| `memory_leak_or_oom` | `2` | `14` | `18` | `8` |
| `perf_or_compaction_or_io` | `12` | `118` | `19` | `4` |
| `config_or_observability_bug` | `13` | `62` | `23` | `4` |
| `non_bug_feature_or_refactor` | `34` | `119` | `348` | `81` |
| **Total Real Bugs / Classified** | **`144 / 178`** | **`380 / 499`** | **`151 / 499`** | **`58 / 139`** |

---

## 2. All 8 `data_loss_or_unrestorable` Bugs

| PR / SHA | Date | Severity | Verified Root Cause |
|---|---|---|---|
| `#22384` (`97e2189783`) | `2025-06-27` | **critical** | `is_valid_after_worker_err` called `node_to_collect.remove(&worker_id).unwrap_or(true)`, unconditionally removing a crashed worker even when it was *required* to collect (`false`), letting Meta commit an epoch missing that worker's state flush. |
| `#28422` (`e137882cfc`) | `2026-12-22` | high | Replacing a streaming job reassigned parallel CDC backfill splits against the old fragment ID instead of `new_cdc_scan_fragment_id`, losing/misassigning CDC backfill splits. |
| `#27208` (`8ef66c709c`) | `2026-09-23` | high | `PartialGraphRecoverer` collected source splits from `database_jobs` instead of the recovering snapshot backfill job's `info.values()`, dropping/misassigning splits on recovery. |
| `#26786` (`8495aae80d`) | `2026-08-26` | high | `BatchRefreshJobCheckpointControl` could complete its first barrier and persist `snapshot_epoch` to catalog before upstream committed `snapshot_epoch`, breaking snapshot consistency and recovery. |
| `#26472` (`1cb94c5f11`) | `2026-08-18` | high | Recovery only preserved background creating jobs and let `clean_dirty_streaming_jobs` wipe recoverable foreground creating jobs on failover. |
| `#21665` (`cad252c739`) | `2025-04-30` | high | `CommandContext` skipped `source_manager.apply_source_change(SourceChange::CreateJob)` when `is_sink_into_table` was true, failing to register source/backfill fragments and initial split assignments. |
| `#14449` (`df3eb218f3`) | `2024-01-10` | high | `ReplaceTable` post-collect updated fragments without dropping old source fragments and calling `source_manager.apply_source_change`, losing split discovery updates on replaced tables. |
| `#14343` (`1842f7affa`) | `2024-01-04` | high | `CommandContext::post_collect` matched `init_split_assignment: _` when persisting `ReplaceTable` fragments, dropping actor split persistence and losing split ownership on subsequent recovery. |

---

## 3. Top `silent_corruption_or_wrong_result` Classes (`22` Bugs)

1. **Missing Recovery Incarnation Fencing (`3` high bugs, `2025–2026`):** `#20879` (`2025-03`, cluster-wide `term_id` on `PbInitRequest`), `#26931` (`2026-09`, per-database `term_id` on `DatabaseCheckpointControl`), and `#27180` (`2026-09`, fencing sink coordinators across recovery)—without fencing tokens, zombie exchange RPCs and pre-recovery sink coordinators silently corrupted recovered databases.
2. **Epoch Ordering, Reversed SST Syncs & Stale Storage Reads (`10` critical/high bugs, `2022–2026`):**
   - `#5065` & `#5169` (`2022-09`, **critical**): `uncommitted_ssts` ordering bugs (`Vec::push` then per-SST `push_front`) placed older SSTs ahead of newer SSTs, causing forward Hummock reads to return stale values.
   - `#8468` & `#5517` (`2022–2023`, high): Missing `wait_epoch_commit` during recovery and after `Pause` scaling allowed recreated/rescaled actors to initialize against a stale Hummock storage version.
   - `#28535` (`2026-12`, high): `CompleteBarrierTask` omitted `finish_epoch` for finished jobs, letting time-travel/optimizer reads query an index before it finished building.
   - `#26420` (`2026-07`, high): `CreatingStreamingJobControl` failed to emit a bridging checkpoint barrier between the last changelog epoch and the first pending upstream barrier for `since`-timestamp sinks.
   - `#10907`, `#5606`, `#5364`, `#2497`, `#1556`: Wrong recovery `prev_epoch` derivation, unsynced force-stopped state, and unsequenced Hummock snapshot pinning/unpinning during MV backfill.
3. **Duplicate Source Splits & Vnode Routing (`3` high bugs):** `#18134` & `#18541` (duplicate source split assignments pushed in barrier mutations without `validate_assignment`); `#8652` (wrong vnode mapping updates after scaling).
4. **Partial Completion & Schema/Time Semantics (`4` high/medium bugs, `2026`):** `#27041` (`2026-09`, table refresh finished on per-table signal instead of waiting for all materialize actors and failed to abandon on recovery); `#25913` (`2026-06`, hidden columns leaked into `PbSinkSchemaChange::original_schema`); `#27118` & `#27209` (`NOW()` progress derivation).

---

## 4. Architectural Takeaway vs. Apache Flink Checkpointing

Flink isolates **Chandy-Lamport checkpoint barriers** (pure state-snapshot coordination) from **topology changes** (rescale/upgrade via savepoints). RisingWave multiplexes **checkpoints + online DDL + online scaling (`Pause`/`Update`) + snapshot backfill + per-database isolated recovery** into one barrier state machine (`src/meta/src/barrier`). That design enables online elasticity without full-cluster restarts, but drives `60.4%` crash/recovery bug density (`87/144`) and recurring fencing, split-handoff, and quorum-accounting bugs well into `2026`.
