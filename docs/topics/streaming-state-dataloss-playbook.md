---
title: "Cross-Engine Playbook: Data-Loss & Silent-Corruption Failure Modes in Stateful Stream Processing"
category: topic
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-31
sources:
  - ../sources/flink-rocksdb-dataloss-history.md
  - ../sources/forst-vs-rocksdb-bug-gap-audit.md
  - ../sources/flink-2.4-correctness-and-dataloss-audit.md
  - ../sources/risingwave-hummock-dataloss-audit.md
  - ../sources/risingwave-barrier-dataloss-audit.md
  - ../sources/slatedb-dataloss-audit.md
  - ../sources/cobble-dataloss-audit.md
  - ../experiments/rocksdb-full-499/CLUSTER_REPORT.md
  - ../experiments/forst-commits/CLUSTER_REPORT.md
  - ../experiments/aec-commits/CLUSTER_REPORT.md
  - ../experiments/risingwave-hummock-commits/CLUSTER_REPORT.md
  - ../experiments/risingwave-barrier-commits/CLUSTER_REPORT.md
  - ../experiments/slatedb-commits/CLUSTER_REPORT.md
  - ../experiments/cobble-commits/CLUSTER_REPORT.md
related:
  - statebackend-interface-and-durability.md
  - rocksdb-architecture-and-flink-fit.md
  - forstdb-architectural-critique.md
  - custom-statebackend-design-rfc.md
tags: [playbook, data-loss, silent-corruption, rocksdb, forst, risingwave, hummock, barrier, slatedb, cobble, durability]
---

# Cross-Engine Playbook: Data-Loss & Silent-Corruption Failure Modes in Stateful Stream Processing

Synthesis of **`2,052` diff-classified commits (`1,020` real bugs: `95` `data_loss_or_unrestorable` + `176` `silent_corruption_or_wrong_result` + `358` `crash_or_recovery_failure`)** mined via pure-Rust `tools/repo-miner` across Apache Flink (`RocksDB`, `ForStDB`, `AEC`), RisingWave (`Hummock`, `Meta Barrier`), SlateDB (`slatedb/src`), and Cobble (`cobble/src`).

**Core Conclusion:** Switching from Java + embedded C++ RocksDB to Rust + S3-native LSM (**Hummock**) did **not** eliminate distributed stateful data-loss classes—it moved where they hit. The same 8 concrete scenarios triggered permanent data loss in both engines.

---

## 1. Cross-Engine Census Scorecard

| Subsystem Mined | Scope | Classified | Real Bugs | Data Loss | Silent Corruption | Crash / Recovery |
|---|---|---:|---:|---:|---:|---:|
| **Flink RocksDB** | All `src/main` (`499` of `671` total, 10 yr) | `499` | `151` | `8` | `26` | `57` |
| **Flink ForStDB** | All `src/main` (`139` of `170` total, 2 yr) | `139` | `58` | `5` | `9` | `27` |
| **Flink AEC** | All `src/main` (`97` of `112` total, 2 yr) | `97` | `14` | `1` | `5` | `8` |
| **RisingWave Hummock** | `fix` + bug-signal (`499` of `1,655` prod / `1,705` total, 4 yr) | `499` | `380` | `34` | `52` | `100` |
| **RisingWave Meta Barrier** | `fix` + bug-signal (`178` of `648` prod / `651` total, 4 yr) | `178` | `144` | `8` | `22` | `87` |
| **SlateDB** | Non-feature/bug (`519` of `743` prod / `745` total, 2 yr) | `519` | `188` | `19` | `40` | `58` |
| **Cobble** | Non-feature/bug (`121` of `450` core engine commits, `v0.6.0`) | `121` | `85` | `20` | `22` | `21` |
| **TOTAL** | — | **`2,052`** | **`1,020`** | **`95`** | **`176`** | **`358`** |

---

## 2. The 8 Concrete Scenarios That Trigger Permanent Data Loss

### A. Storage, Upload & GC Scenarios

1. **Premature Remote GC Deletion (The #1 Failure Class in Both Engines)**
   - **Trigger:** Concurrent checkpoints, subsumption, `CLAIM`/`NO_CLAIM` savepoint restore, trivial-move compaction, time-travel/backup pinning, or delayed commit notifications race with the garbage collector's live-object set.
   - **Receipts:** Flink `FLINK-38574`, `FLINK-29913`, `FLINK-26985`, `FLINK-25395`, ForSt `giveUpOwnership()` split-brain; RisingWave `#27744`, `#24269`, `#20108`, `#20101`, `#18945`, `#16260`, `#4211`, `#1583`; SlateDB `#1672`, `#1657`, `#1576`, `#1071`, `#1028`, `#984`; Cobble `c3ba5931`, `dcfc3c6c`, `3b07d66a`, `5ee705d3`, `840e1c10`, `96944290`, `f17d0eec`, `8d92805b`, `40d6f0cb`.
2. **Swallowed Async Upload / I/O Errors Committing Missing Files**
   - **Trigger:** A background SST upload, `close()`, or object-listing stream fails, the wrapper drops the inner `Result`/exception and returns `Ok(())` or EOF, and metadata commits pointers to unpersisted files.
   - **Receipts:** RisingWave `#5261`, `#12031`, `#17730` (`3` separate years where `JoinHandle<Result<()>>` / OpenDAL `close()` discarded inner errors), `#27266` (`list()` `.ok()?` turned errors into EOF); Flink `FLINK-9373` (ignoring `RocksIterator.status()` truncated snapshots as EOF), ForSt `CachedDataOutputStream` publish-before-close.
3. **Compaction Filters or Empty Compaction Outputs Wiping Live State**
   - **Trigger:** Background compaction runs with a stale live-table list, an overflowing TTL integer, wrong table serde across table boundaries, or an empty split list—compacting live state into `0` output SSTs.
   - **Receipts:** RisingWave `#3128`, `#3141`, `#3234`, `#7747` (`StateCleanUpCompactionFilter` stale `existing_table_ids`), `#9303` (`u32` TTL overflow > `49.7` days wrapped in release builds), `#24890` (stale cached `last_serde`), `#2894`, `#2251` (empty `CompactTask.splits` returned `compact_success = true` with `0` output SSTs).
4. **Shared Directory / Path Collisions & Non-Atomic Writes**
   - **Trigger:** Chained operators sharing a local dir, two clusters sharing an S3 prefix, `CLAIM` savepoints persisting relative paths, or crashes mid-write without atomic temp-rename.
   - **Receipts:** Flink `FLINK-12296` (chained keyed operators wiped each other's RocksDB dir), `FLINK-39964` (`CLAIM` relative handle broke next failover); RisingWave `#9642` (missing `cluster_id/0` exclusive fence let two clusters GC each other's S3 bucket), `#15155` (missing `atomic_write_dir`).

### B. Checkpoint Quorum, Recovery & Mutation Scenarios

5. **Incomplete Barrier Quorum Commit (Worker Failure Mid-Barrier)**
   - **Trigger:** A worker crashes during barrier collection and the coordinator drops it from the required-ack set instead of aborting the checkpoint—committing an epoch missing that worker's state flush.
   - **Receipts:** RisingWave `#22384` (`node_to_collect.remove(&worker_id).unwrap_or(true)` dropped crashed required workers).
6. **Dropped Buffered Writes During Lock Races, Cancellation, or Teardown**
   - **Trigger:** Read-clone-release-write lock races clobber concurrent commits, an instance is destroyed before its sealed memtables flush, or memtables are drained before a fallible merge/upload starts.
   - **Receipts:** RisingWave `#19931` (`may_destroy_instance` dropped unsynced sealed IMMs), `#9358` (drained `imms` lost on merge failure), `#4890`, `#3651` (read-clone-write lock races); Flink `FLINK-11094` (unaccessed restored state dropped), `FLINK-35570` (file-merged handles lost).
7. **Lost Source Splits Across Online DDL, Table Replace, or Recovery**
   - **Trigger:** Job/table replacement, `sink-into-table`, or snapshot-backfill recovery drops `init_split_assignment`, reassigns splits to the old fragment ID, or collects splits from the wrong job map.
   - **Receipts:** RisingWave `#28422`, `#27208`, `#21665`, `#14449`, `#14343` (`init_split_assignment: _` ignored).
8. **Destructive Recovery Cleanup & Premature Epoch Persistence**
   - **Trigger:** Failover cleanup wipes recoverable foreground creating jobs, a downstream job persists `snapshot_epoch` before upstream commits it, or time-travel/backup vacuum deletes cross-DB snapshots out of epoch order.
   - **Receipts:** RisingWave `#26786`, `#26472`, `#28472`, `#26390`, `#26048`, `#17227`.

---

## 3. Top 5 Silent-Corruption Patterns (`176` Bugs — Wrong Results Without Crashing)

1. **Tombstone Dropping & Key Resurrection:** Conflating "missing" with "deleted" (`#3405`: `Option<Bytes>`), dropping tombstones on penultimate level `L_{n-1}` (`#14751`), asymmetric delete vs. put watermark bounds (`#15232`), Bloom-filter misses skipping range tombstones (`#7619`/`#8009`), fast raw-block copies across deleted boundaries (`#14233`), or row-limited memtable scans / empty-base merge shortcuts dropping delete barriers (Cobble `44dec307`, `c4407a0e`).
2. **Broken LSM / MVCC Ordering & Concurrent Compaction Overlap:** Concurrent compactions writing overlapping SSTs into non-overlapping levels (`#25946`, `#6195`, `#5905`; Cobble `e871152c`, `4ed95e3c`), reversed SST epoch order (`#5065`/`#5169`), spill-offset `0` hiding same-epoch writes (`#14607`), or `>` vs `>= min_epoch` on backward scans (`#28326`).
3. **Iterator Bounds, Seek & Schema/Column-Family Traps:** Unbounded prefix scans walking neighbor tombstones/tables (`FLINK-40584`, `17800`; `#17805`, `#24416`), stale key serializer retained after schema evolution (`FLINK-12064`, `11280`), `debug_assert_eq!` allowing multi-table blocks in release builds (`#18235`), and non-default CF width/projection bugs or `1u8 << 8` mask wrap-around (Cobble `59698c66`, `08f3e2f1`, `f00ffcf0`, `a859614d`).
4. **Missing Recovery Incarnation Fencing & Stale Storage Versions:** Recreated/rescaled actors reading stale storage before `wait_epoch_commit` (`#8468`, `#5517`), or zombie exchange RPCs / sink coordinators from a prior recovery term corrupting a recovered database (`#20879`, `#26931`, `#27180`).
5. **Mutable Object / Shared Cache Concurrency & Key-Collision Races:** Async execution holding reused mutable records (`pipeline.object-reuse` in Flink AEC), shared deserialization buffers (`FLINK-11273`), local disk cache `u32` offset overflows past `4 GiB` / hole-punching races (`#5039`), and **unscoped shared-cache keys leaking blocks across databases** (SlateDB `#1087`, `#1350`, `#1654`; Cobble `d9d609c4`).

---

## 4. Five Non-Negotiable Engineering Guardrails

1. **One Authoritative GC Owner + Single Locked Pin-Set:** Never split remote file deletion between workers and coordinator; compute every GC exclusion (`active`, `pinned`, `backup`, `time_travel`, `changelog`, `in-flight`) inside one function under the version lock, and write an exclusive cluster-ID fence on bucket init.
2. **Make Swallowed Upload/I/O Errors Unrepresentable:** Flatten every nested `JoinHandle<Result<()>>` / `close()` / `iterator.status()` into a `#[must_use]` verified upload receipt before committing metadata; never use `.ok()?` on storage listings.
3. **Use 3-State Lookups (`Value | Tombstone | Missing`) & Release `assert!`s on Storage Invariants:** Enforce non-empty compaction outputs, single-table blocks, non-overlapping level ranges, and `u64` TTL/offset math in release builds (never `debug_assert!`).
4. **End-to-End Incarnation Fencing (`term_id`) + Strict Barrier Quorum:** Reject any exchange/sink/commit RPC with a stale `term_id`, and abort the checkpoint epoch if *any* required worker fails before acking.
5. **Automate Chaos Tests for the 5 Ugly Edges:** (a) worker kill mid-barrier, (b) concurrent checkpoint + subsumption + `CLAIM`/`NO_CLAIM` savepoint restore, (c) TTL/tombstone resurrection across spilled levels, (d) multi-step rescale + DDL/replace split handoff, and (e) `pipeline.object-reuse` / async cancellation.
