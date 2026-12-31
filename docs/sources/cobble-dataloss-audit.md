---
title: "Source Audit: Cobble Data-Loss & Correctness Bugs (121-Commit Census, 2026)"
category: source
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-31
sources:
  - "../experiments/cobble-commits/RECEIPT.md"
  - "../experiments/cobble-commits/CLUSTER_REPORT.md"
  - "../experiments/cobble-commits/classified_commits.jsonl"
  - "cobble-project/cobble git history (HEAD e71ec73cdfb, v0.6.0, 2026-12-30): cobble/src, cobble-common/src, src"
related:
  - cobble-architecture-and-rocksdb-comparison.md
  - ../topics/streaming-state-dataloss-playbook.md
  - slatedb-dataloss-audit.md
  - risingwave-hummock-dataloss-audit.md
  - flink-rocksdb-dataloss-history.md
tags: [source-audit, cobble, data-loss, silent-corruption, compaction, snapshot, column-family, cache-poisoning, bug-history]
---

# Source Audit: Cobble Data-Loss & Correctness Bugs (`2026`)

> **100% Census Coverage Receipt:** Backed by a pure-Rust `tools/repo-miner` subtractive census of all **`450 / 450`** core storage-engine commits across Cobble's full rename history (`src` → `cobble-common/src` → `cobble/src`, `HEAD e71ec73cdfb`, `v0.6.0`), with **`121 / 121`** non-feature commits diff-classified (`--export-jsonl non-feature`): **`85` real bugs** (`85` regex-vs-LLM disagreements caught, including hidden correctness fixes inside `refactor:` and `perf:` commits), comprising **`20` `data_loss_or_unrestorable` (`23.5%` of real bugs)** and **`22` `silent_corruption_or_wrong_result` (`25.9%` of real bugs)** — **nearly half (`49.4%`) of all core-engine bugs are data-loss or silent-corruption bugs**. Full dataset: [RECEIPT.md](../experiments/cobble-commits/RECEIPT.md) · [CLUSTER_REPORT.md](../experiments/cobble-commits/CLUSTER_REPORT.md) · [classified_commits.jsonl](../experiments/cobble-commits/classified_commits.jsonl).

---

## 1. Five-Engine Storage Bug Comparison (Same `repo-miner` Taxonomy)

| Cluster | Cobble *(121 non-feat of 450)* | SlateDB *(519 non-feat of 743)* | Flink RocksDB *(499 all `src/main`)* | Flink ForStDB *(139 all `src/main`)* | RW Hummock *(499 fix/bug of 1,655)* |
|---|---:|---:|---:|---:|---:|
| **`data_loss_or_unrestorable`** | **`20`** *(`23.5%`)* | `19` *(`10.1%`)* | `8` *(`5.3%`)* | `5` *(`8.6%`)* | `34` *(`8.9%`)* |
| **`silent_corruption_or_wrong_result`** | **`22`** *(`25.9%`)* | `40` *(`21.3%`)* | `26` *(`17.2%`)* | `9` *(`15.5%`)* | `52` *(`13.7%`)* |
| `crash_or_recovery_failure` | `21` | `58` | `57` | `27` | `100` |
| `memory_leak_or_oom` | `1` | `14` | `18` | `3` | `14` |
| `perf_or_compaction_or_io` | `12` | `28` | `19` | `4` | `118` |
| `config_or_observability_bug` | `9` | `29` | `23` | `4` | `62` |
| `non_bug_feature_or_refactor` | `36` | `331` | `348` | `81` | `119` |
| **Total Real Bugs / Classified** | **`85 / 121`** | **`188 / 519`** | **`151 / 499`** | **`58 / 139`** | **`380 / 499`** |

---

## 2. All 20 `data_loss_or_unrestorable` Bugs (3 Systemic Classes)

### A. Snapshot Retention, Incremental Base Pinning & Import/Export Ownership (`10` critical/high bugs)

| SHA | Date | Severity | Verified Root Cause |
|---|---|---|---|
| `cac9e3a6` | `2026-11-16` | high | `AdoptionCoordinator` reclaimed import leases directly without coordinating with `SnapshotManager` retention/restart state, risking premature lease removal. |
| `c3ba5931` | `2026-11-03` | **critical** | Offline shard/global snapshot cleanup ignored export leases and exposed `preserve_dependencies=false`, deleting source snapshots still leased by importing target DBs. |
| `3a3dc0a9` | `2026-10-03` | **critical** | `SnapshotManager` checked cancellation before incrementing `schema_ref_counts` while cancel still decremented them, and `SchemaManager` tracked a single `max_persisted_schema_id`, deleting needed schema files. |
| `dcfc3c6c` | `2026-08-09` | **critical** | Snapshot retention ran after enqueuing materialization before pinning the incremental base in `incremental_references`, deleting the base and leaving child snapshots unrestorable. |
| `3b07d66a` | `2026-08-09` | **critical** | DB restore passed `retained_owned_source_id=None`, causing the restored DB to treat source snapshot files as owned and delete them during compaction/expiration. |
| `5ee705d3` | `2026-08-08` | **critical** | Incremental snapshot materialization did not pin its selected base before publishing the child manifest, allowing concurrent expiration to leave the published snapshot unrestorable. |
| `840e1c10` | `2026-08-08` | **critical** | Bucket expansion imported source SST/VLOG files without rewriting origin to `ReplicaOrigin::ExternalPersistent`, letting the target DB delete the source DB's live files. |
| `346905af` | `2026-04-23` | **critical** | `SnapshotManager::next_id` did not advance past restored manifest IDs, reusing IDs and overwriting earlier manifests. |
| `40d6f0cb` | `2026-03-29` | **critical** | `DbCoordinator` pruned excess snapshots without sorting collected IDs, deleting arbitrary or newest committed snapshots. |
| `237ec6e0` | `2026-02-07` | high | `MaintainerNode` wrote relative `bucket_snapshot_manifest_path` paths into global snapshot manifests instead of volume-qualified paths, breaking cross-volume restore. |

### B. Dedicated Compactor Orphan-Sweep & Apply State Machine (`7` critical bugs in 15 days)

| SHA | Date | Severity | Verified Root Cause |
|---|---|---|---|
| `a32f7d4b` | `2026-08-08` | **critical** | Dedicated compaction results lacked `topology_epoch` fencing and active job lease checks across rescales/tiering. |
| `53c7701d` | `2026-07-28` | **critical** | Dedicated compaction apply omitted `lsm_topology_lock`, indexed manifests by `tree_idx` instead of `tree_scope` across rescales, and skipped durable snapshot barriers on absence-only ops. |
| `24c5ea15` | `2026-07-25` | **critical** | Internal consistency errors during dedicated compaction apply deleted the result/job dir while the LSM still referenced those outputs; also had compactor file-ID collisions with manifest IDs. |
| `03d9bc5c` | `2026-07-25` | **critical** | Treated in-memory LSM presence as `AlreadyAppliedAndCommitted`, skipping `commit_and_verify` and deleting the compaction result without durable manifest proof. |
| `96944290` | `2026-07-24` | **critical** | Orphan sweep failed open on manifest read errors (empty set) and checked only the latest manifest, deleting committed outputs needed by older unexpired snapshots. |
| `f17d0eec` | `2026-07-24` | **critical** | Orphan sweep compared unix-second mtimes against millisecond timestamps and omitted `db_id` base_dir, sweeping active jobs and committed SSTs. |
| `8d92805b` | `2026-07-24` | **critical** | Orphan sweep compared relative output paths against volume-absolute manifest paths, failing to match committed outputs and deleting them. |

### C. Close Drain & Non-Atomic Metadata Replacement (`3` bugs)
- **`4e1a35bc` (`2026-10-31`, high):** `Db::close` returned without waiting for async physical file deletions, letting background deletes race storage handoff on reopen.
- **`87dec40c` (`2026-10-24`, critical):** Flush worker rejected queued flushes during `DbLifecycleState::Closing`, dropping already-admitted flushes on graceful close.
- **`e5098e3f` (`2026-10-16`, medium):** `OpendalFileSystem` fell back to non-atomic copy-then-delete even when `supports_atomic_replace` was true.

---

## 3. Top `silent_corruption_or_wrong_result` Classes (`22` Bugs)

1. **Column-Family / Schema-Width & Projection Mismatches (`10` bugs — largest silent-corruption driver):**
   - `59698c66` (**critical**): `(1u8 << ((num_columns - 1) % 8 + 1)) - 1` overflowed `u8` (`1 << 8`) whenever `num_columns % 8 == 0`, wrapping to `0` in release builds and silently masking out all 8 columns in the final byte on SST reads!
   - `08f3e2f1` (**critical**): `LSMTree::add_level0_files` ignored `column_family_id`, checking flushed L0 files into wrong CF trees.
   - `f00ffcf0`, `76f01213`, `a859614d`, `f2f6d540`, `25445a29`, `7a07d8c7` *(hidden in `refactor:`)*, `61d81fd2`, `61fadce6`: non-default CFs decoded/merged/evolved with default-CF column widths or wrong `MergeOperator` indices after column projection.
2. **Tombstone Resurrection, Delete Barriers & Memtable Ordering (`4` bugs):**
   - `44dec307` (**critical**, `2026-12-17`): limited memtable scans counted versions toward `max_rows` instead of distinct keys, dropping later tombstones and resurrecting deleted keys.
   - `c4407a0e` (**critical**): merging empty terminal `Delete`/`Put` with newer `Merge` returned `ValueType::Merge`, erasing the delete barrier.
   - `349abd1b` (**critical**): `MemtableScanIterator` let zero-copy `Bytes` views escape lock and be overwritten in place; `011bfe46` *(hidden in `perf:`)*: `HashMemtable` derived `Ord` sorted duplicate keys ascending by offset/value, inverting merge precedence.
3. **Iterator Seek, Merge Order & Non-Tiered Level Overlap (`6` bugs):**
   - `e871152c` (**critical**): compaction omitted output-level gap files between sparse inputs, creating overlapping SSTs in non-tiered levels; `4ed95e3c` (duplicate compaction completion re-installed overlapping SSTs).
   - `78123d5a` (**critical**): `MergingIterator` kept yielding higher keys after a child paused at a block boundary; `4b7fb268` (**critical**) & `251b0792` (`SSTIterator` binary search skipped blocks on gaps); `87fa21c9` (`OrderedMemtableKvIterator::seek` skipped newer duplicates).
4. **Cross-DB Shared Foyer Cache Poisoning & VLOG File-ID Collision (`2` bugs):**
   - `d9d609c4` (**critical**): `BlockCacheKey` keyed only `(file_id, block_id, kind)` without DB/bucket namespace, causing cross-DB/shard cache collisions (exact same bug class as SlateDB `#1087`/`#1350`/`#1654`).
   - `258ace05` (high): `DedicatedCompactor::advance_file_id_allocator` ignored `observation.vlog_files`, causing compaction output SST IDs to collide with existing VLOG files.
