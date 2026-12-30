---
title: "Source Audit: RisingWave Hummock Data-Loss & Correctness Bugs (499-Commit Census, 2022–2026)"
category: source
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-29
sources:
  - "../experiments/risingwave-hummock-commits/RECEIPT.md"
  - "../experiments/risingwave-hummock-commits/CLUSTER_REPORT.md"
  - "../experiments/risingwave-hummock-commits/classified_commits.jsonl"
  - "risingwavelabs/risingwave git history (HEAD 81299456436): src/storage/src/hummock, src/meta/src/hummock, src/object_store"
related:
  - risingwave-barrier-dataloss-audit.md
  - stream-engines-rocksdb-vs-hummock.md
  - flink-rocksdb-dataloss-history.md
  - forst-vs-rocksdb-bug-gap-audit.md
  - ../topics/custom-statebackend-design-rfc.md
tags: [source-audit, risingwave, hummock, data-loss, silent-corruption, lsm, s3-gc, bug-history]
---

# Source Audit: RisingWave Hummock Data-Loss & Correctness Bugs (`2022–2026`)

> **100% Census Coverage Receipt:** Backed by a pure-Rust `tools/repo-miner` subtractive census of all **`1,705 / 1,705`** commits touching RisingWave's Hummock storage engine (`src/storage/src/hummock`, `src/meta/src/hummock`, `src/object_store`, `HEAD 81299456436`; `1,655` Rust prod commits), with **`499 / 499`** `fix(...)` + bug-signal commits diff-classified across 13 parallel batches: **`380` real bugs** (`299` regex vs. LLM disagreements caught), including **`34` `data_loss_or_unrestorable`** and **`52` `silent_corruption_or_wrong_result`** bugs (`13` fixed in `2026` alone). Full dataset: [RECEIPT.md](../experiments/risingwave-hummock-commits/RECEIPT.md) · [CLUSTER_REPORT.md](../experiments/risingwave-hummock-commits/CLUSTER_REPORT.md) · [classified_commits.jsonl](../experiments/risingwave-hummock-commits/classified_commits.jsonl).

---

## 1. Comparative Bug Distribution (Same `repo-miner` Taxonomy)

| Cluster | RisingWave Hummock *(499 fix/bug of 1,655)* | Flink RocksDB *(499 all `src/main`, 10 yr)* | Flink ForStDB *(139 all `src/main`, 2 yr)* |
|---|---:|---:|---:|
| **`data_loss_or_unrestorable`** | **`34`** *(2022–2026)* | `8` | `6` |
| **`silent_corruption_or_wrong_result`** | **`52`** *(2022–2026)* | `26` | `9` |
| `crash_or_recovery_failure` | `100` | `57` | `27` |
| `memory_leak_or_oom` | `14` | `18` | `8` |
| `perf_or_compaction_or_io` | `118` | `19` | `4` |
| `config_or_observability_bug` | `62` | `23` | `4` |
| `non_bug_feature_or_refactor` | `119` | `348` | `81` |
| **Total Real Bugs / Classified** | **`380 / 499`** | **`151 / 499`** | **`58 / 139`** |

**Yearly breakdown of Hummock data-loss + silent-corruption bugs (`86` total):** `2022: 31` · `2023: 17` · `2024: 21` · `2025: 4` · **`2026: 13`**.

---

## 2. The 5 Dominant Data-Loss Bug Classes (`34` Bugs)

### A. Premature S3 Object GC Deletion (`8` critical/high bugs, `2022–2026`)
Even with a single central `Meta Service` (`HummockManager`), coordinating `version_pinned`, `backup_pinned`, `time_travel`, `change_log_retention`, `trivial_move`, and active commits across async GC workers proved to be Hummock's single largest source of catastrophic data-loss bugs:

| PR / SHA | Date | Severity | Verified Root Cause |
|---|---|---|---|
| `#27744` (`51395ef841`) | `2026-11-09` | **critical** | Version transactions & GC failed to track `gc_manager.change_log_retention` and backup/time-travel object references, letting GC prematurely delete live SSTs. |
| `#24269` (`4982aad1ad`) | `2026-01-05` | high | `gc.rs` and `BackupReader` read backup-pinned object IDs synchronously without awaiting backup-manager sync, racing in-progress metadata backups. |
| `#20108` (`326ec19161`) | `2025-01-11` | **critical** | GC candidate filtering excluded `backup_pinned` but omitted `version_pinned` (`get_tracked_object_ids`), risking premature deletion of active-version SSTs. |
| `#20101` (`4c384402b6`) | `2025-01-11` | **critical** | `truncate_time_travel` subtracted only `latest_valid_version_object_ids` and directly enqueued objects into `gc_manager.add_may_delete_object_ids`. |
| `#18945` (`360fe8adc5`) | `2024-10-16` | **critical** | GC added objects to `delete_object_tracker` without holding `self.versioning.read()`, racing `commit_epoch` / `report_compact_tasks`. |
| `#16260` (`addc87d3aa`) | `2024-04-16` | **critical** | `create_version_checkpoint` skipped populating `stale_objects` when `enable_hummock_data_archive` was enabled. |
| `#4211` (`1373b6cc02`) | `2022-07-27` | **critical** | `Versioning` did not skip `trivial_move` `HummockVersionDelta`s when scanning for obsolete SSTs, scheduling live trivially-moved SSTs for GC deletion. |
| `#1583` (`5e421c465a`) | `2022-04-05` | **critical** | Orphan SST vacuum lacked a `meta_delete_timestamp` fence before deletion, racing a delayed commit adding the SST to a live `HummockVersion`. |

### B. Swallowed Async Upload & Listing Errors (`4` critical/high bugs, `2022–2026`)
- **`#5261` (`c8cd911d43`, `2022`, critical):** `Compactor` discarded the inner `HummockResult` inside `upload_join_handle`, committing metadata for failed/aborted S3 SST uploads.
- **`#12031` (`e26bf3224c`, `2023`, critical):** `OpenDalStreamingUploader::finish` aborted on `writer.close().await` failure and swallowed the error, returning `Ok(())` for an unpersisted SST.
- **`#17730` (`4285633816`, `2024`, critical):** `SstableMultiBuilder::finish` checked only Tokio `JoinError` from `try_join_all(...)` and discarded `Vec<HummockResult<()>>`, silently committing unuploaded SSTs.
- **`#27266` (`5149d7b2cb`, `2026-09`, high):** `OpendalObjectStore::list` used `op.stat(&key).await.ok()?` inside `stream::unfold`, silently turning `stat()` errors into clean EOF.
- *(Related durability gap: `#15155` (`65550a0e0c`, `2024`) omitted `atomic_write_dir` on OpenDAL `fs`/`hdfs`/`webhdfs` backends; `#23005` omitted `Metakey::LastModified` needed by GC age thresholds.)*

### C. Compaction Filters Permanently Purging Live Data (`6` critical/high bugs)
- **`#3128`, `#3141`, `#3234`, `#7747` (`2022–2023`, critical):** `StateCleanUpCompactionFilter` received stale or incomplete `existing_table_ids` (e.g., fetching `all_table_ids` before acquiring the `versioning` lock in `#7747`, or registering MVs under the wrong compaction group in `#3141`), permanently deleting live table/MV KVs during compaction.
- **`#9303` (`9871886aed`, `2023`, high):** `TtlCompactionFilter` and `TtlReclaimCompactionPicker` computed `(*ttl_second_u32 * 1000) as u64` in `u32` arithmetic—overflowing for TTL > `49.7` days and wrapping to a tiny retention window in release builds that permanently purged live keys.
- **`#24890` (`b1e96df862`, `2026-02`, high):** `NonPkPrefixSkipWatermarkState` & `ValueSkipWatermarkState` cached `last_serde` without clearing it across table boundaries, decoding/pruning live keys with another table's serde during compaction.

### D. Empty Compaction Outputs, Lock-Order Clobbering & Dropped Memtables (`6` critical bugs)
- **`#2894` (`868cf03516`) & `#2251` (`511fffb0f4`, `2022`, critical):** Empty `CompactTask.splits` caused `Compactor` to run `0` subtasks, report `compact_success = true` with `0` output SSTs, and drop all input SSTs.
- **`#4890` (`cf2ddd4288`) & `#3651` (`480010f64b`, `2022`, critical):** Read-clone-release-write lock races in `HummockManager` trivial-move and `LocalVersionManager` clobbered concurrent epoch commits / `shared_buffer` writes.
- **`#19931` (`c40eb045c9`, `2024`, critical) & `#9358` (`12f4d7a43b`, `2023`, critical):** `UnsyncData::may_destroy_instance` eagerly dropped unsynced sealed IMMs before flush; `HummockUploader` drained `imms` before merge startup and lost them on failure.

### E. Time-Travel, Backup, Upgrade & Cross-Cluster Loss (`7` high bugs, `2023–2026`)
- **`#28472` (`6370476486`, `2026-12`):** `time_travel_snapshot_interval_counter` mutated outside `VarTransaction`, breaking version reconstruction after failed commits.
- **`#26390` (`668df343b7`, `2026-07`):** Cross-DB non-monotonic epoch ordering caused time-travel vacuum to delete retained snapshots needed by another DB.
- **`#26048` (`706f938a72`, `2026-06`):** Legacy table change logs lost on upgrade/restart due to initialization order before `load_meta_store_state`.
- **`#19253`, `#18886`, `#17227` (`2024`):** Broken time-travel delta replay on new compaction groups / pre-computed `l0_sub_level_id`; `BackupReader` matched global instead of per-table epochs.
- **`#9642` (`a1db6188c8`, `2023`):** Missing `cluster_id/0` exclusive fence let a second cluster share an S3 data dir and GC the first cluster's SSTs.

---

## 3. The 5 Dominant Silent-Corruption / Wrong-Result Classes (`52` Bugs)

1. **Key Resurrection & Premature Tombstone Drops (`8+` bugs):** `#3405` (`Option<Bytes>` conflated key-not-found with a Delete tombstone, falling through to older SSTs!), `#14751` (off-by-one `levels.len() - 1` ran `gc_delete_keys` on penultimate level `L_{n-1}`), `#15232` (delete `epoch <= wm` vs put `epoch < wm` on spilled memtables), `#14233` (fast raw-block copy across deleted-key block boundary), `#7619`/`#8009` (Bloom filter miss skipped `SstableDeleteRangeIterator`), `#6724` (tombstone-only SST missing `table_id`), `#8929` (`ForwardMergeRangeIterator` discarded range tombstones on seek).
2. **LSM Non-Overlapping & L0 Epoch-Order Violations (`9` bugs, through `2026`):** `#25946` (`2026-06`, concurrent compactions inserted overlapping SSTs into non-overlapping levels without `InProgressCompactionView`), `#15659`, `#9600`, `#8876`, `#6364`, `#6195`, `#5905`, `#5381`, `#2226`.
3. **MVCC Epoch / TTL / Watermark Visibility Off-by-Ones (`10+` bugs, through `2026`):** `#28326` (`2026-12`, `BackwardUserIterator` checked `>` instead of `>= min_epoch`), `#24540` (`2026-01`, bad `MAX_EPOCH` TTL bound), `#21946` (`2025`, non-PK-prefix watermark applied as PK-prefix filter), `#14607` (`EpochWithGap` spill offset `0` skipped spilled keys in the same epoch), `#17744`, `#9309`, `#7295`, `#5207`, `#5065`, `#4996`.
4. **Iterator Seek, Multi-Table Blocks & SST-ID Collisions (`10+` bugs):** `#24416` (`2026-01`, missing `return Ok(())` after `rewind()` in `SharedBufferBatchIterator::seek`), `#18438` (`split_sst` reserved `N` IDs instead of `2N` → SST ID collisions), `#18235` (`debug_assert_eq!` let multi-table blocks slip into release builds), `#18347` (fast block-copy on split SSTs), `#17805` (unbounded `ChangeLogIterator`), `#6400` (raw prefix Bloom filter false negative), `#6658` (non-cancel-safe `OrderedMergeIteratorInner`), `#2245`/`#2237` (descending epoch binary-search comparator bugs).
5. **Local Cache & Recovery State Leaks (`3` bugs):** `#5039` (file cache `u32` offset overflow past `4 GiB` + race with hole-punching), `#3513` (recovery did not clear `shared_buffer`), `#24492` (`2026-01`, snapshot read matched uninitialized `HummockReadVersion`).

---

## 4. Five Design Lessons for Building a Custom Cloud-Native `StateBackend`

1. **Unify GC liveness under one single immutable pin-set query (under lock):** Every reader/backup/time-travel/changelog/in-flight-commit/trivial-move consumer must register into one unified root set checked under the version lock (`#1583`, `#4211`, `#16260`, `#18945`, `#20101`, `#20108`, `#24269`, `#27744`).
2. **Never use bare `JoinHandle<Result<T>>` / `try_join_all` without flattening inner `Result`s (`#[must_use]` + typed upload receipt):** Swallowed nested async upload errors caused 3 separate critical data-loss bugs across 3 years (`#5261`, `#12031`, `#17730`).
3. **Treat `Option<Value>` vs. `Tombstone` vs. `Absent` as a 3-state enum everywhere (`#3405`), and assert `output_ssts` / `splits` non-empty before dropping compaction inputs (`#2894`).**
4. **Promote critical storage invariants from `debug_assert!` to release `assert!`, widen all TTL/offset arithmetic to `u64` (`#9303`, `#5039`, `#18235`), and guard non-overlapping level writes with an in-progress key-range lock (`#25946`).**
5. **Write an exclusive cluster-ID fence object on bucket initialization (`#9642`)** so misconfigured staging/prod clusters cannot silently GC each other's shared object store.
