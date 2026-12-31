---
title: "Experiment: 30 Deterministic Rust Reproducers for SlateDB v0.18.1-SNAPSHOT (23 Bugs, 3 Hazards, 5 Adapter Rules)"
category: experiment
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-31
sources:
  - sources/slatedb-flink-hardening-roadmap.md
  - sources/slatedb-dataloss-audit.md
  - sources/slatedb-gc-and-compactor-audit.md
related:
  - topics/streaming-state-dataloss-playbook.md
  - topics/flink-statebackend-engine-comparison.md
  - OPEN_QUESTIONS.md
tags: [experiment, repro, slatedb, rust, data-loss, silent-corruption, deadlock, ttl, compaction, gc, clone, merge-operator, flink-hardening]
---

# Experiment: 30 Deterministic Rust Reproducers for SlateDB (`v0.18.1-SNAPSHOT`)

Self-contained Rust integration test suite in `experiments/slatedb-hardening-repros/` executing directly against unmodified **`slatedb/slatedb` `v0.18.1-SNAPSHOT`** (`HEAD 5918e6f17bb`, `features = ["foyer", "compaction_filters", "wal_disable", "test-util"]`) using `InMemory` object stores, `MockSystemClock`, and fault-injecting `ObjectStore` wrappers.

## Environment & How to Run

- **Target SlateDB revision:** `slatedb/slatedb` `HEAD 5918e6f17bb` (`v0.18.1-SNAPSHOT`, read-only path dependency)
- **Toolchain:** Rust/Cargo offline build (`Cargo.lock` pinned to SlateDB's lockfile), macOS arm64
- **Command (`30 / 30` passing, `0` compiler warnings, `~0.61 s`):**
  ```bash
  cargo test --jobs 2 --offline --manifest-path experiments/slatedb-hardening-repros/Cargo.toml
  ```

## Verified Results (`2026-12-31`, `30 passed; 0 failed; 0.61s`)

Cross-checked against SlateDB's own doc comments and default configs (`config.rs`, `compaction_filter.rs`, `admin.rs`, `clock.rs`) and partitioned into **23 Genuine SlateDB Bugs**, **3 Caveated Hazards**, and **5 Non-Bugs / Documented-By-Design Adapter Checks**.

### A. 23 Genuine SlateDB `v0.18.1-SNAPSHOT` Engine Bugs (Ordered by Flink `StateBackend` Priority)

| Flink # | Test Function | Real-World Trigger Scenario | Verified Runtime Proof (`v0.18.1-SNAPSHOT`) | SlateDB Source |
| :---: | :--- | :--- | :--- | :--- |
| **1** | `repro_21_merge_operator_seek_drops_buffered_key_and_corrupts_value` | Scan reads a `ListState` merge-only key and calls `seek()` to jump to the next key/prefix. | (A) `k2` vanished completely (`next()` returned `k3`); (B) `k2`'s newest merge `"delta"` dropped (`next()` returned `"base"` instead of `"basedelta"`). | `merge_operator.rs:387-390` |
| **2** | `repro_23_concurrent_overlapping_compactions_erase_sr_and_rollback_state` | External rescale/maintenance compaction runs concurrently with background compaction on overlapping sorted runs. | Concurrent `J1: [SR(3), SR(2)] -> SR(2)` and `J2: [SR(2), SR(1)] -> SR(1)` both committed; `only_in_sr3` vanished (`None`) and `k` rolled back from `"v3"` to `"v2"`. | `compactor.rs:1326-1340`, `size_tiered_compaction.rs:274-328` |
| **3** | `repro_12_delete_db_wipes_parent_ssts_and_destroys_live_clones` | Job scales up (`4 → 8` shallow clones), then a cleanup job deletes the old 4-subtask S3 directories while the live 8-subtask job is running. | `delete_db(true)` wiped `/parent/compacted/*.sst`; subsequent `clone.get(b"k_shared")` permanently failed (`ObjectNotFound`). | `admin.rs:646-710` |
| **4** | `repro_22_disjoint_projection_range_silently_clones_entire_source_db` | Flink rescale narrows a source subtask's range against a target subtask's disjoint range. | Intersecting `[a..m)` with `[n..z)` collapsed to `global_range: None` (`is_noop() == true`), silently cloning `a1` and `z9` (outside both ranges!). | `clone.rs:319-335` |
| **5** | `repro_25_db_open_silently_opens_uninitialized_clone_and_breaks_checkpoints` | Rescale clone crashes mid-way before pinning parent SSTs or copying WAL; TM calls `Db::open()`. | `DbReader` rejected the uninitialized clone, yet `Db::open()` succeeded silently: `k_wal` returned `None` and `create_checkpoint()` failed permanently (`InvalidDBState`). | `db/builder.rs:585-675` |
| **6** | `repro_26_wal_disabled_upload_retry_deadlocks_close_after_fencing_and_ignores_max_retries` | During an S3 hiccup with `wal_enabled: false`, Flink fails over to TM-2 (fencing TM-1) and cancels TM-1's task. | `db1.close_with_options(flush_type: None)` deadlocked past timeout after fencing while uploader ignored `object_store_max_retries: Some(1)`. | `memtable_flusher/uploader.rs:212-235` |
| **7** | `repro_28_l0_ulid_cutoff_fatally_kills_db_on_mild_2s_ntp_skew` | TM-A writes, flushes 5 s later at checkpoint, then fails over to TM-B whose real clock is 2 s behind TM-A (inside 10 s tolerance). | `db_b` opened at `103 s` (`>= last_l0_clock_tick = 100 s`), `put()` succeeded, then `flush(MemTable)` hit `l0_ulid_cutoff` (`InvalidClockTick` vs `105 s`) and closed `db_b`. | `manifest/invariants.rs:58-87`, `tracker.rs:429` |
| **8** | `repro_7_ttl_compaction_mutates_live_pinned_snapshot` | Job using native TTL runs a multi-minute checkpoint/savepoint while records cross expiry during compaction. | `RetentionIterator::apply_expiry` ran before `retention_min_seq`, mutating live `DbSnapshot` from `Some("ALIVE_AT_SNAPSHOT")` to `None`. | `retention_iterator.rs:70-85` |
| **9** | `repro_6_read_path_ignores_ttl_and_merge_resurrects_expired_base` *(Part B)* | `ListState` buffer expires before compaction runs; appending a new event merges dead expired elements back in until compaction mutates the list. | `MergeOperator` returned `"EXPIRED_BASE+LIVE"` (poisoned `expire_ts`), then silently mutated to `"+LIVE"` after compaction. | `reader.rs:212,314`, `db_iter.rs` |
| **10** | `repro_27_valid_settings_with_manual_flush_deadlocks_put_on_backpressure` | WAL-enabled job with manual checkpoint-aligned flushing (`flush_interval: None`) and `max_unflushed_bytes = 1.5× l0_sst_size_bytes`. | Valid `Settings` (`64 KiB` / `96 KiB`, passes `Settings::validate()`) double-counted memtable + WAL bytes and permanently deadlocked `db.put()`. | `db.rs:288-395`, `config.rs:943-949` |
| **11** | `repro_9_gc_dry_run_still_deletes_checkpoints_and_advances_boundary` | On-call SRE runs S3 GC in "dry-run" preview mode on production to estimate reclaimable space. | With `dry_run: true` on all tasks, still permanently deleted expired checkpoints and irreversibly created/advanced `/gc/manifest.boundary`. | `garbage_collector/mod.rs`, `manifest_gc.rs` |
| **12** | `repro_29_union_clone_retry_bricks_and_excluded_start_bound_panics` | (A) Multi-hop rescale `parent → (c0, c1) → union` retries; (B) exclusive start bound on rescale projection. | (A) Second idempotent union call failed permanently (`external_dbs` omitted children without local SSTs); (B) `Bound::Excluded` start panicked `SsTableView::new_projected`. | `manifest/mod.rs:1419-1429`, `db_state.rs:124-127` |
| **13** | `repro_5_shared_prefix_overwrite_and_empty_compactions_disables_gc` *(Part B)* | Quiet/low-traffic subtask flushes L0 SSTs but never triggers its first compaction. | Empty `.compactions` returned `UNIX_EPOCH` in `compaction_low_watermark_dt()`, disabling compacted SST GC forever. | `compacted_gc.rs:99-108` |
| **14** | `repro_14_delete_db_does_not_fence_active_writer` | Operator cancels a job and wipes its S3 state directory while a slow/partitioned zombie TaskManager is still shutting down. | Live `Db` stayed unfenced, accepted `put(b"k_zombie", ...)`, and flushed orphaned objects back into the deleted prefix. | `admin.rs:646-710` |
| **15** | `repro_30_stale_manifest_after_checkpoint_and_backward_seek_skips_keys` | (A) Flink reads `db.manifest()` right after `create_checkpoint()`; (B) iterator wrapper re-seeks backwards. | (A) `db.manifest().id() < cp.manifest_id` and `checkpoints()` lacked `cp.id`; (B) `seek(b"d")` then `seek(b"b")` returned `Ok(())` and skipped `b` and `c`. | `manifest_writer.rs:769-828`, `db_iter.rs:407-436` |
| **16** | `repro_24_sorted_run_seek_reads_every_skipped_sst_from_object_store` | Seeking an iterator across a large compacted `SortedRun` (100+ SSTs) to reach a `MapState` prefix or `Timer` timestamp. | Seeking across `SR(0)` (`>= 8` SSTs) issued `>= num_ssts` S3 GETs (reading index + block 0 of every skipped SST) instead of `O(1)`. | `sorted_run_iterator.rs:382-399` |
| **17** | `repro_18_admin_compactor_silently_strips_custom_and_prefix_filters` | Team enables prefix bloom filters for fast `MapState` lookups and runs a standalone remote compactor service. | L0 SST probed custom filter (`decode >= 1, probe >= 1`); compacted `SR 0` had `decode == 0, probe == 0`. | `admin.rs:433-495`, `db/builder.rs:1381-1391` |
| **18** | `repro_19_warm_sst_skips_additional_views_of_split_sst` | Autoscaler scales up for peak traffic, scales back down at night (union DB), and pre-warms local cache on restore. | First view hit cache (`0` S3 reads) while reading `m_09` on the second view of the same physical SST missed cache (`>0` S3 reads). | `db_cache_manager.rs:19-62` |
| **19** | `repro_15_empty_range_scan_panics_process` | Edge-case range query (empty time window or `0xFF` key-group boundary where start ≥ end) hits `scan()`. | All 3 calls panicked the task (`"Range must be non-empty"`), aborting the entire TM JVM across all slots. | `bytes_range.rs:146-149` |
| **20** | `repro_11_zero_bits_per_key_bloom_filter_panics_flush_and_kills_db` | User sets `BloomFilterPolicy::new(0)` trying to disable bloom filters to save RAM; job runs until first flush. | Panicked `l0_sst_close` with divide-by-zero (`% filter_bits` at `filter.rs:214`), killing `Db` (`Closed(Panic)`) and losing buffered writes. | `filter_policy.rs:254`, `filter.rs:214` |
| **21** | `repro_16_ttl_overflow_panics_writer_and_kills_db` | Flink job passes `Long.MAX_VALUE` as a "never expire" sentinel TTL on a write. | Raw `+` overflow panicked `writer` (`config.rs:601`, `attempt to add with overflow`) and permanently killed `Db`. | `config.rs:597-609, 634-644` |
| **22** | `repro_17_admin_list_compactions_crashes_on_concurrent_gc` | Monitoring dashboard or ops script scrapes compaction history while background GC deletes an old compaction log file. | `Admin::list_compactions(..)` crashed with unhandled `NotFound` (missing `try_read_compactions` tolerance from `list_manifests`). | `admin.rs:254-272` |
| **23** | `repro_20_union_wipes_sequence_tracker_and_delete_checkpoint_churns_manifests` | (A) Operator queries point-in-time recovery timestamps after autoscaler scale-down; (B) JM retry loop deletes an already-deleted checkpoint. | (A) `get_timestamp_for_sequence(1, false)` dropped from `Some` to `None`; (B) 3 no-op calls wrote 3 new manifest versions (`id + 3`). | `manifest/mod.rs:1532-1565`, `admin.rs:607-625` |

### B. 3 Caveated Hazards (Real Only Under Narrower Skew Thresholds or Caller Misuse)

| Test Function | Exact Scope & Caveat | Verified Runtime Behavior |
| :--- | :--- | :--- |
| `repro_8_failover_clock_lag_opens_db_then_fatally_kills_writer` | **Not triggered by `-5 ms` on a real clock:** `MonotonicClock::now` absorbs up to **10 s** of lag (`clock.rs:58-66`). Real bugs: (1) `clock.rs:64` uses raw `tokio::time::sleep` instead of `SystemClock::sleep`, and (2) lag **> 10 s** passes `Db::open()` then kills `Db` on first `put()`. *(See `repro_28` for real-clock 2 s skew failures.)* | `Db::open()` succeeded, then first `put()` hit `InvalidClockTick` and permanently closed `Db`. |
| `repro_1_clock_skew_gc_deletes_inflight_sst_and_crashes_worker` | Under default `compacted_options.min_age = 5 min`, requires **> 5 min** skew for GC deletion and **> 10 s** skew to crash the worker (not `20 s`). RFC-0029 `sorted_run_ulid_cutoff` prevents silent manifest corruption on `v0.18.1` (unlike `v0.14.1` in `flink-slatedb-poc`). | With skewed worker clock behind GC `min_age`, GC deleted in-flight SST (`4 → 3`) and `CompactionWorker::run()` crashed with `InvalidClockTick`. |
| `repro_3_shared_foyer_cache_duplicate_scope_id_serves_wrong_db_data` | Caller-triggered API footgun (caller passed duplicate `db_cache_id = 0`, matching `db_cache/mod.rs:176` docs; trivially avoided in a Flink adapter with atomic IDs). | `db_b.get()` silently returned `"SECRET_FROM_DB_A"` from shared cache. |

### C. 5 Non-Bugs / Documented-By-Design Flink Adapter Checks

| Test Function | Why It Is NOT a SlateDB Bug | Flink Adapter Rule |
| :--- | :--- | :--- |
| `repro_2_autonomous_gc_expires_checkpoint_and_breaks_restore` | `CheckpointOptions::default().lifetime` is **`None` (never expires)** (`config.rs:682-686`); GC only expires checkpoints when caller sets a finite TTL. | Keep `lifetime: None`, delete only from JM `discardState()`, and raise `CompactorOptions::checkpoint_lifetime` (default `15 min`) above max savepoint duration. |
| `repro_4_compaction_filter_corrupts_snapshot_and_resurrects_shadowed_key` | `compaction_filter.rs:7-10, 85-98` explicitly warns about snapshots and supplies `is_dest_last_run` + `retention_min_seq` to filter authors. | Flink's `CompactionFilter` must guard `retention_min_seq` and return `Modify(Tombstone)` when `!is_dest_last_run`. |
| `repro_13_trivial_move_bypasses_compaction_filter_and_ttl_expiry` | `enable_trivial_move` defaults to **`false`** (`config.rs:1337`), and `config.rs:1244-1251` explicitly warns it skips tombstones, compaction filters, and merges. | Keep `enable_trivial_move: false` when TTL or compaction filters are enabled. |
| `repro_10_detached_checkpoint_silently_omits_durable_wal_writes` | `admin.rs:519-526` explicitly documents it pins the active manifest without flushing memtables/WALs. | Run Flink with `wal_enabled: false` and use `Db::create_checkpoint` after L0 flush. |
| `repro_5_shared_prefix_overwrite_and_empty_compactions_disables_gc` *(Part A)* | Writer fencing on the same S3 path via `writer_epoch` is intentional failover behavior. | Scope every Flink job's S3 prefix by unique `job_id`. |

## Reproducer Source Files

- `experiments/slatedb-hardening-repros/Cargo.toml`
- `experiments/slatedb-hardening-repros/Cargo.lock`
- `experiments/slatedb-hardening-repros/tests/flink_hardening_repros.rs`
