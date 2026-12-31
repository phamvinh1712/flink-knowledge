---
title: "Experiment: 20 Deterministic Rust Reproducers for SlateDB v0.18.1-SNAPSHOT (13 Bugs, 3 Hazards, 5 Adapter Rules)"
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
tags: [experiment, repro, slatedb, rust, data-loss, silent-corruption, ttl, compaction, gc, clone, flink-hardening]
---

# Experiment: 20 Deterministic Rust Reproducers for SlateDB (`v0.18.1-SNAPSHOT`)

Self-contained Rust integration test suite in `experiments/slatedb-hardening-repros/` executing directly against unmodified **`slatedb/slatedb` `v0.18.1-SNAPSHOT`** (`HEAD 5918e6f17bb`, `features = ["foyer", "compaction_filters", "wal_disable", "test-util"]`) using `InMemory` object stores, `MockSystemClock`, and fault-injecting `ObjectStore` wrappers.

## Environment & How to Run

- **Target SlateDB revision:** `slatedb/slatedb` `HEAD 5918e6f17bb` (`v0.18.1-SNAPSHOT`, read-only path dependency)
- **Toolchain:** Rust/Cargo offline build (`Cargo.lock` pinned to SlateDB's lockfile), macOS arm64
- **Command (`20 / 20` passing, `0` compiler warnings, `~0.43 s`):**
  ```bash
  cargo test --jobs 2 --offline --manifest-path experiments/slatedb-hardening-repros/Cargo.toml
  ```

## Verified Results (`2026-12-31`, `20 passed; 0 failed; 0.43s`)

Cross-checked against SlateDB's own doc comments and default configs (`config.rs`, `compaction_filter.rs`, `admin.rs`, `clock.rs`) and partitioned into **13 Genuine SlateDB Bugs**, **3 Caveated Hazards**, and **5 Non-Bugs / Documented-By-Design Adapter Checks**.

### A. 13 Genuine SlateDB `v0.18.1-SNAPSHOT` Engine Bugs (Ordered by Flink `StateBackend` Priority)

| Flink # | Test Function | Real-World Trigger Scenario | Verified Runtime Proof (`v0.18.1-SNAPSHOT`) | SlateDB Source |
| :---: | :--- | :--- | :--- | :--- |
| **1** | `repro_12_delete_db_wipes_parent_ssts_and_destroys_live_clones` | Job scales up (`4 → 8` shallow clones), then a cleanup job deletes the old 4-subtask S3 directories while the live 8-subtask job is running. | `delete_db(true)` wiped `/parent/compacted/*.sst`; subsequent `clone.get(b"k_shared")` permanently failed (`ObjectNotFound`). | `admin.rs:646-710` |
| **2** | `repro_7_ttl_compaction_mutates_live_pinned_snapshot` | Job using native TTL runs a multi-minute checkpoint/savepoint while records cross expiry during compaction. | `RetentionIterator::apply_expiry` ran before `retention_min_seq`, mutating live `DbSnapshot` from `Some("ALIVE_AT_SNAPSHOT")` to `None`. | `retention_iterator.rs:70-85` |
| **3** | `repro_6_read_path_ignores_ttl_and_merge_resurrects_expired_base` *(Part B)* | `ListState` buffer expires before compaction runs; appending a new event merges dead expired elements back in until compaction mutates the list. *(Part A plain read-path expiry is documented best-effort in `config.rs:651`, contradicting `reader.rs:212`.)* | `MergeOperator` returned `"EXPIRED_BASE+LIVE"` (poisoned `expire_ts`), then silently mutated to `"+LIVE"` after compaction. | `reader.rs:212,314`, `db_iter.rs` |
| **4** | `repro_9_gc_dry_run_still_deletes_checkpoints_and_advances_boundary` | On-call SRE runs S3 GC in "dry-run" preview mode on production to estimate reclaimable space. | With `dry_run: true` on all tasks, still permanently deleted expired checkpoints and irreversibly created/advanced `/gc/manifest.boundary`. | `garbage_collector/mod.rs`, `manifest_gc.rs` |
| **5** | `repro_5_shared_prefix_overwrite_and_empty_compactions_disables_gc` *(Part B)* | Quiet/low-traffic subtask flushes L0 SSTs but never triggers its first compaction. | Empty `.compactions` returned `UNIX_EPOCH` in `compaction_low_watermark_dt()`, disabling compacted SST GC forever. | `compacted_gc.rs:99-108` |
| **6** | `repro_14_delete_db_does_not_fence_active_writer` | Operator cancels a job and wipes its S3 state directory while a slow/partitioned zombie TaskManager is still shutting down. | Live `Db` stayed unfenced, accepted `put(b"k_zombie", ...)`, and flushed orphaned objects back into the deleted prefix. | `admin.rs:646-710` |
| **7** | `repro_18_admin_compactor_silently_strips_custom_and_prefix_filters` | Team enables prefix bloom filters for fast `MapState` lookups and runs a standalone remote compactor service. | L0 SST probed custom filter (`decode >= 1, probe >= 1`); compacted `SR 0` had `decode == 0, probe == 0`. | `admin.rs:433-495`, `db/builder.rs:1381-1391` |
| **8** | `repro_19_warm_sst_skips_additional_views_of_split_sst` | Autoscaler scales up for peak traffic, scales back down at night (union DB), and pre-warms local cache on restore. | First view hit cache (`0` S3 reads) while reading `m_09` on the second view of the same physical SST missed cache (`>0` S3 reads). | `db_cache_manager.rs:19-62` |
| **9** | `repro_15_empty_range_scan_panics_process` | Edge-case range query (empty time window or `0xFF` key-group boundary where start ≥ end) hits `scan()`. | All 3 calls panicked the task (`"Range must be non-empty"`), aborting the entire TM JVM across all slots. | `bytes_range.rs:146-149` |
| **10** | `repro_11_zero_bits_per_key_bloom_filter_panics_flush_and_kills_db` | User sets `BloomFilterPolicy::new(0)` trying to disable bloom filters to save RAM; job runs until first flush. | Panicked `l0_sst_close` with divide-by-zero (`% filter_bits` at `filter.rs:214`), killing `Db` (`Closed(Panic)`) and losing buffered writes. | `filter_policy.rs:254`, `filter.rs:214` |
| **11** | `repro_16_ttl_overflow_panics_writer_and_kills_db` | Flink job passes `Long.MAX_VALUE` as a "never expire" sentinel TTL on a write. | Raw `+` overflow panicked `writer` (`config.rs:601`, `attempt to add with overflow`) and permanently killed `Db`. | `config.rs:597-609, 634-644` |
| **12** | `repro_17_admin_list_compactions_crashes_on_concurrent_gc` | Monitoring dashboard or ops script scrapes compaction history while background GC deletes an old compaction log file. | `Admin::list_compactions(..)` crashed with unhandled `NotFound` (missing `try_read_compactions` tolerance from `list_manifests`). | `admin.rs:254-272` |
| **13** | `repro_20_union_wipes_sequence_tracker_and_delete_checkpoint_churns_manifests` | (A) Operator queries point-in-time recovery timestamps after autoscaler scale-down; (B) JM retry loop deletes an already-deleted checkpoint. | (A) `get_timestamp_for_sequence(1, false)` dropped from `Some` to `None`; (B) 3 no-op calls wrote 3 new manifest versions (`id + 3`). | `manifest/mod.rs:1532-1565`, `admin.rs:607-625` |

### B. 3 Caveated Hazards (Real Only Under Narrower Skew Thresholds or Caller Misuse)

| Test Function | Exact Scope & Caveat | Verified Runtime Behavior |
| :--- | :--- | :--- |
| `repro_8_failover_clock_lag_opens_db_then_fatally_kills_writer` | **Not triggered by `-5 ms` on a real clock:** `MonotonicClock::now` absorbs up to **10 s** of lag (`clock.rs:58-66`). Real bugs: (1) `clock.rs:64` uses raw `tokio::time::sleep` instead of `SystemClock::sleep` (causing the `-5 ms` `MockSystemClock` failure), and (2) lag **> 10 s** passes `Db::open()` then kills `Db` on first `put()`. | `Db::open()` succeeded, then first `put()` hit `InvalidClockTick` and permanently closed `Db`. |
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
