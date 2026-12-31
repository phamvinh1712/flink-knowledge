---
title: "Experiment: 20 Deterministic Rust Reproducers for Live SlateDB v0.18.1-SNAPSHOT Bugs"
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

Self-contained Rust integration test suite in `experiments/slatedb-hardening-repros/` executing directly against unmodified **`slatedb/slatedb` `v0.18.1-SNAPSHOT`** (`HEAD 5918e6f17bb`, `features = ["foyer", "compaction_filters", "wal_disable", "test-util"]`) using deterministic `InMemory` object stores, `MockSystemClock`, and fault-injecting `ObjectStore` wrappers (modeled on regression harnesses from RocksDB, ForStDB, RisingWave Hummock, and Cobble).

## Environment & How to Run

- **Target SlateDB revision:** `slatedb/slatedb` `HEAD 5918e6f17bb` (`v0.18.1-SNAPSHOT`, read-only path dependency)
- **Toolchain:** Rust/Cargo offline build (`Cargo.lock` pinned to SlateDB's lockfile), macOS arm64
- **Command (`20 / 20` passing, `0` compiler warnings, `~0.43 s`):**
  ```bash
  cargo test --jobs 2 --offline --manifest-path experiments/slatedb-hardening-repros/Cargo.toml
  ```

## Verified Results (`2026-12-31`, `20 passed; 0 failed; 0.43s`)

Ranked across 4 priority tiers by **(data-loss / silent-corruption severity) × (ease of fix)**, with an explicit **Flink `StateBackend` Rank (`Flink #1–#20`)** showing how priorities shift under Flink's architecture (multi-slot shared `FoyerCache`, JM `SharedStateRegistry` ownership, K8s TM NTP skew on failover, projected-clone rescaling, and `wal_enabled: false` default — note `repro_10` jumps from `Flink #15` to **`Flink #1`** if WAL is enabled).

### Tier 1 — P0: Critical Data Loss & Snapshot Corruption (~35 min total fix effort)

| Gen Rank | Flink Rank | Test Function | Severity | Fix Effort | Verified Runtime Proof (`v0.18.1-SNAPSHOT`) | SlateDB Source |
| :---: | :---: | :--- | :--- | :--- | :--- | :--- |
| **1** | **#3** | `repro_12_delete_db_wipes_parent_ssts_and_destroys_live_clones` | **CRITICAL** | ~6 lines (5 min) | `parent_admin.delete_db(true)` succeeded despite an active clone checkpoint pinned in parent manifest, wiping `/parent/compacted/*.sst`; subsequent `clone.get(b"k_shared")` permanently failed with `ObjectNotFound`. | `admin.rs:646-710` |
| **2** | **#11** | `repro_9_gc_dry_run_still_deletes_checkpoints_and_advances_boundary` | **CRITICAL** | ~5 lines (5 min) | With `dry_run: true` on every GC task, `run_gc_once()` still permanently deleted expired checkpoints via `remove_expired_checkpoints()` and irreversibly created/advanced `/gc/manifest.boundary`. | `garbage_collector/mod.rs`, `manifest_gc.rs` |
| **3** | **#15** *(**#1** if WAL on)* | `repro_10_detached_checkpoint_silently_omits_durable_wal_writes` | **CRITICAL** | ~15 lines (15 min) | On default `wal_enabled: true`, `Admin::create_detached_checkpoint()` copied stale `next_wal_sst_id = 1` without advancing past flushed WAL #1; `DbReaderMode::Checkpoint(cp.id)` silently returned `None` for already-durable `k_durable`. | `manifest/store.rs:206`, `db_reader.rs:88` |
| **4** | **#4** | `repro_4_compaction_filter_corrupts_snapshot_and_resurrects_shadowed_key` | **CRITICAL** | ~12 lines (10 min) | `CompactionFilterIterator` ignored `retention_min_seq` and dropped instead of writing a Tombstone when `!is_dest_last_run`: live pinned `DbSnapshot` mutated from `"NEW_VALUE"` to `"OLD_SHADOWED_VALUE"`, resurrecting a deeper `SR 0` value. | `compaction_filter_iterator.rs` |
| **5** | **#6** | `repro_7_ttl_compaction_mutates_live_pinned_snapshot` | **CRITICAL** | ~3 lines (3 min) | `RetentionIterator::apply_expiry` ran before checking `retention_min_seq`, mutating a live pinned `DbSnapshot` from `Some("ALIVE_AT_SNAPSHOT")` to `None`. | `retention_iterator.rs` |

### Tier 2 — P1: Silent Read/TTL Corruption & Fatal Panics (~30 min total fix effort)

| Gen Rank | Flink Rank | Test Function | Severity | Fix Effort | Verified Runtime Proof (`v0.18.1-SNAPSHOT`) | SlateDB Source |
| :---: | :---: | :--- | :--- | :--- | :--- | :--- |
| **6** | **#7** | `repro_6_read_path_ignores_ttl_and_merge_resurrects_expired_base` | **HIGH** | ~15 lines (15 min) | `Reader` & `DbIterator` never checked `expire_ts` (10-hour-expired keys returned by `get()` & `scan()`); `MergeOperator` resurrected expired base into live `NoExpiry` merge (`"EXPIRED_BASE+LIVE"` + poisoned `expire_ts`), then silently mutated to `"+LIVE"` after compaction. | `reader.rs:212,314`, `db_iter.rs` |
| **7** | **#9** | `repro_13_trivial_move_bypasses_compaction_filter_and_ttl_expiry` | **HIGH** | ~3 lines (5 min) | Default `enable_trivial_move: true` moved L0 SST straight into bottommost `SR 0` with `filter_calls == 0`; both `pii_ssn` (dropped by `CompactionFilter`) and 1-hour-expired `ttl_expired` survived in `SR 0`. | `compactor.rs:1512-1525` |
| **8** | **#17** | `repro_11_zero_bits_per_key_bloom_filter_panics_flush_and_kills_db` | **HIGH** | ~2 lines (2 min) | `BloomFilterPolicy::new(0)` passed `Db::builder().build()`, accepted 10 puts, then panicked `l0_sst_close` on first L0 flush with divide-by-zero (`% filter_bits` at `filter.rs:214`), permanently killing `Db` (`Closed(Panic)`) and losing all buffered writes. | `filter_policy.rs:254`, `filter.rs:214` |
| **9** | **#18** | `repro_16_ttl_overflow_panics_writer_and_kills_db` | **HIGH** | 1 line (1 min) | `PutOptions::checked_expire_ts` used raw `now_millis + (ttl_millis as i64)` instead of `checked_add`; `Ttl::ExpireAfterMillis(i64::MAX as u64)` panicked the `writer` task (`config.rs:601`, `attempt to add with overflow`) and permanently killed `Db`. | `config.rs:597-609` |
| **10** | **#1** | `repro_2_autonomous_gc_expires_checkpoint_and_breaks_restore` | **HIGH** | ~8 lines (8 min) | `GarbageCollector::run_gc_once()` unconditionally expired Flink checkpoints with no opt-out flag; restoring via `DbReaderMode::Checkpoint(cp1.id)` failed permanently. | `garbage_collector/mod.rs` |

### Tier 3 — P2: Cross-DB Poisoning, Split-Brain & Process/Failover Crashes (~55 min total fix effort)

| Gen Rank | Flink Rank | Test Function | Severity | Fix Effort | Verified Runtime Proof (`v0.18.1-SNAPSHOT`) | SlateDB Source |
| :---: | :---: | :--- | :--- | :--- | :--- | :--- |
| **11** | **#2** | `repro_3_shared_foyer_cache_duplicate_scope_id_serves_wrong_db_data` | **CRITICAL** *(config-triggered)* | ~10 lines (10 min) | Two DBs sharing one `FoyerCache` with caller-supplied `db_cache_id = 0` (the value in SlateDB's own docs) silently poisoned each other (`db_b.get()` returned `"SECRET_FROM_DB_A"`). | `db/builder.rs`, `db_cache/mod.rs` |
| **12** | **#12** | `repro_14_delete_db_does_not_fence_active_writer` | **HIGH** | ~5 lines (10 min) | `Admin::delete_db(true)` deleted manifests/SSTs without fencing `writer_epoch`; live `Db` stayed unfenced, accepted `put(b"k_zombie", ...)`, and flushed orphaned objects back into the deleted prefix. | `admin.rs:646-710` |
| **13** | **#16** | `repro_15_empty_range_scan_panics_process` | **HIGH** | ~6 lines (10 min) | `db.scan(b"k"..b"k")`, `db.scan(b"z"..b"a")`, and `snapshot.scan(b"k"..b"k")` all panicked the task (`"Range must be non-empty"`) instead of returning an empty iterator or `Err(Invalid)`. | `bytes_range.rs:146-149` |
| **14** | **#5** | `repro_8_failover_clock_lag_opens_db_then_fatally_kills_writer` | **HIGH** | ~10 lines (15 min) | `Db::open()` succeeded despite `-5 ms` clock lag behind `last_l0_clock_tick`; first `db.put()` hit `InvalidClockTick` and permanently closed `Db` (breaking subsequent `db.get()`), while `MonotonicClock` sleeps via raw `tokio::time::sleep`. | `clock.rs:58`, `db.rs` |
| **15** | **#8** | `repro_1_clock_skew_gc_deletes_inflight_sst_and_crashes_worker` | **HIGH** *(CRITICAL on ≤v0.14.1)* | ~8 lines (10 min) | 20 s NTP lag let `CompactedGcTask` delete the worker's in-flight output SST (`4 → 3`) and fatally crashed `CompactionWorker::run()` (`InvalidClockTick`). RFC-0029 `sorted_run_ulid_cutoff` prevented silent manifest corruption on `v0.18.1` (unlike pre-RFC-0029 `v0.14.1` in `flink-slatedb-poc`). | `compacted_gc.rs`, `compaction_worker.rs` |

### Tier 4 — P3: Operational & Scale Hygiene (~55 min total fix effort)

| Gen Rank | Flink Rank | Test Function | Severity | Fix Effort | Verified Runtime Proof (`v0.18.1-SNAPSHOT`) | SlateDB Source |
| :---: | :---: | :--- | :--- | :--- | :--- | :--- |
| **16** | **#10** | `repro_5_shared_prefix_overwrite_and_empty_compactions_disables_gc` | **HIGH / MED** | ~15 lines (15 min) | (A) No `cluster_id`/`job_id` prefix fence let Job 2 silently fence & overwrite Job 1; (B) empty `.compactions` store returned `UNIX_EPOCH` in `compaction_low_watermark_dt()`, permanently disabling compacted SST GC. | `compacted_gc.rs:99-108` |
| **17** | **#19** | `repro_17_admin_list_compactions_crashes_on_concurrent_gc` | **MED-HIGH** | ~6 lines (5 min) | Deleting `00000000000000000001.compactions` between `list_compactions` and `read_compactions` crashed `Admin::list_compactions(..)` with unhandled `NotFound` (missing `try_read_compactions` tolerance applied to `list_manifests` at `admin.rs:124-142`). | `admin.rs:254-272` |
| **18** | **#13** | `repro_18_admin_compactor_silently_strips_custom_and_prefix_filters` | **MED-HIGH** | ~10 lines (15 min) | `AdminBuilder` omits `with_filter_policies`; L0 SST probed custom filter (`decode >= 1, probe >= 1`), but after `Admin::run_compactor_with_options`, compacted `SR 0` had `decode == 0, probe == 0`. | `admin.rs:433-495`, `db/builder.rs:1381-1391` |
| **19** | **#14** | `repro_19_warm_sst_skips_additional_views_of_split_sst` | **MEDIUM** | ~8 lines (10 min) | On a scale-up→scale-down union DB holding 2 disjoint views (`[a..b)`, `[m..n)`) of 1 physical `parent_sst_id`, `warm_sst` warmed only the first view (`0` S3 reads) while reading `m_09` on the second view missed cache (`>0` S3 reads). | `db_cache_manager.rs:19-62` |
| **20** | **#20** | `repro_20_union_wipes_sequence_tracker_and_delete_checkpoint_churns_manifests` | **MEDIUM** | ~5 lines (10 min) | (A) `Manifest::cloned_from_union` wiped `SequenceTracker` (`get_timestamp_for_sequence(1, false)` dropped from `Some` to `None`); (B) 3 no-op `Admin::delete_checkpoint(missing_id)` calls wrote 3 unnecessary new manifest versions (`id + 3`). | `manifest/mod.rs:1532-1565`, `admin.rs:607-625` |

## Reproducer Source Files

- `experiments/slatedb-hardening-repros/Cargo.toml`
- `experiments/slatedb-hardening-repros/Cargo.lock`
- `experiments/slatedb-hardening-repros/tests/flink_hardening_repros.rs`
