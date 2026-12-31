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

| Gen Rank | Flink Rank | Test Function | Real-World Trigger Scenario | Verified Runtime Proof (`v0.18.1-SNAPSHOT`) | SlateDB Source |
| :---: | :---: | :--- | :--- | :--- | :--- |
| **1** | **#3** | `repro_12_delete_db_wipes_parent_ssts_and_destroys_live_clones` | Job scales up (`4 → 8` shallow clones), then a cleanup job deletes the old 4-subtask S3 directories while the scaled job is live. | `delete_db(true)` wiped `/parent/compacted/*.sst`; subsequent `clone.get(b"k_shared")` permanently failed (`ObjectNotFound`). | `admin.rs:646-710` |
| **2** | **#11** | `repro_9_gc_dry_run_still_deletes_checkpoints_and_advances_boundary` | On-call SRE runs S3 GC in "dry-run" preview mode on production to estimate reclaimable space. | Still permanently deleted expired checkpoints via `remove_expired_checkpoints()` and irreversibly created/advanced `/gc/manifest.boundary`. | `garbage_collector/mod.rs`, `manifest_gc.rs` |
| **3** | **#15** *(**#1** if WAL on)* | `repro_10_detached_checkpoint_silently_omits_durable_wal_writes` | WAL-enabled deployment takes an external/admin checkpoint before memtables flush to L0, then restores from it. | Copied stale `next_wal_sst_id = 1`; `DbReaderMode::Checkpoint(cp.id)` silently returned `None` for already-durable `k_durable`. | `manifest/store.rs:206`, `db_reader.rs:88` |
| **4** | **#4** | `repro_4_compaction_filter_corrupts_snapshot_and_resurrects_shadowed_key` | Job with State TTL takes a checkpoint/savepoint while background compaction drops expired keys (or compacts non-bottommost levels). | Live pinned `DbSnapshot` mutated from `"NEW_VALUE"` to `"OLD_SHADOWED_VALUE"`, resurrecting a deeper `SR 0` value. | `compaction_filter_iterator.rs` |
| **5** | **#6** | `repro_7_ttl_compaction_mutates_live_pinned_snapshot` | Job using native TTL runs a multi-minute checkpoint/savepoint while keys cross their expiration time during compaction. | `RetentionIterator::apply_expiry` ran before `retention_min_seq`, mutating live `DbSnapshot` from `Some("ALIVE_AT_SNAPSHOT")` to `None`. | `retention_iterator.rs` |

### Tier 2 — P1: Silent Read/TTL Corruption & Fatal Panics (~30 min total fix effort)

| Gen Rank | Flink Rank | Test Function | Real-World Trigger Scenario | Verified Runtime Proof (`v0.18.1-SNAPSHOT`) | SlateDB Source |
| :---: | :---: | :--- | :--- | :--- | :--- |
| **6** | **#7** | `repro_6_read_path_ignores_ttl_and_merge_resurrects_expired_base` | User sessions or `ListState` buffers expire before compaction runs; live traffic reads them or appends new events to an expired list. | 10-hour-expired keys returned by `get()` & `scan()`; `MergeOperator` returned `"EXPIRED_BASE+LIVE"` (poisoned `expire_ts`), then mutated to `"+LIVE"` after compaction. | `reader.rs:212,314`, `db_iter.rs` |
| **7** | **#9** | `repro_13_trivial_move_bypasses_compaction_filter_and_ttl_expiry` | Job writes disjoint key partitions (or resumes after rescale) and relies on compaction to purge expired/PII records. | Moved L0 SST straight into bottommost `SR 0` with `filter_calls == 0`; both `pii_ssn` and 1-hour-expired `ttl_expired` survived. | `compactor.rs:1512-1525` |
| **8** | **#17** | `repro_11_zero_bits_per_key_bloom_filter_panics_flush_and_kills_db` | User sets bloom filter `bits_per_key = 0` to disable bloom filters and save RAM; job runs until its first flush. | Panicked `l0_sst_close` with divide-by-zero (`% filter_bits` at `filter.rs:214`), permanently killing `Db` (`Closed(Panic)`) and losing buffered writes. | `filter_policy.rs:254`, `filter.rs:214` |
| **9** | **#18** | `repro_16_ttl_overflow_panics_writer_and_kills_db` | Flink job passes `Long.MAX_VALUE` as an "infinite / never expire" sentinel TTL on a write. | Raw `+` overflow panicked `writer` (`config.rs:601`, `attempt to add with overflow`) and permanently killed `Db`. | `config.rs:597-609` |
| **10** | **#1** | `repro_2_autonomous_gc_expires_checkpoint_and_breaks_restore` | TM GC pause, network blip, or JM HA failover lasts longer than a checkpoint's TTL; Flink tries to restart from its latest confirmed checkpoint. | `GarbageCollector::run_gc_once()` unconditionally expired checkpoint; `DbReaderMode::Checkpoint(cp1.id)` failed permanently. | `garbage_collector/mod.rs` |

### Tier 3 — P2: Cross-DB Poisoning, Split-Brain & Process/Failover Crashes (~55 min total fix effort)

| Gen Rank | Flink Rank | Test Function | Real-World Trigger Scenario | Verified Runtime Proof (`v0.18.1-SNAPSHOT`) | SlateDB Source |
| :---: | :---: | :--- | :--- | :--- | :--- |
| **11** | **#2** | `repro_3_shared_foyer_cache_duplicate_scope_id_serves_wrong_db_data` | Two stateful operators (or slots) in one TaskManager share one off-heap cache without configuring distinct cache IDs. | `db_b.get()` silently returned `"SECRET_FROM_DB_A"` from the shared cache. | `db/builder.rs`, `db_cache/mod.rs` |
| **12** | **#12** | `repro_14_delete_db_does_not_fence_active_writer` | Operator cancels a job and wipes its S3 state directory while a slow/partitioned zombie TaskManager is still shutting down. | Live `Db` stayed unfenced, accepted `put(b"k_zombie", ...)`, and flushed orphaned objects back into the deleted prefix. | `admin.rs:646-710` |
| **13** | **#16** | `repro_15_empty_range_scan_panics_process` | Edge-case range query (empty time window or `0xFF` key-group boundary overflow where start ≥ end) hits `scan()`. | All 3 calls panicked the task (`"Range must be non-empty"`), aborting the entire TM JVM across all slots. | `bytes_range.rs:146-149` |
| **14** | **#5** | `repro_8_failover_clock_lag_opens_db_then_fatally_kills_writer` | TaskManager pod crashes and K8s reschedules it onto a node whose clock is just 5 ms behind the old node; first incoming record arrives. | `Db::open()` succeeded, then first `put()` hit `InvalidClockTick` and permanently closed `Db` (plus `MonotonicClock` sleeps via raw `tokio::time::sleep`). | `clock.rs:58`, `db.rs` |
| **15** | **#8** | `repro_1_clock_skew_gc_deletes_inflight_sst_and_crashes_worker` | Remote compaction pod runs on a K8s node whose NTP clock is ~20 s behind the GC node; GC mistakes new SST for an old orphan. | `CompactedGcTask` deleted worker's in-flight SST (`4 → 3`) and crashed `CompactionWorker::run()` (`InvalidClockTick`; silent manifest corruption on ≤`v0.14.1`). | `compacted_gc.rs`, `compaction_worker.rs` |

### Tier 4 — P3: Operational & Scale Hygiene (~55 min total fix effort)

| Gen Rank | Flink Rank | Test Function | Real-World Trigger Scenario | Verified Runtime Proof (`v0.18.1-SNAPSHOT`) | SlateDB Source |
| :---: | :---: | :--- | :--- | :--- | :--- |
| **16** | **#10** | `repro_5_shared_prefix_overwrite_and_empty_compactions_disables_gc` | (A) Blue/green deploy or second team accidentally points a new job at an active job's S3 path; (B) quiet subtask never triggers its first compaction. | (A) Job 2 silently fenced & overwrote Job 1; (B) `compaction_low_watermark_dt()` returned `UNIX_EPOCH`, disabling compacted SST GC forever. | `compacted_gc.rs:99-108` |
| **17** | **#19** | `repro_17_admin_list_compactions_crashes_on_concurrent_gc` | Monitoring dashboard or ops script scrapes compaction history while background GC deletes an old compaction log file. | `Admin::list_compactions(..)` crashed with unhandled `NotFound` (missing `try_read_compactions` tolerance from `list_manifests`). | `admin.rs:254-272` |
| **18** | **#13** | `repro_18_admin_compactor_silently_strips_custom_and_prefix_filters` | Team enables prefix bloom filters for fast `MapState` lookups and runs a standalone remote compactor service. | L0 SST probed custom filter (`decode >= 1, probe >= 1`); compacted `SR 0` had `decode == 0, probe == 0`. | `admin.rs:433-495`, `db/builder.rs:1381-1391` |
| **19** | **#14** | `repro_19_warm_sst_skips_additional_views_of_split_sst` | Autoscaler scales up for peak traffic, scales back down at night, and pre-warms the local cache on restore. | First view hit cache (`0` S3 reads) while reading `m_09` on the second view missed cache (`>0` S3 reads). | `db_cache_manager.rs:19-62` |
| **20** | **#20** | `repro_20_union_wipes_sequence_tracker_and_delete_checkpoint_churns_manifests` | (A) Operator queries point-in-time recovery timestamps after autoscaler scale-down; (B) JM retry loop deletes an already-deleted checkpoint. | (A) `get_timestamp_for_sequence(1, false)` dropped from `Some` to `None`; (B) 3 no-op calls wrote 3 new manifest versions (`id + 3`). | `manifest/mod.rs:1532-1565`, `admin.rs:607-625` |

## Reproducer Source Files

- `experiments/slatedb-hardening-repros/Cargo.toml`
- `experiments/slatedb-hardening-repros/Cargo.lock`
- `experiments/slatedb-hardening-repros/tests/flink_hardening_repros.rs`
