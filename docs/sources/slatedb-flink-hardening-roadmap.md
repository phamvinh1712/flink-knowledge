---
title: "Source Audit: SlateDB v0.18.1-SNAPSHOT Live Bug Catalog & Flink Hardening Roadmap"
category: source
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-31
sources:
  - https://github.com/slatedb/slatedb
  - sources/slatedb-architecture-and-flink-fit.md
  - sources/slatedb-gc-and-compactor-audit.md
  - sources/slatedb-dataloss-audit.md
  - experiments/slatedb-hardening-repros.md
related:
  - topics/streaming-state-dataloss-playbook.md
  - topics/flink-statebackend-engine-comparison.md
  - sources/flink-slatedb-poc-audit.md
tags: [slatedb, audit, hardening, data-loss, silent-corruption, ttl, compaction, gc, clone, flink-statebackend]
---

# Source Audit: SlateDB `v0.18.1-SNAPSHOT` Live Bug Catalog & Flink Hardening Roadmap

Direct source audit of **`slatedb/slatedb` (`HEAD 5918e6f17bb`, `v0.18.1-SNAPSHOT`)** driven by historical data-loss/corruption precedents from RocksDB, ForStDB, RisingWave Hummock, and Cobble (`2,052` mined commits). Every defect below is proven by a deterministic passing Rust reproducer in [slatedb-hardening-repros.md](../experiments/slatedb-hardening-repros.md) (`20 / 20` passing in `0.43 s`).

## 1. Simplest High-ROI Improvements to Make SlateDB Flink-Ready

Before rewriting SlateDB's storage architecture (e.g., adding Leveled compaction or Column Families), **7 small, surgical changes** eliminate the highest-severity Flink `StateBackend` gaps:

1. **External Checkpoint-Lifecycle Mode in `GarbageCollector` (`repro_2`, `repro_9`):** Add an opt-out flag (`manage_checkpoints: false`) so Flink's `SharedStateRegistry` exclusively owns checkpoint creation/expiry, and enforce `if !dry_run` around `remove_expired_checkpoints()` and `/gc/manifest.boundary` writes.
2. **Safe `delete_db` Guards (`repro_12`, `repro_14`):** Before deleting objects under a prefix, (a) refuse if `!manifest.checkpoints().is_empty()` so live shallow clones cannot have parent SSTs wiped, and (b) bump `writer_epoch` first to fence any active writer.
3. **Auto-Scoped Shared `FoyerCache` + Shared TM Flush Budget (`repro_3`):** Replace manual `db_cache_id: u64` (docs default `0`) with a mandatory path/UUID hash or atomic allocator inside `FoyerCache`, and introduce a process-wide `WriteBufferManager`-equivalent budget across all operator DBs in a TaskManager.
4. **Snapshot-Safe `CompactionFilter` & `RetentionIterator` + Read-Path TTL (`repro_4`, `repro_6`, `repro_7`, `repro_13`):**
   - Protect `entry.seq >= retention_min_seq` in both `CompactionFilterIterator` and `RetentionIterator::apply_expiry`.
   - Convert `CompactionFilterDecision::Drop` to a `Tombstone` whenever `!is_dest_last_run` (matching RocksDB/Hummock/Cobble).
   - Filter `expire_ts <= now` on `Reader` / `DbIterator` reads and before merging into a live `MergeOperator` operand.
   - Disable `enable_trivial_move` whenever a `CompactionFilterSupplier` is configured or the SST carries expiring TTLs.
5. **WAL-Inclusive Detached Checkpoints (`repro_10`):** Make `Admin::create_detached_checkpoint()` either reject WAL-enabled DBs with unflushed WALs or advance `next_wal_sst_id` past durable WAL files so restored readers never silently omit flushed writes.
6. **Clock-Skew Resilience on Failover & Compaction Workers (`repro_1`, `repro_8`):** Validate/clamp `last_l0_clock_tick` at `Db::open()` instead of fatally killing `writer` on first `put()`, replace raw `tokio::time::sleep` in `MonotonicClock::now` with `SystemClock::sleep`, and clamp worker output SST ULID timestamps to `max(local_clock, compaction.id().datetime())`.
7. **Flink-Specific Ergonomics (No Engine Rewrite Needed):**
   - Add `with_filter_policies` / `with_sst_block_size` / `with_sst_block_alignment` to `AdminBuilder` (`repro_18`).
   - Add exclusive `cluster_id` / `job_id` prefix fencing (`repro_5a`) and fix empty `.compactions` returning `UNIX_EPOCH` (`repro_5b`).
   - Add bottommost-level ZSTD compression (`-34%` disk / `-38%` checkpoint size proven in `rocksdb-config-bench.md`).

## 2. Flink `StateBackend` Fix Priority Order (`Flink #1` → `#20`)

Ranking the 20 bugs specifically for **Apache Flink `StateBackend` production readiness** shifts 6 bugs sharply upward (`repro_2`, `repro_3`, `repro_8`, `repro_1`, `repro_18`, `repro_19`) because Flink shares one TM cache across subtasks, fails over across NTP-skewed pods, rescales via projected clones, and delegates checkpoint ownership to JobManager `SharedStateRegistry` — while `repro_10` drops `#3 → #15` when Flink runs `wal_enabled: false` *(jumps back to **`Flink #1`** if WAL is enabled)*:

| Flink Rank | Gen Rank | Repro | Tier | Fix Effort | Real-World Trigger Scenario | Flink-Specific Failure Mode |
| :---: | :---: | :--- | :---: | :--- | :--- | :--- |
| **1** | #10 | `repro_2` | **Flink P0** | ~8 lines (8 min) | A TaskManager hits a long GC pause, network blip, or JM HA failover that outlasts a checkpoint's TTL; when Flink restarts from its latest confirmed checkpoint, GC already deleted its S3 files. | Autonomous GC expires checkpoints behind JM `SharedStateRegistry` (`FLINK-25395` class) → unrestorable job. |
| **2** | #11 | `repro_3` | **Flink P0** | ~10 lines (10 min) | One TaskManager runs multiple stateful operators (or slots) sharing one off-heap cache without unique per-DB cache IDs; Operator B reads a key and gets Operator A's cached data. | Shared TM `FoyerCache` silently serves Operator A's cached state blocks to Operator B. |
| **3** | #1 | `repro_12` | **Flink P0** | ~6 lines (5 min) | A Flink job scales up (`4 → 8` subtasks) using shallow clones, and a cleanup job/operator deletes the old 4-subtask S3 directories to reclaim space while the scaled job is running. | Deleting pre-rescale subtasks wipes parent SSTs out from under live rescaled clones (`ObjectNotFound`). |
| **4** | #4 | `repro_4` | **Flink P0** | ~12 lines (10 min) | A job with State TTL enabled takes a checkpoint/savepoint while compaction is running; expired keys disappear mid-checkpoint or an expired key's previous older value suddenly resurfaces. | `CompactionFilter` TTL cleanup corrupts pinned checkpoint snapshot & resurrects deleted keys from deeper `SR`s. |
| **5** | #14 | `repro_8` | **Flink P0** | ~10 lines (15 min) | A TaskManager pod crashes and Kubernetes reschedules it onto a node whose wall clock is just 5 ms behind the previous node; restore looks fine, then the very first Kafka record crashes the job in a loop. | `Db::open()` succeeds on K8s TM failover, then first record kills `Db` (`InvalidClockTick`) → crash-loop. |
| **6** | #5 | `repro_7` | **Flink P1** | ~3 lines (3 min) | A job using native TTL takes a multi-minute checkpoint/savepoint while records cross their expiry time; background compaction purges those records mid-snapshot. | Native SlateDB TTL compaction mutates live pinned checkpoint `DbSnapshot`. |
| **7** | #6 | `repro_6` | **Flink P1** | ~15 lines (15 min) | User sessions or `ListState` buffers expire before compaction runs: queries still see expired sessions, and appending new events to an expired `ListState` merges dead events back in until compaction silently drops them later. | Read path returns expired TTL state; `ListState` (`MergeOperator`) resurrects expired elements until compaction mutates list. |
| **8** | #15 | `repro_1` | **Flink P1** | ~8 lines (10 min) | A remote compaction pod runs on a Kubernetes node whose NTP clock is ~20 s behind the GC node; GC mistakes the newly uploaded SST for an old orphan and deletes it mid-compaction. | GC deletes in-flight SST & crashes worker (`v0.18.1`), or silently corrupts manifest on pre-RFC-0029 `v0.14.1` (`flink-slatedb-poc`). |
| **9** | #7 | `repro_13` | **Flink P1** | ~3 lines (5 min) | A job writes disjoint key partitions (or resumes after rescale) and expects compaction to purge expired/PII data; because new files don't overlap old files, compaction moves them straight to the bottom level unread. | Disjoint `KeyGroup` L0 SSTs move straight to `SR 0`, bypassing `CompactionFilter` & TTL purge (unbounded state bloat / PII retention). |
| **10** | #16 | `repro_5` | **Flink P1** | ~15 lines (15 min) | (A) A blue/green deploy or second team accidentally points a new job at an active job's S3 state path; (B) a quiet/low-traffic subtask never triggers its first compaction, so S3 GC never runs and old files pile up forever. | Shared S3 prefix lets Job 2 overwrite Job 1 (`FLINK-12296`); idle subtasks with empty `.compactions` disable SST GC forever. |
| **11** | #2 | `repro_9` | **Flink P2** | ~5 lines (5 min) | An on-call SRE runs S3 garbage collection in "dry-run" preview mode on production to measure reclaimable space—and accidentally deletes real checkpoints. | Ops auditing S3 bloat with `dry_run: true` still permanently deletes checkpoints & advances `/gc/manifest.boundary`. |
| **12** | #12 | `repro_14` | **Flink P2** | ~5 lines (10 min) | An operator cancels a Flink job and wipes its S3 state directory while a slow or network-partitioned TaskManager pod hasn't finished exiting yet; the zombie pod keeps flushing data into the wiped path. | Unfenced zombie TM keeps writing and resurrects orphaned SSTs under the deleted S3 prefix. |
| **13** | #18 | `repro_18` | **Flink P2** | ~10 lines (15 min) | A team enables prefix bloom filters to keep `MapState` lookups fast and runs a standalone remote compactor service; every compaction silently strips those filters, spiking S3 GET latency and cost. | Remote `Admin` compactor rewrites SSTs with default `_bf`, silently stripping `[KeyGroup\|Key]` prefix bloom filters. |
| **14** | #19 | `repro_19` | **Flink P2** | ~8 lines (10 min) | Flink autoscaler scales up for peak daytime traffic, scales back down at night, and pre-warms the local cache on restore; half of the merged key-groups stay cold and hit S3 on live traffic. | `warm_sst` warms only the first view of a split SST, leaving remaining key-groups cold on S3 after rescale. |
| **15** | #3 | `repro_10` | **Flink P2** | ~15 lines (15 min) | A deployment with S3 WAL enabled triggers an external/admin checkpoint before memtables flush to L0; restoring from that checkpoint silently drops recent writes already saved in S3 WAL. | Detached checkpoint omits durable WAL writes (**Flink `#1`** if `wal_enabled: true`; inactive when `wal_enabled: false`). |
| **16** | #13 | `repro_15` | **Flink P3** | ~6 lines (10 min) | An edge-case key-range query (empty time-window scan or `0xFF` key-group boundary overflow where start ≥ end) triggers an uncaught native Rust abort that kills the entire TaskManager JVM. | Native Rust panic aborts whole TM JVM (all slots); guardable in Flink adapter before JNI. |
| **17** | #8 | `repro_11` | **Flink P3** | ~2 lines (2 min) | A user sets bloom filter `bits_per_key = 0` trying to disable bloom filters to save RAM; the job starts fine and accepts records until the first flush crashes the subtask and loses buffered data. | Divide-by-zero in `l0_sst_close` kills `Db` and loses unflushed writes; guardable in Flink config validation. |
| **18** | #9 | `repro_16` | **Flink P3** | 1 line (1 min) | A Flink job passes `Long.MAX_VALUE` as a "never expire" sentinel TTL into native SlateDB TTL; the very first write with that TTL crashes the writer thread and kills the subtask. | Integer-overflow panic kills `writer` and permanently closes `Db`; guardable by clamping to `NoExpiry`. |
| **19** | #17 | `repro_17` | **Flink P3** | ~6 lines (5 min) | A monitoring dashboard or ops script scrapes compaction history at the exact moment background GC deletes an old compaction log file. | Admin/metrics tooling crashes with unhandled `NotFound` (does not affect data path). |
| **20** | #20 | `repro_20` | **Flink P3** | ~5 lines (10 min) | (A) After autoscaler scales down by merging subtasks, an operator queries point-in-time recovery timestamps and gets nothing; (B) a JM retry loop deleting an already-removed checkpoint spams new S3 manifest files on every retry. | Union wipes `SequenceTracker` (Flink uses explicit checkpoint IDs); no-op `delete_checkpoint` writes redundant manifests. |

## 3. Detailed 20-Bug Catalog (`v0.18.1-SNAPSHOT`, General Severity × Fix Ease)

All 20 bugs verified live on `HEAD 5918e6f17bb` (~3 hours total patch time):

### Tier 1 — P0: Critical Data Loss & Snapshot Corruption (~35 min total)

1. **`Admin::delete_db(true)` wipes parent SSTs out from under live clones (`repro_12`, `admin.rs:646-710`, ~6 lines / 5 min):** Strips checkpoints this DB pinned on its parents (`external_dbs`), but never checks `!manifest.checkpoints().is_empty()` on itself. Deleting a parent DB permanently destroys every shallow clone referencing its SSTs (`ObjectNotFound`).
2. **GC `dry_run: true` still deletes checkpoints & advances boundary (`repro_9`, `garbage_collector/mod.rs`, ~5 lines / 5 min):** `remove_expired_checkpoints()` and `/gc/manifest.boundary` persistence execute unconditionally even when every GC task has `dry_run: true`.
3. **`Admin::create_detached_checkpoint()` silently omits durable WAL writes (`repro_10`, `manifest/store.rs:206`, `db_reader.rs:88`, ~15 lines / 15 min):** On default `wal_enabled: true`, copies the latest manifest's stale `next_wal_sst_id` instead of including already-flushed WAL files, causing `DbReaderMode::Checkpoint(cp.id)` to silently drop durable keys.
4. **`CompactionFilterIterator` corrupts pinned `DbSnapshot` & resurrects shadowed keys (`repro_4`, `compaction_filter_iterator.rs`, ~12 lines / 10 min):** Precedent: Hummock `#7747`/`#14751`, Cobble `44dec307`/`c4407a0e`. Fails to guard `retention_min_seq` and drops keys completely instead of emitting a `Tombstone` when `!is_dest_last_run`.
5. **`RetentionIterator::apply_expiry` mutates live pinned `DbSnapshot` (`repro_7`, `retention_iterator.rs`, ~3 lines / 3 min):** Precedent: Hummock `#15232`. Applies TTL expiry before checking `retention_min_seq`, silently purging keys visible to a live snapshot.

### Tier 2 — P1: Silent Read/TTL Corruption & 1-Line Fatal Crashes (~30 min total)

6. **Read path ignores `expire_ts` & `MergeOperator` resurrects expired base (`repro_6`, `reader.rs:212,314`, `db_iter.rs`, ~15 lines / 15 min):** `Reader.mono_clock` is dead code; expired keys remain readable indefinitely and merge with live `NoExpiry` operands into `"EXPIRED_BASE+LIVE"` (poisoned `expire_ts`), then silently mutate to `"+LIVE"` after compaction.
7. **`enable_trivial_move: true` (default) bypasses `CompactionFilter` & TTL purge (`repro_13`, `compactor.rs:1512-1525`, ~3 lines / 5 min):** Checks only disjoint effective ranges (`trivial_move_output`), moving SSTs straight to bottommost `SR 0` while skipping both `CompactionFilter` drop rules and `RetentionIterator` TTL expiry.
8. **`BloomFilterPolicy::new(0)` divides by zero on L0 flush & kills `Db` (`repro_11`, `filter_policy.rs:254`, `filter.rs:214`, ~2 lines / 2 min):** Unvalidated `bits_per_key == 0` passes `Db::builder().build()`, accepts writes, then hits `% filter_bits` (`filter_bits == 0`) inside `l0_sst_close`, panicking the background task (`Closed(Panic)`) and losing all unflushed memtable writes.
9. **`PutOptions::checked_expire_ts` integer-overflow panic kills `Db` (`repro_16`, `config.rs:597-609`, 1 line / 1 min):** Comment says `// for overflow, we will just assume no TTL`, yet computes `now_millis + (ttl_millis as i64)` with raw `+` instead of `checked_add`. `Ttl::ExpireAfterMillis(i64::MAX as u64)` panics the `writer` task and permanently kills the `Db`.
10. **Autonomous GC expires checkpoints behind Flink JobManager (`repro_2`, `garbage_collector/mod.rs`, ~8 lines / 8 min):** Precedent: RocksDB `FLINK-25395`/`FLINK-38574`, Cobble `dcfc3c6c`/`5ee705d3`. No opt-out flag for external `SharedStateRegistry` ownership.

### Tier 3 — P2: Cross-DB Poisoning, Split-Brain & Process/Failover Crashes (~55 min total)

11. **Shared `FoyerCache` duplicate `db_cache_id` silently serves another DB's data (`repro_3`, `db/builder.rs`, ~10 lines / 10 min):** Precedent: Cobble `d9d609c4`, SlateDB `#1087`/`#1350`/`#1654`. Manual `db_cache_id` (docs pass `0`) causes silent cross-operator block collisions.
12. **`Admin::delete_db(true)` never fences active writer (`repro_14`, `admin.rs:646-710`, ~5 lines / 10 min):** Live `Db` continues accepting puts after `delete_db(true)` completes and resurrects orphaned SSTs/manifests under the deleted prefix.
13. **Empty/inverted range scans panic the process (`repro_15`, `bytes_range.rs:146-149`, ~6 lines / 10 min):** `BytesRange::new` asserts `non_empty()`, crashing on `db.scan(b"k"..b"k")`, `db.scan(b"z"..b"a")`, and `snapshot.scan(b"k"..b"k")`.
14. **Failover clock lag passes `Db::open()`, then fatally kills writer (`repro_8`, `clock.rs:58`, ~10 lines / 15 min):** `-5 ms` lag behind `last_l0_clock_tick` passes `open()`, fails first `put()` with `InvalidClockTick`, permanently closes `Db`, and `MonotonicClock::now` uses raw `tokio::time::sleep`.
15. **Clock-skewed `CompactionWorker` SST deleted by GC & crashes worker (`repro_1`, `compacted_gc.rs`, `compaction_worker.rs`, ~8 lines / 10 min):** 20 s NTP lag lets GC delete worker's in-flight output SST and crashes `CompactionWorker::run()` (`InvalidClockTick`). Note: RFC-0029 `sorted_run_ulid_cutoff` closes silent manifest corruption on `v0.18.1`, whereas older releases (`slatedb-uniffi:0.14.1` in `flink-slatedb-poc`) remain exposed to silent data loss.

### Tier 4 — P3: Operational & Scale Hygiene (~55 min total)

16. **Unscoped prefix overwrite + empty `.compactions` disables GC forever (`repro_5`, `compacted_gc.rs:99-108`, ~15 lines / 15 min):** Precedent: RocksDB `FLINK-12296`, Hummock `#9642`. Missing `job_id`/`cluster_id` fence + `UNIX_EPOCH` watermark on idle DBs.
17. **`Admin::list_compactions` crashes on concurrent GC (`repro_17`, `admin.rs:254-272`, ~6 lines / 5 min):** Calls `read_compactions` instead of `try_read_compactions` (missing the concurrent-GC tolerance applied to `Admin::list_manifests` at `admin.rs:124-142`).
18. **`AdminBuilder` omits `with_filter_policies`, silently stripping filters on compaction (`repro_18`, `admin.rs:433-495`, `db/builder.rs:1381-1391`, ~10 lines / 15 min):** Standalone compactors started via `Admin::run_compactor()` / `run_compaction_worker()` rewrite SSTs with default `_bf`, stripping custom and prefix filters.
19. **`warm_sst` skips additional views of split SSTs (`repro_19`, `db_cache_manager.rs:19-62`, ~8 lines / 10 min):** `find_sst` uses `.find()`, assuming 1 view per physical SST ID; on Flink scale-up→scale-down union DBs with 2 disjoint views of 1 SST, only 1 view is warmed.
20. **Union wipes `SequenceTracker` + no-op `Admin::delete_checkpoint` churns manifests (`repro_20`, `manifest/mod.rs:1532-1565`, `admin.rs:607-625`, ~5 lines / 10 min):** `cloned_from_union` starts from empty `ManifestCore::new()` (wiping sequence→timestamp history), and `Admin::delete_checkpoint` unconditionally writes a new manifest version even when the UUID does not exist.

## 4. Verified Non-Bugs (Checked & Cleared During Audit)

To avoid wasted rework in future audits, these candidate areas were directly checked on `HEAD 5918e6f17bb` and confirmed safe:
- **`SequenceTracker::insert` (`seq_tracker.rs:101`):** Negative `(ts_secs - last_ts) < 60` returns early (no panic on backward clock steps), and `decode_sequence_tracker` properly restores `last_recorded_ts`.
- **`BlockBuilderV2` (`format/block_v2.rs`) & V2 row codec (`format/row_codec_v2.rs`):** `would_fit` enforces `data.len() <= u16::MAX` even at `Block64Kib`; V2 row codec uses `u32` varints for keys and is shared with WAL (`wal/slatedb/sst_builder.rs`).
- **`Manifest::cloned_from_union` external-DB coalescing & disjoint-range enforcement** and **`GetIterator` tombstone barrier under `MergeOperator`** work properly.
