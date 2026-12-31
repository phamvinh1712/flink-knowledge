---
title: "Source Audit: SlateDB v0.18.1-SNAPSHOT Verified Bug Catalog & Flink Hardening Roadmap"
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

# Source Audit: SlateDB `v0.18.1-SNAPSHOT` Verified Bug Catalog & Flink Hardening Roadmap

Direct source audit of **`slatedb/slatedb` (`HEAD 5918e6f17bb`, `v0.18.1-SNAPSHOT`)** cross-checked against SlateDB's own doc contracts, default configs, and `20 / 20` passing Rust reproducers in [slatedb-hardening-repros.md](../experiments/slatedb-hardening-repros.md).

After filtering out documented opt-in behavior and test-clock artifacts, the audit cleanly separates:
- **13 Genuine Engine Bugs** (violate SlateDB's own contracts, comments, or crash safety — ~2 hours total patch effort).
- **3 Caveated Hazards** (real only under narrower skew thresholds or caller misconfiguration).
- **5 Non-Bugs / Documented-By-Design Flink Adapter Rules** (expected SlateDB behavior that must be handled in the Flink adapter, not misfiled as SlateDB bugs).

---

## 1. The 13 Genuine SlateDB `v0.18.1-SNAPSHOT` Bugs (Ranked for Flink `StateBackend`)

| Flink # | Repro | Severity | Fix Effort | Real-World Flink Scenario | Root Cause & Source |
| :---: | :--- | :--- | :--- | :--- | :--- |
| **1** | `repro_12` | **CRITICAL — Permanent clone data loss** | ~6 lines (5 min) | A Flink job scales up (`4 → 8` shallow clones), and a cleanup job deletes the old 4-subtask S3 directories while the live 8-subtask job is running → `ObjectNotFound` on live reads. | `Admin::delete_db(true)` strips parent checkpoints (`external_dbs`) but never checks `!manifest.checkpoints().is_empty()` on itself (`admin.rs:646-710`). |
| **2** | `repro_7` | **CRITICAL — Snapshot corruption** | ~3 lines (3 min) | A job using native TTL runs a multi-minute checkpoint/savepoint while records cross expiry; compaction purges keys mid-snapshot. | `RetentionIterator::apply_expiry` runs before checking `retention_min_seq`, violating its own snapshot-retention doc (`retention_iterator.rs:70-85`). |
| **3** | `repro_6b` | **HIGH — Silent `ListState` merge corruption** | ~15 lines (15 min) | A `ListState` buffer expires before compaction runs; appending a new event merges dead expired elements back in (`"EXPIRED_BASE+LIVE"` with poisoned `expire_ts`), then compaction silently mutates the value to `"+LIVE"`. *(Note: `repro_6a` plain read-path expiry is documented best-effort in `config.rs:651`, contradicting `reader.rs:212`.)* | `MergeOperator` read/merge path ignores `expire_ts` on base values (`reader.rs:212,314`, `db_iter.rs`). |
| **4** | `repro_9` | **CRITICAL — Destructive `dry_run`** | ~5 lines (5 min) | An on-call SRE runs S3 GC in "dry-run" preview mode on production to estimate reclaimable space—and accidentally deletes real checkpoints. | `GarbageCollector::run_gc_once()` runs `remove_expired_checkpoints()` and advances `/gc/manifest.boundary` even when every task has `dry_run: true` (`garbage_collector/mod.rs`, `manifest_gc.rs`). |
| **5** | `repro_5b` | **HIGH — Permanently disabled S3 GC** | ~6 lines (5 min) | A quiet/low-traffic Flink subtask flushes L0 SSTs but never triggers its first compaction; S3 GC stays permanently disabled and old SST files pile up forever. | Empty `.compactions` store returns `UNIX_EPOCH` in `compaction_low_watermark_dt()` (`compacted_gc.rs:99-108`). |
| **6** | `repro_14` | **HIGH — Zombie writer after delete** | ~5 lines (10 min) | Operator cancels a job and wipes its S3 state directory while a slow/partitioned TaskManager pod hasn't exited yet; the zombie pod keeps flushing orphaned SSTs into the deleted path. | `Admin::delete_db(true)` never bumps `writer_epoch` to fence active writers before deleting objects (`admin.rs:646-710`). |
| **7** | `repro_18` | **MED-HIGH — Silent filter stripping** | ~10 lines (15 min) | Team enables `[KeyGroup\|Key]` prefix bloom filters for fast `MapState` lookups and runs a standalone remote compactor; every compaction silently strips those filters, spiking S3 GET latency/cost. | `AdminBuilder` omits `with_filter_policies` (unlike `CompactorBuilder`), so `Admin::run_compactor()` rewrites SSTs with default `_bf` (`admin.rs:433-495`, `db/builder.rs:1381-1391`). |
| **8** | `repro_19` | **MEDIUM — Cold S3 cache misses after rescale** | ~8 lines (10 min) | Autoscaler scales up for daytime peak, scales back down at night (union DB), and pre-warms the local cache; half the merged key-groups silently skip warming and hit S3. | `warm_sst_impl` uses `.find(|v| v.sst.id == *sst_id)`, warming only 1 view of a physical SST referenced across ≥2 disjoint views (`db_cache_manager.rs:19-62`). |
| **9** | `repro_15` | **HIGH — Process panic on edge range** | ~6 lines (10 min) | Edge-case range scan (empty window or `0xFF` key-group boundary where start ≥ end) triggers an uncaught native Rust abort that kills the entire TaskManager JVM across all slots. | `BytesRange::new` asserts `non_empty()` on public `Result`-returning `db.scan(...)` / `snapshot.scan(...)` (`bytes_range.rs:146-149`, `db.rs:941`). |
| **10** | `repro_11` | **HIGH — Flush divide-by-zero kills `Db`** | ~2 lines (2 min) | User configures `BloomFilterPolicy::new(0)` trying to disable bloom filters to save RAM; job runs until first flush crashes the subtask and loses buffered data. | Unvalidated `bits_per_key == 0` produces `filter_bits == 0` → `% filter_bits` panics `l0_sst_close` (`filter_policy.rs:254`, `filter.rs:214`). |
| **11** | `repro_16` | **HIGH — TTL overflow kills `Db`** | 1 line (1 min) | Flink job passes `Long.MAX_VALUE` as an "infinite / never expire" TTL sentinel into native TTL; first write panics the `writer` thread and kills the subtask. | `PutOptions::checked_expire_ts` (and `MergeOptions`) comments `// for overflow, we will just assume no TTL` but uses raw `+` instead of `checked_add` (`config.rs:597-609, 634-644`). |
| **12** | `repro_17` | **MED-HIGH — Admin crash on GC race** | ~6 lines (5 min) | Monitoring dashboard or ops script lists compaction history while background GC deletes an old compaction log file. | `Admin::list_compactions` calls `read_compactions` instead of `try_read_compactions` (missing the fix applied to `list_manifests` at `admin.rs:124-142`) (`admin.rs:254-272`). |
| **13** | `repro_20` | **MEDIUM — Metadata wipe + manifest churn** | ~5 lines (10 min) | (A) Operator queries point-in-time recovery timestamps after autoscaler scale-down and gets `None`; (B) JM retry loop deleting an already-deleted checkpoint creates new S3 manifest versions on every retry. | `Manifest::cloned_from_union` starts from empty `ManifestCore::new()` (`manifest/mod.rs:1532-1565`); `Admin::delete_checkpoint` unconditionally returns `Ok(Some(dirty))` (`admin.rs:607-625`). |

---

## 2. Three Caveated Hazards (Real Only Under Narrower Conditions)

| Repro | Real Condition & Scope | Why It Is Caveated (Not a Blanket Bug) |
| :--- | :--- | :--- |
| **`repro_8`** (`clock.rs:58-66`) | (1) `MonotonicClock::now` uses raw `tokio::time::sleep` instead of `SystemClock::sleep` (breaks `MockSystemClock`/DST); (2) NTP lag **> 10 s** passes `Db::open()` then fatally kills `Db` on first `put()`. | **Not triggered by `-5 ms` on a real clock:** `MonotonicClock::now` absorbs up to **10 s** of real-clock lag by sleeping `2×` the lag. Earlier `-5 ms` test failure was an artifact of `MockSystemClock` not advancing during `tokio::time::sleep`. |
| **`repro_1`** (`compacted_gc.rs`, `compaction_worker.rs`) | Standalone `CompactionWorker` pod lagging coordinator/GC by **> 10 s** crashes (`InvalidClockTick`), or lagging by **> `min_age` (default 5 min)** lets GC delete in-flight output SSTs. | Under default `compacted_options.min_age = 5 min`, small `20 s` skew does **not** trigger GC deletion. RFC-0029 `sorted_run_ulid_cutoff` also prevents silent manifest corruption on `v0.18.1` (older `v0.14.1` in `flink-slatedb-poc` remains exposed). |
| **`repro_3`** (`db/builder.rs`, `db_cache/mod.rs:176`) | Two `Db`s sharing one `FoyerCache` with identical `db_cache_id` silently serve each other's blocks if SST/WAL IDs collide. | Caller-triggered API footgun: `with_db_cache(cache, db_cache_id)` explicitly accepts a scope ID, though SlateDB's docs pass `0` and `DbBuilder` does not enforce uniqueness. Easily prevented in a Flink adapter with an atomic ID allocator. |

---

## 3. Five Non-Bugs / Documented-By-Design Flink Adapter Rules

These behaviors are **intentionally designed or explicitly documented** in SlateDB `v0.18.1-SNAPSHOT` — do **not** file them as SlateDB bugs; enforce them as Flink adapter rules instead:

| Repro | Why It Is NOT a SlateDB Bug | Required Flink Adapter Rule |
| :--- | :--- | :--- |
| **`repro_2`** (Autonomous GC checkpoint expiry) | `CheckpointOptions::default().lifetime` is **`None` (never expires)** (`config.rs:682-686`). GC only expires checkpoints when the caller requests a finite TTL. *(Compactor's internal `checkpoint_lifetime` defaults to `15 min` at `config.rs:1463`; `DbReaderOptions::checkpoint_lifetime` defaults to `10 min` at `config.rs:1197`.)* | Always create Flink checkpoints with `lifetime: None`, delete them exclusively from JM `discardState()`, and raise `CompactorOptions::checkpoint_lifetime` above max savepoint/restore duration (e.g., `1h–2h`). |
| **`repro_4`** (`CompactionFilter` snapshot/resurrection) | `compaction_filter.rs:7-10, 85-98` explicitly warns about snapshot consistency and passes `context.is_dest_last_run` and `context.retention_min_seq` to the filter author. | Any Flink `CompactionFilter` implementation MUST check `entry.seq < retention_min_seq` and emit `Modify(ValueDeletable::Tombstone)` whenever `!context.is_dest_last_run`. |
| **`repro_13`** (`enable_trivial_move` skips filters/TTL) | `CompactorOptions::default().enable_trivial_move` is **`false`** (`config.rs:1337`), and `config.rs:1244-1251` explicitly documents it skips tombstones, compaction filters, and merges. | Keep `enable_trivial_move: false` whenever Flink State TTL or custom compaction filters are enabled. |
| **`repro_10`** (`create_detached_checkpoint` omits WAL) | `admin.rs:519-526` explicitly documents it pins the active manifest without flushing memtables/WALs and recommends `Db::create_checkpoint` when a writer is open. *(Still a sharp trap if `wal_enabled: true` and WALs were already flushed.)* | Run Flink with `wal_enabled: false` and create checkpoints via `Db::create_checkpoint` after L0 flush. |
| **`repro_5a`** (Shared S3 prefix overwrite) | A new writer fencing the previous writer on the same path via `writer_epoch` is how SlateDB failover works. | Scope every Flink job's object-store prefix by unique `job_id` (and operator/subtask ID) in the Flink adapter. |

---

## 4. Verified Non-Bugs (Checked & Cleared During Audit)

- **`SequenceTracker::insert` (`seq_tracker.rs:101`):** Negative `(ts_secs - last_ts) < 60` returns early (no panic on backward clock steps), and `decode_sequence_tracker` properly restores `last_recorded_ts`.
- **`BlockBuilderV2` (`format/block_v2.rs`) & V2 row codec (`format/row_codec_v2.rs`):** `would_fit` enforces `data.len() <= u16::MAX` even at `Block64Kib`; V2 row codec uses `u32` varints for keys and is shared with WAL (`wal/slatedb/sst_builder.rs`).
- **`Manifest::cloned_from_union` external-DB coalescing & disjoint-range enforcement** and **`GetIterator` tombstone barrier under `MergeOperator`** work properly.
