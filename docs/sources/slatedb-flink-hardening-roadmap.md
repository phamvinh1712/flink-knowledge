---
title: "Source Audit: SlateDB v0.18.1-SNAPSHOT Verified Bug Catalog (23 Bugs) & Flink Hardening Roadmap"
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
tags: [slatedb, audit, hardening, data-loss, silent-corruption, deadlock, ttl, compaction, gc, clone, merge-operator, flink-statebackend]
---

# Source Audit: SlateDB `v0.18.1-SNAPSHOT` Verified Bug Catalog (`23` Bugs) & Flink Hardening Roadmap

Direct source audit of **`slatedb/slatedb` (`HEAD 5918e6f17bb`, `v0.18.1-SNAPSHOT`)** cross-checked against SlateDB's own doc contracts, default configs, and **`30 / 30` passing Rust reproducers** (`0.61 s`, `0` warnings) in [slatedb-hardening-repros.md](../experiments/slatedb-hardening-repros.md).

Applying a strict zero-fake-bug bar separates all 30 tests into:
- **23 Genuine Engine Bugs** (violate SlateDB's own contracts, comments, or crash/deadlock safety — ranked `#1–#23` for Apache Flink `StateBackend`).
- **3 Caveated Hazards** (real only under narrower skew thresholds or caller misconfiguration).
- **5 Non-Bugs / Documented-By-Design Flink Adapter Rules** (expected SlateDB behavior that must be enforced in the Flink adapter, not misfiled as SlateDB bugs).

---

## 1. The 23 Genuine SlateDB `v0.18.1-SNAPSHOT` Bugs (Ranked for Flink `StateBackend`)

### Flink P0 — Silent Data Loss, Corruption & Permanent Deadlocks (`#1–#10`)

| Flink # | Repro | Severity | Real-World Flink Scenario | Root Cause & Source |
| :---: | :--- | :--- | :--- | :--- |
| **1** | `repro_21` | **CRITICAL — Silent key loss & `ListState` corruption** | A scan reads a `ListState` key (append-via-merge) and calls `seek()` to jump to the next key/prefix; the target key vanishes completely or silently drops its newest appended list element. | `MergeOperatorIterator::seek()` unconditionally clears `self.buffered_entry = None` even when `buffered_entry.key >= next_key` (`merge_operator.rs:387-390`). |
| **2** | `repro_23` | **CRITICAL — Silent data erasure & state rollback** | External rescale/maintenance compaction runs concurrently with background compaction on overlapping sorted runs; the second commit silently erases an entire sorted run and rolls keys back to old values. | `validate_compaction` checks only destination claims, never source overlap; when `J1: [SR(3), SR(2)] -> SR(2)` commits first (reusing ID `2`), `J2: [SR(2), SR(1)] -> SR(1)` still passes final validation (`compactor.rs:1326-1340`, `size_tiered_compaction.rs:274-328`). |
| **3** | `repro_12` | **CRITICAL — Permanent clone data loss** | Job scales up (`4 → 8` shallow clones), then a cleanup job deletes the old 4-subtask S3 directories while the live 8-subtask job is running → `ObjectNotFound` on live reads. | `Admin::delete_db(true)` strips parent checkpoints (`external_dbs`) but never checks `!manifest.checkpoints().is_empty()` on itself (`admin.rs:646-710`). |
| **4** | `repro_22` | **CRITICAL — Silent full-DB leak on rescale** | Flink rescale intersects a source subtask's key-group range with a target subtask's disjoint range; instead of an empty projection, 100% of the source DB leaks into the new subtask. | `build_source` stores empty `intersect()` (`None`) directly into `ProjectionConfig { global_range: None }` → `is_noop() == true` skips projection (`clone.rs:319-335`, `manifest/mod.rs:163-167`). |
| **5** | `repro_25` | **CRITICAL — Opens half-built clone & breaks checkpoints** | A rescale/clone fails mid-way (S3/network error) before pinning parent SSTs or copying WAL; a TaskManager calls `Db::open()` and silently runs on incomplete state while every future checkpoint fails forever. | `DbBuilder::build` never checks `manifest.core.initialized` (unlike `DbReader` and `make_new_checkpoint`) (`db/builder.rs:585-675`). |
| **6** | `repro_26` | **CRITICAL — Permanent TM shutdown deadlock (`wal_enabled: false`)** | During an S3 hiccup with `wal_enabled: false`, Flink fails over to TM-2 (fencing TM-1) and cancels TM-1's task; TM-1's `Db::close()` hangs forever ignoring `object_store_max_retries` and leaking task slots. | `UploadHandler::upload_with_retry` guards `check_closed()` behind `if self.db.wal_enabled` and ignores `object_store_max_retries` (`memtable_flusher/uploader.rs:212-235`). |
| **7** | `repro_28` | **HIGH/CRIT — Real-clock 2 s NTP skew kills `Db` on flush** | TM-A writes state, flushes 5 s later at checkpoint, then fails over to TM-B whose real clock is just 2 s behind TM-A (inside `MonotonicClock`'s 10 s tolerance); open & puts succeed, then first checkpoint flush kills `Db`. | `allocate_segment_sst_ids` reads raw `system_clock` bypassing `MonotonicClock`, and `DbBuilder::build` omits the open-time L0 watermark skew check (`manifest/invariants.rs:58-87`, `tracker.rs:429`). |
| **8** | `repro_7` | **CRITICAL — Native TTL mutates live snapshot** | Job using native TTL runs a multi-minute checkpoint/savepoint while records cross expiry; compaction purges keys mid-snapshot. | `RetentionIterator::apply_expiry` runs before checking `retention_min_seq` (`retention_iterator.rs:70-85`). |
| **9** | `repro_6b` | **HIGH — Silent `ListState` TTL merge corruption** | A `ListState` buffer expires before compaction runs; appending a new event merges dead expired elements back in (`"EXPIRED_BASE+LIVE"` + poisoned `expire_ts`), then compaction silently mutates it to `"+LIVE"`. *(Plain read-path expiry `repro_6a` is documented best-effort in `config.rs:651`, contradicting `reader.rs:212`.)* | `MergeOperator` read/merge path ignores `expire_ts` on base values (`reader.rs:212,314`, `db_iter.rs`). |
| **10** | `repro_27` | **CRITICAL — Permanent `put()` deadlock on valid config** | Flink job using WAL + manual checkpoint-aligned flushing (`flush_interval: None`) under tight TM memory (`max_unflushed_bytes = 1.5× l0_sst_size_bytes`) permanently freezes mid-stream on normal writes. | `Settings::validate()` allows `max_unflushed_bytes <= 2 * l0_sst_size_bytes`, while `maybe_apply_backpressure()` double-counts memtable + WAL bytes and never triggers WAL flush (`db.rs:288-395`, `config.rs:943-949`). |

### Flink P1 — Destructive Ops, Rescale Bricks, Filter Loss & I/O Storms (`#11–#17`)

| Flink # | Repro | Severity | Real-World Flink Scenario | Root Cause & Source |
| :---: | :--- | :--- | :--- | :--- |
| **11** | `repro_9` | **CRITICAL — Destructive `dry_run`** | On-call SRE runs S3 GC in "dry-run" preview mode on production to estimate reclaimable space—and accidentally deletes real checkpoints. | `GarbageCollector::run_gc_once()` runs `remove_expired_checkpoints()` and advances `/gc/manifest.boundary` even when every task has `dry_run: true` (`garbage_collector/mod.rs`, `manifest_gc.rs`). |
| **12** | `repro_29` | **HIGH — Union retry bricks path + projection panic** | (A) Multi-hop rescale `parent → (c0, c1) → union` retries after a transient error and permanently fails; (B) exclusive start bound `(Excluded(b"b"), ...)` on rescale projection panics the process. | (A) `build_external_dbs` omits sources with no locally-owned SSTs, breaking `validate_attached_to_external_db` on retry (`manifest/mod.rs:1419-1429`, `clone.rs:117-143`); (B) `SsTableView::new_projected` asserts `Included`/`Unbounded` start (`db_state.rs:124-127`). |
| **13** | `repro_5b` | **HIGH — Permanently disabled S3 GC** | Quiet/low-traffic Flink subtask flushes L0 SSTs but never triggers its first compaction; S3 GC stays permanently disabled and old SSTs pile up forever. | Empty `.compactions` store returns `UNIX_EPOCH` in `compaction_low_watermark_dt()` (`compacted_gc.rs:99-108`). |
| **14** | `repro_14` | **HIGH — Zombie writer after delete** | Operator cancels a job and wipes its S3 state directory while a slow/partitioned TaskManager pod hasn't exited yet; the zombie pod keeps flushing orphaned SSTs into the deleted path. | `Admin::delete_db(true)` never bumps `writer_epoch` to fence active writers before deleting objects (`admin.rs:646-710`). |
| **15** | `repro_30` | **HIGH — Stale manifest after checkpoint + backward `seek()` skips keys** | (A) Flink reads `db.manifest()` right after `create_checkpoint()` and misses the checkpoint just created (plus every next flush suffers a self-inflicted CAS conflict); (B) backward re-seek returns `Ok(())` and silently skips keys. | (A) `write_manifest_update` never syncs `DbState.manifest` (`manifest_writer.rs:769-828`); (B) `DbIterator::seek` never updates cursor position (`db_iter.rs:407-436`). |
| **16** | `repro_24` | **HIGH — `O(N)` sequential S3 GET storm on `seek()`** | Seeking an iterator across a large compacted `SortedRun` (100+ SSTs) to reach a `MapState` prefix or `Timer` timestamp triggers sequential S3 reads of every skipped SST, causing multi-second spikes and cache thrashing. | `SortedRunIterator::seek()` calls `advance_table()` → `iter.init()` inside its skip loop instead of skipping via in-memory `SsTableView` metadata (`sorted_run_iterator.rs:382-399`). |
| **17** | `repro_18` | **MED-HIGH — Silent filter stripping** | Team enables `[KeyGroup\|Key]` prefix bloom filters for fast `MapState` lookups and runs a standalone remote compactor; every compaction silently strips those filters, spiking S3 GET latency/cost. | `AdminBuilder` omits `with_filter_policies` (unlike `CompactorBuilder`), so `Admin::run_compactor()` rewrites SSTs with default `_bf` (`admin.rs:433-495`, `db/builder.rs:1381-1391`). |

### Flink P2 — Cache Warmup, Edge-Input Panics & Admin/Metadata Hygiene (`#18–#23`)

| Flink # | Repro | Severity | Real-World Flink Scenario | Root Cause & Source |
| :---: | :--- | :--- | :--- | :--- |
| **18** | `repro_19` | **MEDIUM — Cold S3 misses after rescale** | Autoscaler scales up for daytime peak, scales back down at night (union DB), and pre-warms local cache; half the merged key-groups silently skip warming and hit S3. | `warm_sst_impl` uses `.find(|v| v.sst.id == *sst_id)`, warming only 1 view of a physical SST referenced across ≥2 disjoint views (`db_cache_manager.rs:19-62`). |
| **19** | `repro_15` | **HIGH — Process panic on edge range** | Edge-case range scan (empty window or `0xFF` key-group boundary where start ≥ end) triggers an uncaught native Rust abort that kills the entire TaskManager JVM across all slots. | `BytesRange::new` asserts `non_empty()` on public `Result`-returning `db.scan(...)` / `snapshot.scan(...)` (`bytes_range.rs:146-149`, `db.rs:941`). |
| **20** | `repro_11` | **HIGH — Flush divide-by-zero kills `Db`** | User sets `BloomFilterPolicy::new(0)` trying to disable bloom filters to save RAM; job runs until first flush crashes the subtask and loses buffered data. | Unvalidated `bits_per_key == 0` produces `filter_bits == 0` → `% filter_bits` panics `l0_sst_close` (`filter_policy.rs:254`, `filter.rs:214`). |
| **21** | `repro_16` | **HIGH — TTL overflow kills `Db`** | Flink job passes `Long.MAX_VALUE` as an "infinite / never expire" TTL sentinel into native TTL; first write panics `writer` and kills the subtask. | `PutOptions::checked_expire_ts` (and `MergeOptions`) comments `// for overflow, we will just assume no TTL` but uses raw `+` instead of `checked_add` (`config.rs:597-609, 634-644`). |
| **22** | `repro_17` | **MED-HIGH — Admin crash on GC race** | Monitoring dashboard or ops script lists compaction history while background GC deletes an old compaction log file. | `Admin::list_compactions` calls `read_compactions` instead of `try_read_compactions` (missing the fix applied to `list_manifests` at `admin.rs:124-142`) (`admin.rs:254-272`). |
| **23** | `repro_20` | **MEDIUM — Metadata wipe + manifest churn** | (A) Operator queries point-in-time recovery timestamps after autoscaler scale-down and gets `None`; (B) JM retry loop deleting an already-deleted checkpoint creates new S3 manifest versions on every retry. | `Manifest::cloned_from_union` starts from empty `ManifestCore::new()` (`manifest/mod.rs:1532-1565`); `Admin::delete_checkpoint` unconditionally returns `Ok(Some(dirty))` (`admin.rs:607-625`). |

*(Note: Source inspection also flagged two additional concurrency/state-machine defects that require white-box harness hooks to reproduce deterministically: `DbState::modify` committing partial mutations on `Err` followed by `try_graceful_cleanup` persisting torn manifests on non-`Fenced` errors at `db_state.rs:942-949` / `manifest_writer.rs:1021-1025`, and `CompactionWorkerHandler::poll_and_claim` destination-collision panic on reclaim at `compaction_worker.rs:254-288` / `compactor_executor.rs:902`. These are noted as open audit items until reproduced end-to-end.)*

---

## 2. Three Caveated Hazards (Real Only Under Narrower Conditions)

| Repro | Real Condition & Scope | Why It Is Caveated (Not a Blanket Bug) |
| :--- | :--- | :--- |
| **`repro_8`** (`clock.rs:58-66`) | (1) `MonotonicClock::now` uses raw `tokio::time::sleep` instead of `SystemClock::sleep` (breaks `MockSystemClock`/DST); (2) NTP lag **> 10 s** passes `Db::open()` then fatally kills `Db` on first `put()`. | **Not triggered by `-5 ms` on a real clock:** `MonotonicClock::now` absorbs up to **10 s** of real-clock lag by sleeping `2×` the lag. *(For real-clock 2 s skew failures, see `repro_28` above.)* |
| **`repro_1`** (`compacted_gc.rs`, `compaction_worker.rs`) | Standalone `CompactionWorker` pod lagging coordinator/GC by **> 10 s** crashes (`InvalidClockTick`), or lagging by **> `min_age` (default 5 min)** lets GC delete in-flight output SSTs. | Under default `compacted_options.min_age = 5 min`, small `20 s` skew does **not** trigger GC deletion. RFC-0029 `sorted_run_ulid_cutoff` also prevents silent manifest corruption on `v0.18.1` (older pre-`0.18.1` deployments remain exposed; `flink-slatedb-poc` upgraded to `0.18.1` at `bd11d1a`). |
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

## 4. Verified Non-Bugs (Checked & Disproved During Audit)

- **Compacting newer `L2(delete k)` without older `L1(put k)` (`compactor_state.rs`):** Live execution confirmed that because `last_compacted_l0_sst_view_id` does not advance past uncompacted `L1`, `merge_writer_and_compactor` preserves `L2` in `L0` rather than resurrecting `k` (though it commits an empty `SR(0)`).
- **`SequenceTracker::insert` (`seq_tracker.rs:101`):** Negative `(ts_secs - last_ts) < 60` returns early (no panic on backward clock steps), and `decode_sequence_tracker` properly restores `last_recorded_ts`.
- **`BlockBuilderV2` (`format/block_v2.rs`) & V2 row codec (`format/row_codec_v2.rs`):** `would_fit` enforces `data.len() <= u16::MAX` even at `Block64Kib`; V2 row codec uses `u32` varints for keys and is shared with WAL (`wal/slatedb/sst_builder.rs`).
- **`SegmentMergeIterator` (RFC-0024 boundaries), `FoyerHybridCache` + `db_cache/serde.rs`, descending iteration, and `GetIterator` tombstone barrier under `MergeOperator`** were verified sound.
