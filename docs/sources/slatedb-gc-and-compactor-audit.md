---
title: "Source Audit: SlateDB Garbage Collector & Compactor Internals vs. RocksDB for Flink"
category: source
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-30
sources:
  - "slatedb/slatedb local source (HEAD 5918e6f1, v0.18.1-SNAPSHOT, 2026-12-05): slatedb/src/garbage_collector.rs, garbage_collector/compacted_gc.rs, garbage_collector/wal_gc.rs, garbage_collector/manifest_gc.rs, garbage_collector/compactions_gc.rs, garbage_collector/detach_gc.rs, garbage_collector/filter.rs, wal/slatedb/gc.rs, compactor.rs, compactor_executor.rs, compaction_worker.rs, compactor_state.rs, size_tiered_compaction.rs, compaction_filter.rs, config.rs"
  - slatedb-architecture-and-flink-fit.md
  - slatedb-dataloss-audit.md
  - flink-slatedb-poc-audit.md
  - ../topics/rocksdb-statebackend-internals.md
  - ../topics/streaming-state-dataloss-playbook.md
related:
  - slatedb-architecture-and-flink-fit.md
  - slatedb-dataloss-audit.md
  - flink-slatedb-poc-audit.md
  - ../topics/rocksdb-statebackend-internals.md
  - ../experiments/rocksdb-config-bench.md
tags: [source-audit, slatedb, garbage-collector, compactor, size-tiered, rocksdb, flink, state-backend]
---

# Source Audit: SlateDB Garbage Collector & Compactor Internals vs. RocksDB for Flink

Direct source audit of `slatedb/slatedb` (`HEAD 5918e6f1`, `v0.18.1-SNAPSHOT`) covering the `GarbageCollector` and `Compactor` / `CompactionWorker` subsystems and detailing their **10 concrete weak points** (`5` GC + `5` Compactor) as an Apache Flink `StateBackend` compared to `EmbeddedRocksDBStateBackend` (`FRocksDB`).

## 1. Architecture Summary: SlateDB vs. Embedded RocksDB

| Mechanism | Embedded RocksDB (in Flink) | SlateDB (`v0.18.1-SNAPSHOT`) |
|---|---|---|
| **Deletion / GC** | O(1) local `unlink()` when in-process `Version` refcount reaches `0`; JM `SharedStateRegistry` is sole owner of S3 checkpoint deletes | **6 periodic S3 `LIST`→`DELETE` tasks** (`DEFAULT_INTERVAL = 600s`, `DEFAULT_MIN_AGE = 300s`, `GC_DELETE_CONCURRENCY = 8`) + autonomous `remove_expired_checkpoints()` before every tick (`garbage_collector.rs:76-83, 344`) |
| **Compaction Strategy** | **Leveled** (`L0 → L1..Lmax`, `~1.11×` steady space amp, 1 SST checked per level) | **Size-Tiered only** (`min_compaction_sources = 4`, `max_compaction_sources = 8`, `include_size_threshold = 4.0`, `sorted_run_consolidation_threshold = 0` off; `config.rs:1572-1580`) |
| **Coordination & State** | Local C++ mutex + TM-wide thread pool & `RateLimiter` | Per-DB CAS state machine over `.manifest` + `.compactions` (`poll_interval = 5s`, `commit_compacted_interval = 1s`, worker `compactions_poll_interval = 5s`, `heartbeat_interval = 10s`, reclaim `30s`; `config.rs:1338, 1502`) |
| **Compaction I/O Path** | Local NVMe read/write + optional `bottommost_compression = ZSTD` | Remote S3 download (`cache_blocks = false`, `bytes_to_fetch = 2 MiB × max_fetch_tasks = 4` = `~8 MiB` read-ahead per SST iterator) → re-upload `max_sst_size = 256 MiB` SSTs (`compactor_executor.rs:341-351`, `config.rs:1510`) |
| **Per-State Hooks** | Native per-CF C++ `FlinkCompactionFilter` + `StringAppendOperator` + `DeleteFilesInRange` + `CompactRange` | Single DB-wide `CompactionFilter` (experimental `compaction_filters` feature) & `MergeOperator`; no Column Families (`compaction_filter.rs:6-10`) |

## 2. How SlateDB's Garbage Collector Works (`garbage_collector/`)

Each DB runs up to 6 independent ticker-driven tasks (`GarbageCollector`, `garbage_collector.rs:76-152`), each calling `remove_expired_checkpoints()` (CAS manifest write) prior to collection:

1. **`ManifestGcTask` (`manifest_gc.rs:94-155`):** Lists all `.manifest` objects, preserves the latest + checkpoint-referenced IDs, advances `gc/manifest.boundary` via conditional overwrite (`If-Match`) when `boundary_files_enabled = true`, and deletes older manifests.
2. **`CompactionsGcTask` (`compactions_gc.rs:119-165`):** Lists `.compactions` snapshots, preserves the latest, advances `gc/compactions.boundary`, and deletes older files past `min_age`.
3. **`WalGcTask` (`Regular` & `Fence`, `wal_gc.rs`, `wal/slatedb/gc.rs:163-189`):** Computes referenced WAL ID ranges from the latest manifest (`[replay_after_wal_id, ∞)`) and checkpoint manifests (`(replay_after_wal_id, next_wal_sst_id)`). `Regular` deletes `size > 0` WAL SSTs outside those ranges; `Fence` targets zero-byte fence objects and defaults to **`dry_run = true`** (`config.rs:1808-1812`).
4. **`CompactedGcTask` (`compacted_gc.rs:197-249`):** Reads `.compactions` + latest manifest via `CompactorStateReader::read_view()` (ordering `.compactions` before active manifests to avoid deleting uncommitted compaction outputs), computes:
   $$t_{\text{cutoff}} = \min(\text{now} - \text{min\_age},\; t_{\text{compaction\_low\_watermark}},\; t_{\text{newest\_l0}})$$
   then lists all compacted SSTs in the bucket prefix and deletes any SST with ULID timestamp `< cutoff_dt` not in `active_ssts`.
5. **`DetachGcTask` (`detach_gc.rs:22-182`):** Checks `manifest.external_dbs` for entries whose `sst_ids` is empty in both the current manifest and every checkpoint-referenced manifest; deletes `final_checkpoint_id` on the parent DB first (parent-first for crash idempotency), then removes the `ExternalDb` entry from the clone's manifest.

## 3. Five GC Weak Points for Flink (vs. RocksDB)

1. **Autonomous checkpoint expiry + two-owner split-brain (`garbage_collector.rs:344-386`):** SlateDB GC autonomously mutates the manifest to expire checkpoints by wall-clock TTL and deletes S3 SSTs based on DB-local `min_age`, clashing with Flink JobManager's `SharedStateRegistry` (retained checkpoints, `CLAIM`/`NO_CLAIM` savepoints, HA failover). RocksDB never deletes remote checkpoint files.
2. **Dead subtask / retired generation orphan leak (`detach_gc.rs:22-39`):** Reclaiming parent SSTs after a Flink rescale (`P1 → P2`) requires: (a) child compaction rewriting 100% of parent SSTs, (b) old child checkpoints expiring, (c) child `DetachGcTask` deleting the parent's `final_checkpoint_id`, and (d) **parent's GC running**. Because Flink terminates old subtasks and retires generation dirs after rescales/restarts, nobody runs embedded GC on dead parent paths—leaking S3 storage indefinitely unless an external cluster-wide path-discovery GC fleet is deployed.
3. **S3 `LIST` + `If-Match` boundary storm scaled by `P × operators` (`compacted_gc.rs:230-241`, `manifest_gc.rs:94-135`, `config.rs:1709-1724`):** At `P = 256 × 4` keyed operators = `1,024` DBs, every 10-minute GC cycle executes thousands of S3 directory `LIST`s across `manifest/`, `compactions/`, `compacted/`, `wal/` plus conditional `If-Match` `.boundary` writes (which fail on stores without `If-Match`), vs. RocksDB's O(1) in-process `unlink()`.
4. **Silent retention traps bloat S3 storage (`compacted_gc.rs:99-108`, `config.rs:1322, 1806-1812`):**
   - Every compactor manifest commit pins a **`15-minute`** `checkpoint_lifetime` (`default_compactor_checkpoint_lifetime()`).
   - If a DB has never completed a compaction (empty `.compactions`), `compaction_low_watermark_dt()` returns `UNIX_EPOCH`, **disabling all compacted SST GC**.
   - `wal_fence_options` defaults to `dry_run = true` (due to split-brain bug `#1672`), leaking zero-byte fence objects across every failover forever.
5. **Timestamp-watermark GC fragility (`compacted_gc.rs:197-225`):** Protecting in-flight uploads via ULID/wall-clock cutoffs rather than atomic refcounts already caused **4 critical data-loss bugs** (`#1657`, `#1071`, `#1028`, `#984`) in SlateDB's own history ([SlateDB Data-Loss Audit](slatedb-dataloss-audit.md)).

## 4. How SlateDB's Compactor Works (`compactor.rs`, `compaction_worker.rs`, `size_tiered_compaction.rs`)

- **Two-phase CAS protocol (`RFC-0025`, `compactor_state.rs:256-310`):** `Submitted → Scheduled ↔ Running → Compacted → Completed | Failed`. Coordinator (`CompactorEventHandler`) owns `compactor_epoch`, validates and promotes `Submitted → Scheduled`, reclaims silent workers after `worker_heartbeat_timeout = 30s`, and commits `Compacted → Completed` by writing `.manifest` first and `.compactions` second.
- **Worker execution (`compactor_executor.rs:321-790`):** Splits large compactions into up to `max_subcompactions = 4` disjoint key ranges (`RFC-0028`), streams inputs over S3 with `cache_blocks = false`, chains `MergeIterator → MergeOperatorIterator → RetentionIterator → optional CompactionFilterIterator`, supports range-level resume via `ResumingIterator`, and rolls output SSTs at `max_sst_size = 256 MiB`.
- **Optional experimental incremental commit (`RFC-0035`, `compactor.rs:1032-1055`, `config.rs:1289-1305`):** Disabled by default (`enable_experimental_incremental_compaction = false`), applies only to SR-to-SR compactions reusing an input run (never L0), commits at most once per `60s`.

## 5. Five Compactor Weak Points for Flink (vs. RocksDB)

1. **Size-Tiered-only compaction → higher read/space amp & slow post-rescale cleanup (`size_tiered_compaction.rs:297-340`, `config.rs:1572-1580`):** Point misses probe up to `8` L0s + every overlapping `SortedRun` (multiplying S3 range-`GET`s vs. RocksDB's Leveled 1-SST-per-level bound). With `sorted_run_consolidation_threshold = 0` (disabled by default), post-rescale out-of-range parent keys and expired tombstones sit uncompacted until `4` similarly-sized runs (`include_size_threshold = 4.0`) accumulate—vs. RocksDB Flink `2.0` (`FLINK-35581`) reclaiming `-52%` disk in `2s` via `deleteFilesInRange` + async `compactRange` ([RocksDB Config Bench](../experiments/rocksdb-config-bench.md)).
2. **Strict single-L0-compaction limit → writer stalls & checkpoint timeouts (`compactor.rs:1321-1337`, `config.rs:818-830`):** To prevent `#1459` (out-of-order L0 watermark loss), SlateDB allows **at most 1 active L0 compaction per tree**, and `CompactionRequest::Full` explicitly excludes L0 (`compactor.rs:148-153`). Coupled with `5s` coordinator poll + `5s` worker poll dispatch latency, bursty Flink checkpoints fill `l0_max_ssts = 8` and hard-stall writes.
3. **Zero TaskManager-wide CPU/RAM/I/O isolation across subtasks (`config.rs:1338-1350, 1460-1515`, `compactor_executor.rs:341-351`):** Each keyed subtask embeds its own coordinator + worker (`max_concurrent_compactions = 4`, `max_subcompactions = 4`, `~8 MiB` read-ahead per input SST iterator, `256 MiB` SST builders, `1–5s` S3 polling, `10s` CAS heartbeats) with zero shared TM thread pool or `RateLimiter`. Hosting `16` subtasks per TM causes severe CPU/RAM/network contention unless a separate external `RFC-0025` compactor fleet is operated.
4. **No per-state (Column Family) TTL filter, merge op, or bottommost ZSTD (`compaction_filter.rs:6-10, 159-174`, `config.rs:1490-1515`):** `CompactionFilter` is experimental, applies DB-wide (no Column Families), explicitly warns *"snapshot consistency may be affected"*, and requires per-key FFI callbacks for Java Flink TTL/serializers (unlike RocksDB's per-CF C++ `FlinkCompactionFilter`). SlateDB also lacks RocksDB's `bottommost_compression = ZSTD` tier (`-34%` disk / `-38%` checkpoint size in our Docker benchmark).
5. **Remote S3 compaction bandwidth + `256 MiB` output SSTs + high bug concentration (`config.rs:1510`):** Every compaction re-downloads full input SSTs from S3 (`cache_blocks = false`) and re-uploads `256 MiB` SSTs (`4×` RocksDB's `64 MiB`, `128×` rescale-optimal `2 MiB` SSTs), hurting rescale clipping granularity and network/S3 cost. Furthermore, `10/19` (`53%`) of SlateDB's mined data-loss bugs and `5` top silent-corruption classes originate in Compactor + GC (`#1459`, `#1657`, `#1672`, `#2132`, `#2134`, `#2194`, `#1071`, `#1028`, `#984`, `#1372`).
