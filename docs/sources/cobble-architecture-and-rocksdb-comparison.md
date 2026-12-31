---
title: "Source Audit: Cobble Internal Architecture & Weak Points vs. RocksDB"
category: source
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-31
sources:
  - "cobble-project/cobble local source (HEAD e71ec73c, v0.6.0, 2026-12-30, 753 commits): Cargo.toml, README.md, cobble/Cargo.toml, cobble/src/lib.rs, config.rs, config/options.rs, db.rs, db_builder.rs, sst/compression.rs, sst/format.rs, wal/mod.rs, ttl.rs, governance.rs, file/atomic_replace.rs, file/opendal_fs.rs, compaction/mod.rs, compaction/policy.rs, compaction/executor.rs, compaction/remote.rs, compaction/dedicated_compactor.rs, write_batch.rs, merge_operator.rs, tool/snapshot_cleanup.rs, cobble-binding/cobble-java/Cargo.toml"
  - ../topics/rocksdb-architecture-and-flink-fit.md
  - slatedb-architecture-and-flink-fit.md
  - ../topics/streaming-state-dataloss-playbook.md
related:
  - cobble-dataloss-audit.md
  - slatedb-architecture-and-flink-fit.md
  - slatedb-gc-and-compactor-audit.md
  - ../topics/rocksdb-architecture-and-flink-fit.md
  - ../topics/streaming-state-dataloss-playbook.md
tags: [source-audit, cobble, rocksdb, lsm, rust, opendal, foyer, jni, state-backend, trade-offs]
---

# Source Audit: Cobble Internal Architecture & Weak Points vs. RocksDB

Direct source audit of `cobble-project/cobble` (`HEAD e71ec73c`, `v0.6.0`, `2026-12-30`, `753` commits; founded by Apache Flink PMC / ForStDB lead Zakelly), evaluating its Rust LSM architecture and cataloging **10 source-verified weak points** compared to embedded **RocksDB** (`FRocksDB`/upstream `rocksdb`).

## 1. Architecture Summary: Cobble vs. RocksDB vs. SlateDB

| Dimension | Embedded RocksDB (`FRocksDB 8.10`) | SlateDB (`v0.18.1-SNAPSHOT`) | Cobble (`v0.6.0`, `e71ec73c`) |
|---|---|---|---|
| **Storage Model** | Local NVMe SSD (POSIX) | S3/Object Store native (`0` POSIX shim) | Hybrid local disk + remote S3/OSS/HDFS via OpenDAL (`VolumeDescriptor` tiers) |
| **Compaction** | Leveled (`~1.11×` space amp) | Size-Tiered only (single L0 at a time) | **Leveled** (`RoundRobin` default, `MinOverlap`, `ScorePriority`); Local, Remote TCP, or Dedicated process |
| **Namespaces / Schemas** | Column Families (raw bytes) | Single flat keyspace (+ prefix Segments) | **Column Families** + typed multi-column schemas + online schema evolution + SST/Parquet dual format |
| **Compression** | None, Snappy, LZ4, Zlib, **ZSTD** (+ bottommost ZSTD) | None (default), Snappy, LZ4, Zlib, ZSTD | **`None` and `Lz4` ONLY** (`lz4_flex`; no ZSTD/Snappy/Zlib) |
| **Block Cache & Write Buffers** | Shared TM `LRUCache` + `WriteBufferManager` | Shared Foyer `DbCache`; per-DB `max_unflushed_bytes` | Per-DB Foyer hybrid cache + per-DB `MemtableManager` (no cross-DB sharing); adaptive `Skiplist`/`Hash`/`Vec` memtable |
| **WAL & Durability** | Always-on incremental `fdatasync` WAL | Default-on S3 WAL SST (`100ms` PUTs) | **Off by default (`wal_enabled = false`)**; when on, per-5ms/4MiB immutable file via `rename` (S3 `copy`+`delete`) |
| **Distributed Fencing** | Local `flock()` + JM `SharedStateRegistry` | S3 CAS `put_if_not_exists` + `writer_epoch` | `FileManifestLockProvider` (`create_dir`, explicit `TODO`); **no CAS fencing on S3** |
| **Java Binding** | Mature JNI (`rocksdbjni`, Java 17+) | UniFFI + Panama FFM (**Java 22+ only**) | Standard Rust **JNI (`jni 0.21`, Java 17+ compatible)** |

## 2. Core Engine Weak Points vs. RocksDB

1. **No ZSTD / Snappy / Zlib compression (`sst/compression.rs:11-20`, `config.rs:648-652`):** Cobble only implements `SstCompressionAlgorithm::{None, Lz4}` (`lz4_flex`). It lacks RocksDB's ZSTD and `bottommost_compression = ZSTD` (which saved `-34%` local disk and `-38%` checkpoint size in our [RocksDB Config Bench](../experiments/rocksdb-config-bench.md)).
2. **No cross-DB shared `BlockCache` or `WriteBufferManager`, plus stop-the-world `reconfigure_memory()` (`db_builder.rs:21-72`, `db.rs:483-511`, `opendal_fs.rs:483-490`):** Unlike RocksDB's TM-wide `LRUCache`, `WriteBufferManager`, thread pool, and `RateLimiter`, every Cobble `Db` allocates an isolated `MeteredBlockCache`, `MemtableManager`, and multi-thread Tokio runtime per `OpendalFileSystem` volume. Calling `reconfigure_memory()` takes `begin_exclusive_access()`, draining and rejecting all reads/writes/scans until resizing finishes.
3. **Non-atomic batch writes + no Transactions, `DeleteRange`, or custom `CompactionFilter` (`db.rs:956-983`, `write_batch.rs:49-53`, `compaction/executor.rs:115-160`):** Batch APIs explicitly document *"an error can leave an applied prefix"* (no all-or-nothing rollback). Cobble also lacks RocksDB's transaction layer (`Optimistic`/`PessimisticTransactionDB`), general `DeleteRange` tombstones (only prefix-ordered `truncation_cursors` for priority queues), and user-defined `CompactionFilter` callbacks (only built-in TTL, truncation cursor, and schema transform).
4. **Off-by-default WAL (`wal_enabled = false`) with per-5ms file creation & S3 copy+delete `rename()` (`config.rs:25-27, 667`, `wal/mod.rs:170, 212-222, 286, 650-665`, `opendal_fs.rs:537-560`):** Crash recovery loses memtables since the last snapshot unless WAL is explicitly enabled on a dedicated `Wal` volume. When enabled, `WalWriter` serializes appends behind a single `Mutex`, flushes a new temp file every `5ms` or `4 MiB` via `fs.rename()` (falling back to S3 `copy` + `delete`), and `begin_snapshot_barrier()` blocks all new writes while draining the WAL.
5. **Hazardous out-of-the-box read defaults (`config.rs:621-642`):** Defaults ship with `sst_bloom_filter_enabled = false`, `sst_partitioned_index = false`, and `compaction_policy = RoundRobin` (not `ScorePriority`), causing high point-miss read amplification if not tuned.

## 3. Distributed Safety, Operations & Maturity Weak Points vs. RocksDB

1. **No real distributed writer fencing on S3 & offline-only snapshot GC (`governance.rs:51-116`, `file/atomic_replace.rs:1-6`, `tool/snapshot_cleanup.rs:28-33, 98-100`):** `FileManifestLockProvider` uses `fs.create_dir()` with an explicit `TODO: Replace with distributed lock for multi-node deployments`—non-atomic on S3—and `atomic_replace` assumes an externally enforced single writer with zero CAS `put_if_not_exists` / epoch fencing. `prune_shard_snapshot`, `cleanup_shard_snapshot`, and `cleanup_global_snapshot` have no distributed fencing and strictly require offline maintenance (*"No writer, reader, or compactor may be active"*).
2. **Blocking `runtime.block_on()` + extra `stat()` (`HEAD`) on every `OpendalFileSystem::open_read()` (`opendal_fs.rs:483-502, 577-610`):** Every `FileSystem` trait call blocks the calling OS thread on a per-volume Tokio runtime, and `open_read()` issues a synchronous `op.stat(path)` (`HEAD`) before opening every reader—unlike RocksDB's direct local POSIX `pread`/`io_uring`.
3. **Unauthenticated raw TCP remote compaction with lock-step protocol (`compaction/remote.rs:44-50`):** `RemoteCompactionServer` speaks plain `TcpStream` (no TLS/mTLS/auth) with `CURRENT = MIN_COMPATIBLE = 5` (*"Endpoints must be upgraded together"*), preventing rolling upgrades unless switching to `CompactionMode::Dedicated` (`1s` shared-storage polling).
4. **High feature-interaction complexity surface (`config.rs:554`, `compaction/policy.rs:193-211`, `db.rs:145`):** Combining SST + Parquet + VLOG + Schema Evolution + Adaptive Memtables + 3 Compaction Modes + Multi-Volume Tiering introduces sharp interactions: Parquet lacks block checksums (`config.rs:554`), VLOG disables zero-copy TTL/truncation file drops (`compaction/policy.rs:193, 211`), and WAL replay does not persist bucket rescale topology changes (`db.rs:145`).
5. **Pre-1.0 maturity & bus factor (`Cargo.toml:17`, `README.md:119`):** `v0.6.0` (`753` total commits, `edition 2024`, 1 listed primary maintainer) vs. RocksDB's 12+ years of Meta/industry battle-testing, crash fuzzers, ops tooling (`ldb`/`sst_dump`), and 10 years of Flink hardening (`499` commits, `158` regression tests).
