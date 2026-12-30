---
title: "Source Audit: SlateDB Internal Architecture vs. RocksDB & Weak Points as a Flink StateBackend"
category: source
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-30
sources:
  - "slatedb/slatedb local source (HEAD 5918e6f1, v0.18.1-SNAPSHOT, 2026-12-05): slatedb/src/db.rs, db_state.rs, manifest/mod.rs, fence.rs, format/sst.rs, format/block_v2.rs, size_tiered_compaction.rs, compactor.rs, batch_write.rs, config.rs, checkpoint.rs, clone.rs, garbage_collector/compacted_gc.rs, db_cache/foyer.rs, db_cache/foyer_hybrid.rs"
  - "slatedb/slatedb bindings/java & bindings/uniffi/src/"
  - ../topics/rocksdb-architecture-and-flink-fit.md
  - ../topics/streaming-state-dataloss-playbook.md
related:
  - slatedb-gc-and-compactor-audit.md
  - slatedb-dataloss-audit.md
  - flink-slatedb-poc-audit.md
  - ../topics/rocksdb-architecture-and-flink-fit.md
  - stream-engines-rocksdb-vs-hummock.md
  - ../topics/forstdb-architectural-critique.md
  - ../topics/custom-statebackend-design-rfc.md
tags: [source-audit, slatedb, rocksdb, lsm, object-store, foyer, uniffi, state-backend, trade-offs]
---

# Source Audit: SlateDB Internal Architecture vs. RocksDB & Weak Points as a Flink `StateBackend`

Direct source audit of `slatedb/slatedb` (`HEAD 5918e6f1`, `v0.18.1-SNAPSHOT`, `2026-12-05`), comparing its object-store-native Rust LSM architecture against embedded `FRocksDB` and cataloging its 8 concrete weak points as an Apache Flink `StateBackend`.

---

## 1. SlateDB Internal Architecture (Source-Verified)

```text
Write (put / merge / delete / WriteBatch)
  ├──► [Optional WAL SST on S3]  (default ON: flush_interval = 100ms; disable via `wal_disable` feature)
  └──► Active MemTable ──► Immutable MemTable ──► L0 SSTs on S3 (VecDeque<SsTableView>, max 8)
                                                      │ (Size-Tiered Compaction: embedded or RFC-0025 remote)
                                                      ▼
                                                SortedRuns on S3 (compacted: Vec<SortedRun>)
Metadata: Versioned FlatBuffer Manifests on S3 (0000...N.manifest) written via CAS `put_if_not_exists`
Cache:    Foyer RAM / FoyerHybrid RAM+NVMe block cache + optional local mirror (RFC-0034)
```

- **CAS Single-Writer & Compactor Fencing (`fence.rs`, `manifest/mod.rs:94`, `slatedb-txn-obj`):** Every manifest commit uses object-store conditional put (`put_if_not_exists`). Opening a DB bumps `writer_epoch` and writes a 0-byte WAL fence object so zombie writers immediately fail with `Fenced`. Writer owns `l0`; Compactor owns `compacted` `SortedRun`s (`LsmTreeState::merge_writer_and_compactor`).
- **SST V2 Binary Format (`format/sst.rs:27-32`, `format/block_v2.rs`):** `[Prefix-Compressed Data Blocks (restart=16, optional block_alignment + BlockTransformer + compression)] → [Composite Bloom/Pluggable Filter] → [FlatBuffer SsTableIndex] → [Optional SstStats] → [FlatBuffer SsTableInfo] → [10B Footer: 8B meta_offset | 2B version=2]`.
- **Prefix Segments (`RFC-0024`, `manifest/mod.rs:189`):** Optional independent `LsmTreeState` sub-trees per key prefix (`ManifestCore::segments`).
- **Checkpoints & Zero-Copy Multi-Source Projected Clones (`checkpoint.rs`, `clone.rs:46`, `db_state.rs:66-80`):** `create_checkpoint()` pins a manifest snapshot; `create_clone()` creates a new DB referencing `ExternalDb` SSTs via `SsTableView.visible_range: Option<BytesRange>` (`projection_range`) and `segment_filter`, avoiding SST byte copies on split/merge.

---

## 2. SlateDB vs. RocksDB Architecture Comparison

| Dimension | Embedded RocksDB (`FRocksDB 8.10`) | SlateDB (`5918e6f1`, `v0.18.1-SNAPSHOT`) |
|---|---|---|
| **Primary Storage** | Local NVMe SSD (POSIX files) | Cloud Object Store (S3/GCS/Azure via `object_store`, `0` POSIX shim) |
| **Compaction Model** | **Leveled** (`L0 → L1..Lmax`, `~1.11×` steady space amp, 1 SST/level) | **Size-Tiered `SortedRun`s** (multiple runs checked per miss; higher space/read amp; optional remote compactor `RFC-0025`) |
| **Metadata & Fencing** | Local `MANIFEST` WAL; no distributed writer fence | Versioned S3 FlatBuffer manifests with CAS `put_if_not_exists` + `writer_epoch` fencing |
| **Namespace Isolation** | Native **Column Families** (per-CF merge op, TTL filter, memtable) | Single flat keyspace (+ prefix `Segment`s, `RFC-0024`); DB-wide `MergeOperator` / `CompactionFilter` |
| **Memory Control** | Shared slot/TM **`WriteBufferManager` + `LRUCache`** (`1.5×` formula) | Shared `DbCache` (`Foyer`), but **`max_unflushed_bytes` (`1 GiB` default) is strictly per-DB** |
| **Rescale Primitives** | In-place `deleteRange`, `deleteFilesInRanges`, `ingestExternalFile` | No in-place `delete_range`/ingest; uses **multi-source `create_clone()` + `visible_range` projection** (`ExternalDb`) |
| **Java Integration** | Mature JNI (`rocksdbjni`, Java 17+) | **UniFFI + Project Panama FFM** (`java.lang.foreign`, Java 22+); async Rust futures |

---

## 3. Eight Concrete Weak Points as a Flink `StateBackend` (vs. RocksDB)

### A. Hot-Path Performance, Memory & S3 Cost

1. **No Shared `WriteBufferManager` Across Operators (`config.rs:833, 937, 1122`):** While `DbCache` (`Foyer`) can be shared across instances, `max_unflushed_bytes` (default `1 GiB`, validated `> l0_sst_size_bytes = 64 MiB`) is isolated per `Db`. A TaskManager hosting `8` slots × `4` keyed operators runs `32` independent memtable/WAL budgets—causing either container OOMs or forced tiny-L0 S3 upload storms (`FLINK-14484`/`19238`).
2. **S3 Latency & UniFFI Async Friction (`db.rs`, `bindings/java`):** Every `get`/`put`/`scan` is a Tokio `async fn` bridged over UniFFI + Java `java.lang.foreign` (requiring **Java 22+**, incompatible with Java 17 Flink `1.20`/`2.0` fleets). Under Flink's sync `KeyedStateBackend`, any Foyer cache miss stalls the Task mailbox for `30–150 ms` on S3 (vs. `~100 µs` on local NVMe RocksDB); even under Flink 2.0 AEC, every access incurs FFI `ByteBuffer` copies and async future callbacks.
3. **S3 `PUT` Amplification vs. Checkpoint Flush Stalls (`config.rs:1116`, `batch_write.rs:290`):** Default `wal_enabled: true` (`flush_interval = 100 ms`) issues **`10` S3 `PUT`s/sec per keyed subtask** (`10,240` PUTs/sec at `P=256 × 4` ops). Disabling WAL (`wal_disable` Cargo feature + `await_durable: false`) avoids WAL PUTs, **but then every Flink checkpoint must flush L0 SSTs + CAS-write a manifest to S3**, losing RocksDB's O(1) millisecond local POSIX hardlink sync phase.
4. **Size-Tiered Compaction Read/Space Amplification (`size_tiered_compaction.rs`):** Point misses must probe up to `l0_max_ssts` (`8`) + every overlapping `SortedRun` (more Bloom checks and S3 range-`GET`s than RocksDB's leveled 1-SST-per-level bound), and embedded compaction downloads/re-uploads SSTs over S3 unless an external distributed compactor fleet (`RFC-0025`) is operated.

### B. Flink Semantic & Operational Mismatches

5. **No Column Families & Expensive FFI Compaction Callbacks (`manifest/mod.rs`, `compaction_filter.rs`):** Without native CFs, one DB-wide `MergeOperator` (`ListState`) and `CompactionFilter` (State TTL) must demux state-ID prefixes. Calling Java TTL/merge logic from Rust compaction threads crosses FFI on every key—or forces baking Flink-specific Rust codecs into a custom SlateDB build (recreating `FRocksDB`).
6. **GC Split-Brain Risk with Flink JM `SharedStateRegistry` (`garbage_collector/compacted_gc.rs`):** SlateDB runs autonomous GC (`CompactedGcTask`, `WalGcTask`, `ManifestGcTask`) tied to SlateDB checkpoint lifetimes. Bridging that with Flink JM's `SharedStateRegistry` (`CLAIM`/`NO_CLAIM` savepoints, concurrent checkpoint subsumption, HA failover) re-introduces the exact two-owner premature-deletion surface documented in [streaming-state-dataloss-playbook.md](../topics/streaming-state-dataloss-playbook.md).
7. **Multi-Rescale `ExternalDb` Chains Instead of In-Place Clipping (`clone.rs`, `manifest/mod.rs:1635`):** Because SlateDB lacks in-place `delete_range`/`ingestExternalFile`, each rescale creates a new cloned DB path referencing parent `ExternalDb` SSTs via `visible_range`. Repeated rescales (`P1 → P2 → P3`) accumulate cross-DB `ExternalDb` chains requiring full compaction + `detach_gc` before parent paths can be retired.
8. **Pre-1.0 Maturity Gap (`0.18.1-SNAPSHOT`):** Core subsystems (`RFC-0024` segments, `RFC-0025` distributed compaction, `RFC-0035` incremental compaction) are actively evolving—`LsmTreeState::merge_writer_and_compactor` (`manifest/mod.rs:94`) still carries `// todo: this is brittle`—compared to 10 years of Flink RocksDB production hardening (`499` commits, `158` regression tests).
