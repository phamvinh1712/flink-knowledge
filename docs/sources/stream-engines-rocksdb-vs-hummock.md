---
title: "Industry Comparison: Stream Processing Engines Using RocksDB vs. RisingWave Hummock"
category: source
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: medium
last_verified: 2026-12-29
sources:
  - "Apache Kafka Streams KIP-1035 (StateStore-managed changelog offsets) & KIP-892 (transactional state stores)"
  - "Apache Spark Structured Streaming 3.5 / 4.0 RocksDBStateStoreProvider docs"
  - "Apache Samza, ksqlDB, Quix Streams (rocksdict), Faust state store docs"
  - "RisingWave Hummock & Foyer architecture docs (Meta Service, HummockVersion, Shared Buffer, Compactor, vnode)"
  - ../topics/rocksdb-architecture-and-flink-fit.md
  - ../topics/forstdb-architectural-critique.md
  - ../sources/flink-42064-s3-metadata-storm-audit.md
related:
  - risingwave-hummock-dataloss-audit.md
  - slatedb-architecture-and-flink-fit.md
  - ../topics/rocksdb-architecture-and-flink-fit.md
  - ../topics/rocksdb-statebackend-internals.md
  - ../topics/forstdb-architectural-critique.md
  - ../topics/custom-statebackend-design-rfc.md
tags: [rocksdb, hummock, risingwave, kafka-streams, spark, samza, forst, state-backend, comparison]
---

# Industry Comparison: Stream Processing Engines Using RocksDB vs. RisingWave Hummock

Comparative architecture survey of how major stream processing engines adopt or reject embedded RocksDB, followed by a structural comparison of **Flink RocksDB**, **Flink ForStDB (`2.0–2.4`)**, and **RisingWave Hummock**.

---

## 1. Stream Processing Engines Using RocksDB (The Local-SSD Era)

| Engine | RocksDB Role | Durability & Recovery Model | Key Difference vs. Apache Flink |
|---|---|---|---|
| **Apache Kafka Streams** *(+ **ksqlDB**)* | Default persistent state store (`1` DB per task/partition) | Compacted **Kafka changelog topics** (`KIP-1035` stores offsets inside RocksDB; `KIP-892` transactional buffers avoid full wipe on EOS crash) | No S3/DFS snapshots—replays Kafka changelogs (mitigated by standby replicas); parallelism fixed to input Kafka partition count. |
| **Apache Spark Structured Streaming** | Opt-in `RocksDBStateStoreProvider` (production standard for large state in Spark `3.5–4.0`) | Incremental **changelog + snapshot** files persisted to S3/HDFS per micro-batch | Micro-batch execution (`stateStore` versioned per batch); **cannot rescale shuffle partitions** on an existing checkpoint directory. |
| **Apache Samza** *(LinkedIn)* | Default local KV state store (pioneered the embedded RocksDB pattern) | Compacted **Kafka changelog topics** (+ host-affinity YARN scheduling) | Uses Kafka changelogs + host affinity rather than distributed Chandy-Lamport barriers and shared SST checkpoints. |
| **Quix Streams** | Default per-partition store (`rocksdict` bindings in Python) | Compacted **Kafka changelog topics** | Python-native Kafka stream processor mirroring the Kafka Streams partition-local model. |
| **Faust** *(Robinhood / `faust-streaming`)* | Default backend for distributed Python `Table`s | Compacted **Kafka changelog topics** | Same partition-pinned local RocksDB + Kafka changelog pattern in Python. |

*(Note: **Apache Storm** uses RocksDB only internally for Nimbus metrics indexing, not for general operator state.)*

### Notable Engines That Deliberately Avoided RocksDB

1. **RisingWave (Rust):** Built **Hummock**—a custom S3-native LSM engine with isolated Compactor nodes and **Foyer** hybrid RAM+NVMe cache (no POSIX-on-S3 shim).
2. **Arroyo (Rust):** Checkpoints hot in-memory/Parquet state directly to object storage to avoid RocksDB tuning and local-SSD lifecycle management.
3. **Google Cloud Dataflow:** Uses Google's proprietary **Windmill** distributed state/shuffle service over managed persistent disks.
4. **Materialize / Feldera (Rust):** Built on `Differential Dataflow` / `DBSP` with custom persistence/spill layers tailored to incremental view maintenance.

---

## 2. Flink RocksDB vs. Flink ForStDB (`2.0–2.4`) vs. RisingWave Hummock

| Dimension | Flink + RocksDB (`1.20–2.5`) | Flink + ForStDB (`2.0–2.4`) | RisingWave + Hummock |
|---|---|---|---|
| **Storage Engine Core** | Embedded C++ `FRocksDB` on local NVMe | Forked C++ RocksDB + Java POSIX-on-S3 shim (`ForStFlinkFileSystem`) | Purpose-built Rust LSM written directly for S3 (`0` POSIX shim) |
| **Metadata / SST Catalog** | Local `MANIFEST` + JM `SharedStateRegistry` | Local `MANIFEST` + TM `FileMappingManager` + JM `SharedStateRegistry` | **Single authority:** central **Meta Service** (`HummockVersion` MVCC via gRPC) |
| **S3 `HEAD`/`LIST` on Open** | None (downloads SSTs to local SSD first) | **`10N + 1` serial `HEAD`s** (`FLINK-42064`, global `synchronized`) | **`0` S3 `HEAD`/`LIST` calls** (Meta distributes exact SST IDs, ranges & sizes) |
| **Compaction Location** | Local on TaskManager (steals CPU/IOPS) | Still local on TaskManager (`FLIP-430` absent in `2.4.0`) | **Isolated stateless Compactor nodes** (zero compute hot-path interference) |
| **Local NVMe Role** | Primary DB (`ENOSPC` crashes job; `2.66×` savepoint spikes) | `FileBasedCache` (fills down to `256 MiB`, sync double-write) | **Foyer** async hybrid RAM + NVMe block cache (disposable; fast cache recovery) |
| **Rescale & Failover** | Downloads `2×–3.2×` SST handles; stalls on GB download | Re-references SSTs, but `NO_CLAIM` forces `64 KB` TM byte-copies; no async compact | **Sub-second metadata pointer swap** (`vnode` reassignment; `0` bytes copied on compute) |

### How Hummock Solves Flink's Audited Structural Flaws

1. **Eliminates `FLINK-42064` S3 metadata storms:** Never emulates POSIX over S3; Meta pushes compact `HummockVersion` diffs directly to compute nodes, avoiding `listStatus()` / per-SST `HEAD` RPCs.
2. **Eliminates TM↔JM ownership split-brain (`~70%` of Flink data-loss bugs):** Compute nodes and Compactors are strictly append-only and never delete SSTs; Meta garbage-collects SSTs only when zero active `HummockVersion`s or pinned snapshots reference them.
3. **Eliminates TM compaction stalls & rescale disk bloat:** Dedicated Compactor nodes compact L0/split SSTs off the compute hot path and trigger proactive **block cache refilling** so hot keys do not cold-miss post-compaction.
4. **Eliminates local-SSD `ENOSPC` & download stalls:** `vnode` (Flink `KeyGroup` equivalent) reassignment happens on a barrier with zero file downloads; **Foyer** simply evicts cold blocks if local NVMe fills.
5. **Eliminates JNI/C++ native-leak impedance mismatch:** Compute, Hummock, and Foyer run in a single Rust memory/async runtime without per-record JNI serialization or `glibc`/JNI descriptor leaks (`FLINK-39753`, `39923`).

### Where Hummock Loses (Real Trade-Offs vs. Flink RocksDB)

1. **S3 API & Compaction Bandwidth Costs:** Flushing shared buffers to S3 on fast barriers plus Compactors reading/rewriting SSTs over S3 drive higher object-store `PUT`/`GET` bills on high-churn workloads.
2. **Cold-Cache Tail Latency (`100–300 ms`):** Working sets that miss RAM + Foyer NVMe cache (cold random-key joins or immediate post-rescale cold cache) pay S3 `GET` latencies `~100×` slower than local NVMe RocksDB (`~100 µs`).
3. **Heavier Stateful Cluster Footprint:** Requires operating and HA-securing a central **Meta Service** (etcd/SQL) plus a **Compactor** fleet alongside compute nodes.
4. **SQL-Only Scope:** Tightly coupled to RisingWave's Rust SQL/MV engine rather than exposing a general-purpose JVM/DataStream `StateBackend` API (`KeyedProcessFunction`, custom timers, side outputs).
