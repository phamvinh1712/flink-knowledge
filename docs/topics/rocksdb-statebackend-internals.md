---
title: "EmbeddedRocksDBStateBackend Internals (Flink 1.20–2.5)"
category: topic
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-27
sources:
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/state/rocksdb/RocksDBKeyedStateBackend.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/state/rocksdb/RocksDBOperationUtils.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/state/rocksdb/RocksDBListState.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/state/rocksdb/RocksDBMapState.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/state/rocksdb/RocksDBMemoryControllerUtils.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/state/rocksdb/RocksDBResourceContainer.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/state/rocksdb/ttl/RocksDbTtlCompactFiltersManager.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/state/rocksdb/snapshot/RocksDBSnapshotStrategyBase.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/state/rocksdb/RocksDBIncrementalCheckpointUtils.java"
  - ../sources/flink-rocksdb-dataloss-history.md
  - ../sources/flink-rocksdb-perf-history.md
related:
  - statebackend-interface-and-durability.md
  - checkpointing-and-state-overview.md
  - disaggregated-state-and-forst.md
  - ../experiments/rocksdb-full-499/CLUSTER_REPORT.md
  - ../experiments/rocksdb-tests/TEST_BLUEPRINT.md
tags: [rocksdb, internals, lsm, column-family, memory-control, checkpointing, hardlink, ingestdb, ttl, state-backend]
---

# `EmbeddedRocksDBStateBackend` Internals (`Flink 1.20–2.5`)

Source-verified architecture guide to how Apache Flink runs embedded C++ RocksDB inside TaskManagers (`apache/flink` `master` `f3753791160`; applies across `1.20` and `2.0–2.5`).

## 1. Instance & Column Family Topology

Flink runs **one embedded RocksDB instance per keyed operator subtask** on local SSD/NVMe (scoped to `<local_dir>/chk_<id>/<operator_id>` since `FLINK-12296`), mapping **each Flink state descriptor (and each RocksDB timer queue) to its own Column Family**, with WAL disabled and durability delegated strictly to Flink checkpoints.

```mermaid
flowchart TB
    subgraph Slot["TaskManager Slot (1 Shared Off-Heap Managed Memory Budget)"]
        Cache["Shared LRUCache + WriteBufferManager (2-Level Partitioned Index/Filter)"]
        subgraph DB["1 Embedded RocksDB Instance per Keyed Operator Subtask"]
            CF0["CF: default (required placeholder)"]
            CF1["CF: Value / Reducing / Aggregating -> [1-2B KG | Key | NS] : [Val]"]
            CF2["CF: ListState -> [1-2B KG | Key | NS] : [e1,e2,e3] (MergeOp ',')"]
            CF3["CF: MapState -> [1-2B KG | Key | NS | UserKey] : [1B null | Val]"]
            CF4["CF: Timers -> [1-2B KG | Timer] : [] (+ JVM TreeOrderedSetCache head)"]
        end
        Cache --- DB
    end
    DB -->|"O(1) POSIX Hardlinks (Checkpoint.createCheckpoint)"| LocalCP["Local Temp Checkpoint Dir"]
    LocalCP -->|"Parallel Upload New SSTs Only (RocksDBStateUploader)"| Remote["Remote Checkpoint Storage (JM SharedStateRegistry)"]
```

---

## 2. Binary Key Layout & State Type Mapping

Every key starts with a **1-byte (`maxParallelism <= 128`) or 2-byte (`<= 32768`) big-endian `KeyGroup` prefix** (`SerializedCompositeKeyBuilder`). Because RocksDB sorts lexicographically, all keys for a `KeyGroup` sit **contiguously on disk**—unlocking O(1) range-clipping and zero-deserialization `IngestDB` rescaling.

| Flink State Type | RocksDB Key Layout | Value Layout & Access Path | Key Source Evidence |
|---|---|---|---|
| `ValueState` / `ReducingState` / `AggregatingState` | `[KG \| Key \| NS]` | `[SerializedValue]`; `Reducing`/`Aggregating` execute read-modify-write (`get` → UDF → `put`). | `RocksDBValueState`, `RocksDBReducingState`, `RocksDBAggregatingState` |
| `ListState` | `[KG \| Key \| NS]` | Comma-delimited concatenated elements (`DELIMITER = ','`). `add()`/`addAll()` use **`db.merge()`** via C++ `StringAppendOperator` (`MERGE_OPERATOR_NAME = "stringappendtest"`) with **zero read-before-write**. | `RocksDBKeyedStateBackend.java:134`, `RocksDBOperationUtils.java:354`, `RocksDBListState.java:58-192` |
| `MapState` | `[KG \| Key \| NS \| UserKey]` | `[1B nullFlag \| UserValue]`. Point ops touch 1 KV pair; iteration prefetches **`128` entries per JNI crossing** and bounds scans to `[prefix, getPrefixEnd(prefix))` to avoid scanning neighbor tombstones (`FLINK-40584`). | `RocksDBMapState.java:132-181`, `RocksDBOperationUtils.java:138-184` |
| Timers (`ROCKSDB` mode) | `[KG \| SerializedTimer]` | Empty value; sorted natively by RocksDB, wrapped by `RocksDBCachingPriorityQueueSet` (`TreeOrderedSetCache` JVM head cache avoids JNI calls on every watermark). | `RocksDBPriorityQueueSetFactory.java:135-144` |

---

## 3. Off-Heap Managed Memory Control (`RocksDBMemoryControllerUtils.java:47-105`)

Because RocksDB allocates memory in C++ off-heap (outside JVM GC), Flink shares **one `LRUCache` + one `WriteBufferManager`** across all RocksDB instances in a slot (or TaskManager via `RocksDBSharedResourcesFactory`) so multi-operator pipelines stay within container memory limits (`FLINK-14484`, `15692`, `29928`):

- **`1.5×` Write-Buffer Headroom Formula:** `WriteBufferManager` initiates memtable flushes at `1.0×` capacity, but pending flushes temporarily push live memtable usage up to **`1.5×`**. Flink charges `WriteBufferManager` *into* `LRUCache` so block cache evicts automatically to absorb memtables, given managed memory budget $M$ and `writeBufferRatio` $r$ (default `0.5`):
  $$\text{writeBufferManagerCapacity} = \frac{2 \cdot r \cdot M}{3}, \qquad \text{cacheCapacity} = \frac{(3 - r) \cdot M}{3}$$
- **2-Level Partitioned Indexes & Filters (`RocksDBResourceContainer.java:228`):** Enabled via `IndexType.kTwoLevelIndexSearch` (`FLINK-20496`), with `highPriorityPoolRatio` (default `0.1`) reserving a protected slice of `LRUCache` for SST index/bloom blocks.

---

## 4. Write Path, JNI Batching & Native TTL Compaction

1. **WAL disabled everywhere (`RocksDBResourceContainer.java:245`, `RocksDBWriteBatchWrapper.java:132`):** `WriteOptions.setDisableWAL(true)` eliminates wasted local SSD write amplification because Flink recovers from checkpoints, not local WAL (`FLINK-32326`). Shutdown flushes are similarly skipped (`setAvoidFlushDuringShutdown(true)`, `FLINK-33946`).
2. **Buffer reuse & `WriteBatch`:** `DataOutputSerializer` buffers are reused across records (`FLINK-9702`), and bulk operations (restore, `MapState.clear`, migration) batch writes through `RocksDBWriteBatchWrapper` with periodic cancellation checks (`FLINK-35580`).
3. **Zero-JNI C++ TTL Compaction (`RocksDbTtlCompactFiltersManager.java:105-227`):** `StateTtlConfig` prefixes every value with an **8-byte expiration timestamp** (`[8B ts | value]`, `FLINK-10095`). Native `FlinkCompactionFilter` drops expired `Value`/`Map`/fixed-size `List` entries directly in C++ compaction threads (`FLINK-10471`); only variable-length `ListState` invokes Java `ListElementFilter` (passing the user `ClassLoader`, `FLINK-16686`).

---

## 5. Incremental Checkpoints (Hardlink Trick) & Canonical Savepoints

1. **Sync phase on Task mailbox (`RocksDBSnapshotStrategyBase.java:175`):** Calls `Checkpoint.createCheckpoint(localTmpDir)`, which flushes memtables (if needed), copies tiny `MANIFEST`/`CURRENT` files, and creates **O(1) POSIX hardlinks** to every live immutable `.sst` file—freezing a consistent snapshot in milliseconds while live writes resume immediately.
2. **Async phase on I/O pool (`RocksIncrementalSnapshotStrategy`):**
   - Diffs hardlinked `.sst` files against `PreviousSnapshot` (JM-confirmed SSTs, pruned via `pruneFirstCheckpointSstFiles()` after `FLINK-38574`).
   - Uploads **only new `.sst` files** in parallel (`RocksDBStateUploader`, guarded by `tmpResourcesRegistry`, `FLINK-30461`), assigns each a globally unique `PhysicalStateHandleID` (`FLINK-29913`), and delegates lifecycle deletion exclusively to JM `SharedStateRegistry`.
   - Deletes the temporary local hardlink directory (underlying `.sst` inodes persist while referenced by RocksDB).
3. **Small-SST Compaction (`sstmerge/CompactionScheduler`, `FLINK-26050`):** Background manual compactor merges small SSTs accumulated across frequent checkpoints so `TaskDeploymentDescriptor` RPC metadata stays bounded.
4. **Canonical Savepoints (`RocksDBFullSnapshotResources`):** Opens a RocksDB snapshot (`ReadOptions.setSnapshot`) across all CFs and streams keys sorted by `keyGroup` via k-way `RocksStatesPerKeyGroupMergeIterator`—preserving backend portability (`RocksDB ↔ HashMap`) and State Processor API compatibility.

---

## 6. Restore & Rescaling (`RocksDBIncrementalRestoreOperation.java`)

- **Same parallelism / local recovery:** Downloads or hardlinks SSTs and opens RocksDB directly with zero deserialization.
- **Rescaling (`P1 → P2`):**
  1. Picks the handle with highest key-group overlap (`chooseTheBestStateHandleForInitial`) as base DB.
  2. **Key-group clipping (`RocksDBIncrementalCheckpointUtils.java:134`):** Runs `clipDBWithKeyGroupRange()` via `deleteRange` (and optionally `deleteFilesInRange`, `FLINK-34050`) on `[0, startKG)` and `(endKG, maxKG]`.
  3. **Zero-deserialization `IngestDB` merge (`FLINK-31238`, `L414`):** Opens each remaining handle in a temp DB with `setDisableAutoCompactions(true)` (`FLINK-38415`), exports clean SSTs via `checkpoint.exportColumnFamily()`, and ingests them directly via `ingestExternalFile()`. Only handles containing mixed out-of-range keys fall back to key-by-key `RocksIteratorWrapper` + `WriteBatch` copying.

---

## 7. Known Operational Limits & Mined History Links

- **Historical data-loss & silent-corruption census (`499` commits):** [RocksDB Historical Data-Loss Bugs](../sources/flink-rocksdb-dataloss-history.md) · [499-Commit Cluster Report](../experiments/rocksdb-full-499/CLUSTER_REPORT.md)
- **10-year performance, OOM & native-leak lessons:** [RocksDB Performance & Resource Fixes](../sources/flink-rocksdb-perf-history.md)
- **Regression test blueprint (`158` tests, `24` `must_have`):** [RocksDB Regression Test Blueprint](../experiments/rocksdb-tests/TEST_BLUEPRINT.md)
