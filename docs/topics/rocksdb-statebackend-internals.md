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
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/state/rocksdb/snapshot/RocksNativeFullSnapshotStrategy.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/state/rocksdb/snapshot/RocksDBFullSnapshotResources.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/state/rocksdb/RocksDBIncrementalCheckpointUtils.java"
  - ../sources/flink-rocksdb-dataloss-history.md
  - ../sources/flink-rocksdb-perf-history.md
related:
  - rocksdb-architecture-and-flink-fit.md
  - statebackend-interface-and-durability.md
  - checkpointing-and-state-overview.md
  - disaggregated-state-and-forst.md
  - ../experiments/rocksdb-full-499/CLUSTER_REPORT.md
  - ../experiments/rocksdb-tests/TEST_BLUEPRINT.md
tags: [rocksdb, internals, lsm, column-family, memory-control, checkpointing, hardlink, ingestdb, ttl, disk-sizing, autoscaling, state-backend]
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
  3. **Zero-deserialization `IngestDB` merge (`FLINK-31238`, `L414`, active in `Flink 2.0+` only via `FLINK-35581` / `0cde81ab266`):** Opens each remaining handle in a temp DB with `setDisableAutoCompactions(true)` (`FLINK-38415`), exports clean SSTs via `checkpoint.exportColumnFamily()`, and ingests them directly via `ingestExternalFile()`. Only handles containing mixed out-of-range keys fall back to key-by-key `RocksIteratorWrapper` + `WriteBatch` copying. *(In Flink `1.19–1.20`, `useIngestDbRestoreMode` was hardcoded to `false` by commit `268a30802ed`.)*

### Why SST Files Are Not Cleaned Up During Rescale (`1.20–2.5`)

By default, `clipDBWithKeyGroupRange()` **deletes zero SST files** because **both** reclamation options in `RocksDBConfigurableOptions.java` default to **`false`**:

1. **Logical range tombstones only (`RocksDBIncrementalCheckpointUtils.java:205-218`):** With `state.backend.rocksdb.rescaling.use-delete-files-in-range` (`L330–L335`) set to `false`, `db.deleteFilesInRanges()` is skipped and only `db.deleteRange()` executes—writing range tombstones into the memtable/L0 while **100% of pre-rescale SSTs remain on local disk**. Because out-of-range key-groups receive zero new writes, cold bottom-level SSTs (L3–L6) do not compact naturally.
2. **Boundary-straddling SSTs survive even with `use-delete-files-in-range = true` (`FLINK-34050`):** `db.deleteFilesInRanges(..., false)` only drops an SST whose entire `[smallestKey, largestKey]` lies strictly inside a deleted range; any L0 or bottom-level SST overlapping even one owned key-group cannot be dropped and stays until compacted.
3. **Remote checkpoint S3/DFS pinning (`SharedStateRegistryImpl`):** On `P = 1 → N` scale-out, all `N` subtasks re-reference the same pre-rescale `PhysicalStateHandleID` SSTs. JM deletes a shared SST only when `lastUsedCheckpointID < lowestCheckpointID` across **every** subtask—so one cold subtask pins the entire pre-rescale dataset on remote storage alongside post-rescale SSTs.
4. **Back-to-back rescale cliff (`allInRange() == false`):** If a second rescale runs before stale SSTs compact out, `checkSstDataAgainstKeyGroupRange()` fails `allInRange()` and forces fallback from `IngestDB` to slow key-by-key `RocksIteratorWrapper` + `WriteBatch` copying.

| Config Key (`RocksDBConfigurableOptions`) | Default | Active In | Effect & Trade-Off |
|---|---|---|---|
| `state.backend.rocksdb.rescaling.use-delete-files-in-range` | `false` (`L333`) | **`1.20+`** | Drops strictly out-of-range non-overlapping SSTs during clipping (`FLINK-34050`); still leaves L0/bottommost SSTs that overlap even 1 owned key-group. |
| `state.backend.rocksdb.incremental-restore-async-compact-after-rescale` | `false` (`L326`) | **`2.0+` ONLY** | **Silent no-op in Flink `1.19–1.20`:** `GlobalConfiguration` loads `true` with no warning, but `RocksDBIncrementalRestoreOperation.<init>` hardcodes `this.asyncCompactAfterRescale = false` (`iconst_0`, commit `268a30802ed`). Activated in **`Flink 2.0+`** by `FLINK-35581` (`0cde81ab266`), running `createAsyncRangeCompactionTask()` (`RocksDBIncrementalCheckpointUtils.java:240-310`, `compactRange(kForceOptimized)`) over out-of-range intervals. *(Not implemented in `flink-statebackend-forst` on `master` `f3753791160`.)* |
| `state.backend.rocksdb.compaction.filter.periodic-compaction-time` | `30d` | **`1.20+`** | Forces periodic compaction of cold SSTs even without new writes (the only config-only SST reclamation lever on `Flink 1.20`). |

### Estimating Local Disk Allocation When Rescaling (`KeyGroupRangeAssignment` + `RocksDBIncrementalRestoreOperation`)

Because Flink downloads every intersecting old subtask handle in **full** before clipping—and leaves 100% of SSTs on disk under default flags—naive `S_total / P_new` sizing under-provisions disk by **2.4×–3.2×** on non-multiple rescales.

#### Universal Closed-Form Theorem (Any $P_{\text{old}}$, $P_{\text{new}}$, Any Slots $s$)

Given pre-rescale total RocksDB state $S_{\text{total}}$, hottest single old subtask's total RocksDB size across all stateful operators in one slot $S_{\max}$ (or $\alpha \cdot S_{\text{total}} / P_{\text{old}}$), `taskmanager.numberOfTaskSlots` $= s$, $s' = \min(s, P_{\text{new}})$, and local recovery flag $L \in \{0, 1\}$:

1. **Compute exact key-group geometry (`KeyGroupRangeAssignment.java:105-106`, for $M \gg P$):**
   $$g = \gcd(P_{\text{old}}, P_{\text{new}}), \qquad q = \left\lfloor \frac{P_{\text{old}}}{P_{\text{new}}} \right\rfloor, \qquad r = P_{\text{old}} \bmod P_{\text{new}}$$
   - **Cluster-wide handles downloaded:** $H_{\text{total}} = P_{\text{old}} + P_{\text{new}} - g$, so $D_{\text{cluster,default}} = H_{\text{total}} \cdot \frac{S_{\text{total}}}{P_{\text{old}}}$.
   - **Worst-case handles per single subtask ($k_{\max}$):** $q$ if $r = 0$; $q + 1$ if $0 < r \le g$; $q + 2$ if $r > g$ (with exactly $r - g$ subtasks hitting $q + 2$, and the rest hitting $q + 1$).
   - **Exact worst-case handles on ONE TaskManager (`s` slots/TM):**
     $$H_{\text{TM,max}}(s) = \begin{cases} s' \cdot q & \text{if } r = 0 \\ s' \cdot (q + 1) & \text{if } 0 < r \le g \\ s' \cdot (q + 1) + \min(s',\; r - g) & \text{if } r > g \end{cases}$$

2. **Target live state & safe per-TaskManager volume (+25% OS/FS margin):**
   $$S_{\text{live}} = S_{\max} \cdot \frac{P_{\text{old}}}{P_{\text{new}}}, \qquad D_{\text{TM,default}}(s) = H_{\text{TM,max}}(s) \cdot S_{\max}$$
   $$D_{\text{TM,safe}}(s) = \Big(H_{\text{TM,max}}(s) \cdot S_{\max} + s' \cdot (1 + L) \cdot S_{\text{live}}\Big) \cdot 1.25$$

#### Worked Example: `500 GB` State (`P = 5`, $S_{\max} = 100\text{ GB}$, `maxParallelism = 128`, `L = 0`)

| Target `P` | $g, q, r$ | Straddling Subtasks ($r - g$) | Cluster Download | Safe TM Volume (`s = 1`) | Safe TM Volume (`s = 2`) | Safe TM Volume (`s = 4`) |
|---:|---|---:|---:|---:|---:|---:|
| **`6`** | `1, 0, 5` | `4 / 6` | **`1,000 GB`** (`2.0×`) | `355 GB` | `710 GB` | `1,415 GB` |
| **`7`** | `1, 0, 5` | `4 / 7` | **`1,100 GB`** (`2.2×`) | `340 GB` | `680 GB` | `1,355 GB` |
| **`8`** | `1, 0, 5` | `4 / 8` | **`1,200 GB`** (`2.4×`) | `330 GB` | `660 GB` | `1,315 GB` |
| **`10`** *(exact multiple)* | `5, 0, 5` | **`0 / 10`** | **`1,000 GB`** (`2.0×`) | **`190 GB`** | **`375 GB`** | **`750 GB`** |

#### Multi-Slot Contention Rules (`s >= 2`)
- **Boundary-subtask pairing:** Flink's scheduler does not prevent up to $\min(s', r - g)$ straddling subtasks from sharing one TaskManager; enable `cluster.evenly-spread-out-slots: true`.
- **IOPS & compaction overlap (`s >= 3`):** Each slot runs its own RocksDB instance per keyed operator; with `incremental-restore-async-compact-after-rescale: true`, all `s` instances compact simultaneously on one SSD, making the full $+s' \cdot S_{\text{live}}$ spike overlap in real time.
- **Per-slot memory split (`FLINK-19238`) & NIC saturation:** Default `SLOT_SHARED_MANAGED` divides TM managed memory by `s` (risking `arenaBlockSize > mutableLimit` tiny-SST storms if memory isn't scaled with `s`), and `checkpoint.transfer.thread.num` multiplies concurrent download streams by `s×` per TM.

### Sizing Local Disk from Total Checkpoint Size (Normal Ops vs. Rescaling)

Size each TaskManager's local RocksDB disk to $\max(M_{\text{normal}} \cdot B_{\text{steady}},\; M_{\text{rescale}} \cdot B_{\text{new}})$, derived from **`Full Checkpoint Data Size`** ($C$)—**never** `Checkpointed Data Size` (which reports only the single-checkpoint incremental delta):

1. **Checkpoint-to-disk mapping:**
   - **Incremental checkpoints (`execution.checkpointing.incremental: true`):** $C \approx 1.0\times$ total live compressed RocksDB SST disk in steady state *(immediately after a rescale without compaction, shared pre-rescale SSTs are counted per referencing subtask, overstating unique live bytes—cross-check with `rocksdb_total_sst_files_size`)*.
   - **Canonical savepoints ($C_{\text{canon}}$):** Raw serialized KV entries without SST indexes, bloom filters, or tombstones (uncompressed unless `execution.checkpointing.snapshot-compression: true`); live RocksDB disk is typically `0.6×–1.2×` $C_{\text{canon}}$.
   - **Per-TM baseline ($B$):** Include per-subtask skew $\alpha$ from **Flink UI → Checkpoints → Subtask Details** (summed across all stateful operators sharing a slot):
     $$S_{\max} = \alpha \cdot \frac{C}{P}, \qquad B = \min(s, P) \cdot S_{\max}$$

2. **Normal-operation headroom breakdown (additive over `1.0×` $B$ live SSTs, verified on `1.20–2.5`):**

| Mechanism | Source Mechanism | Extra Local Disk (of $B$) | Why It Spikes |
|---|---|---:|---|
| **Leveled compaction** | RocksDB C++ background compaction | **`+0.3×` to `+0.5×`** *(bursts `+1.0×`)* | Rewriting bottommost level (~90% of DB) holds old + new SSTs until unlink. |
| **Incremental checkpoint** | `RocksDBSnapshotStrategyBase.java:175` (`Checkpoint.createCheckpoint`) | **`+0.1×` to `+0.3×`** | O(1) POSIX hardlinks cost `0 B` at sync; extra disk accumulates only when live compaction unlinks SSTs while async upload pins hardlinks. |
| **Native savepoint** | `RocksNativeFullSnapshotStrategy.java:149-234` | **`+0.5×` to `+1.0×`** | Hardlinks pin **100%** of SSTs for the entire full upload duration while live compaction rewrites SSTs underneath. |
| **Canonical savepoint** | `RocksDBFullSnapshotResources.java:130` (`db.getSnapshot()`) | **`+0.3×` to `+0.8×`** | Native C++ RocksDB snapshot blocks compaction from dropping overwritten/deleted key versions until the full key-group scan completes. |
| **`local-recovery: true`** | `RocksDBSnapshotStrategyBase.java:236-246, 324-345` | **`+0.3×` to `+1.0×`** | Persistently pins hardlinks to the last completed checkpoint until the next checkpoint completes. |
| **OS / FS reserve** | ext4 / XFS / NVMe fragmentation & `ENOSPC` margin | **`× 1.25`** | Keeps disk utilization $\le 80\%$. |

- **Normal-ops sizing tiers (including `× 1.25` FS reserve):** **`2.0×–2.5×` $B$** (standard incremental CP, no local recovery, rare/short savepoints) · **`3.0×–3.5×` $B$** (regular native/canonical savepoints **or** `local-recovery: true`) · **`3.5×–4.0×` $B$** (both long savepoints **and** `local-recovery: true` under heavy write churn).

3. **Scale-up & scale-down headroom multipliers (from $C$, assuming `L = 0`; add `+1.25×` $B_{\text{new}}$ when `local-recovery: true`):**

| Scenario | Rescale Geometry | Safe TM Disk vs. **New** $B_{\text{new}}$ | Safe TM Disk vs. **Old** $B_{\text{old}}$ | Controlling Bound |
|---|---|---:|---:|---|
| **Scale-Up (exact $m\times$ multiple)** e.g. `5 → 10` ($m=2$) | $r = g$, `0` straddlers | **`3.75×` $B_{\text{new}}$** (`(m+1)·1.25`) | **`1.88×` $B_{\text{old}}$** | **Normal ops wins** — existing `2.5× B_old` TM volumes absorb a `2×` scale-up without resize. |
| **Scale-Up (non-multiple)** e.g. `5 → 6, 7, 8` | $r > g$, up to $2$ handles/slot | **`4.25× – 5.25×` $B_{\text{new}}$** | **`3.3× – 3.6×` $B_{\text{old}}$** | **Rescale peak wins** — boundary subtasks download `2×` full old handles and retain dead SSTs. |
| **Scale-Down (exact divisor)** e.g. `10 → 5` ($d=2$) | $r = 0$, `0` out-of-range waste | **`2.5×` $B_{\text{new}}$** | **`5.0×` $B_{\text{old}}$** | **Zero rescale waste** — matches normal ops on the larger $B_{\text{new}}$. |
| **Scale-Down (non-divisor)** e.g. `8 → 5` | $r > g$, up to $q+2$ handles/slot | **`3.3× – 3.6×` $B_{\text{new}}$** | **`5.3× – 5.8×` $B_{\text{old}}$** | **Rescale peak wins** — `8 → 5` downloads `3` full handles per boundary subtask (`1.88×` live state pre-compaction). |

#### Quick Cheat Sheet (`P = 6`, Even Keys, Standard Incremental Checkpoints, `local-recovery: false`)

| Scenario | Full Checkpoint | Slots per TM | Number of TMs | Disk per TM | Total Disk (All TMs) |
|---|---:|---:|---:|---:|---:|
| **Normal ops** (`P = 6`, no rescale) | `500 GB` | `2` | `3` | **`420 GB`** | **`1,260 GB`** (`2.5×` CP) |
| **Clean scale-up** (`6 → 12`, exact `×2`) | `500 GB` | `2` | `6` | **`315 GB`** | **`1,890 GB`** (`3.8×` CP) |
| **Messy scale-up** (`6 → 8`, `+1` TM) | `500 GB` | `2` | `4` | **`575 GB`** | **`2,300 GB`** (`4.6×` CP) |
| **Clean scale-down** (`12 → 6`, exact `÷2`) | `500 GB` | `2` | `3` | **`420 GB`** | **`1,260 GB`** (`2.5×` CP) |
| **Messy scale-down** (`8 → 6`, `-1` TM) | `500 GB` | `2` | `3` | **`525 GB`** | **`1,575 GB`** (`3.2×` CP) |

- **How `Disk per TM` is built:** `(Live Data on 1 TM + Dead Rescale SSTs + Compaction Room) × 1.25` (25% free buffer). Every TM gets the same uniform volume size, so `Total Disk (All TMs) = Number of TMs × Disk per TM`.
- **If using frequent savepoints or `local-recovery: true`:** Add **`+165 GB` / TM** for `P = 6` normal ops (`585 GB` / TM, `1,755 GB` total), or **`+105` to `+210 GB` / TM** for rescale rows.
- **Empirical Docker validation (`flink:1.20-java17` & `flink:2.0-java17`, `~200–234 MB` incompressible state, `2` slots/TM):** See [Live Docker RocksDB Disk-Sizing Benchmark](../experiments/rocksdb-disk-sizing-bench.md) — every measured `Peak × 1.25` landed inside these allocations (within `5–6%` on savepoints+churn [`178 MB` peak = `2.66×` live] and `6 → 12` defaults [`95.5 MB`/TM]). On **`Flink 2.0`** with async compaction enabled, `6 → 12` spiked briefly to **`112.7 MB`/TM** (`+47%` over `P = 6`) and dropped to **`42.4 MB`/TM** (`248.3 MB` total, `199.8 MB` clean CP) within **`2s`** (`1,186–2,261 ms`).

#### Autoscaling & Disk-Pressure Safety (Flink Kubernetes Operator + Ephemeral Volumes)

The Flink Kubernetes Operator Autoscaler (`job.autoscaler.*`) scales **only on CPU / throughput / source backlog** (plus optional RAM tuning via `job.autoscaler.memory.tuning.enabled`)—it has **no native disk-space trigger**. Attempting to scale parallelism up when local TM disks are already `70–80%` full triggers an **`ENOSPC` crash loop**: our Docker benchmark proved that a non-multiple scale-up (`6 → 8`) spikes local TM disk **`+81%`** during restore (`76.8 MB → 139.4 MB`), and even a clean `×2` scale-up (`6 → 12`) rises to `95.5 MB`/TM and stays pinned without post-rescale compaction.

**Why `pvc-autoresizer` does NOT work with Kubernetes Ephemeral Volumes (`emptyDir`, CSI ephemeral, or `ephemeral.volumeClaimTemplate`):**
- `emptyDir` / local NVMe and CSI ephemeral volumes have **no PVC object** to expand and cannot resize live.
- Generic ephemeral volumes (`ephemeral.volumeClaimTemplate`) tie the generated PVC strictly to the Pod lifecycle; even if a CSI driver allowed live expansion, Flink recreates TaskManager pods from `FlinkDeployment.spec.taskManager.podTemplate` on the very next restart/rescale, **reverting every TM back to the original small template size** (and several CSI drivers block online expansion on ephemeral PVCs altogether).

**3 working production patterns for Kubernetes ephemeral volumes:**

1. **Same-parallelism volume bump via `FlinkDeployment` CR (zero rescale bloat — best when backed by `ephemeral.volumeClaimTemplate` or resizable `emptyDir` quota):** At **`60–65%`** disk used (Prometheus `kubelet_volume_stats_used_bytes` / `container_fs_usage_bytes`), patch `spec.taskManager.podTemplate` to a larger storage request (`×1.5–2`) while keeping parallelism `P` unchanged. Flink restarts TM pods cleanly with larger volumes and restores at **`1.0×` live state** with zero dead-SST rescale bloat.
2. **Early exact `×2` horizontal scale-up (`P → 2P`, required on fixed-size node NVMe `emptyDir`):** Trigger externally at **`≤ 45%`** disk used (never `70–80%`), strictly double parallelism (`P → 2P`, never non-multiples like `6 → 8`).
   - **On Flink `2.0+`:** Enable `use-delete-files-in-range: true` + `incremental-restore-async-compact-after-rescale: true` so dead SSTs compact away automatically after restore.
   - **On Flink `1.20` (CRITICAL GOTCHA):** `incremental-restore-async-compact-after-rescale: true` is **hardcoded `false`** (`268a30802ed`) and silently ignored, and `state.backend.rocksdb.compaction.filter.periodic-compaction-time` YAML is **also ignored until `Flink 2.1+`** (`FLINK-37668`, `7b5936b515f`)! To reduce disk per TM on `1.20`, use `use-delete-files-in-range: true` + modestly smaller `target-file-size-base` (`16–32 MB`, `-32%` in Docker with zero compaction IOPS), rescale via a **Canonical Savepoint** (`formatType: CANONICAL`), or call `ColumnFamilyOptions.setPeriodicCompactionSeconds()` inside a custom `RocksDBOptionsFactory`.
3. **Mandatory RocksDB cleanup + `job.autoscaler` guards** (if `job.autoscaler.enabled: true`, it will choose non-multiple steps like `6 → 8`, so size ephemeral volumes for the **Messy Scale-Up** tier [`~4.6×` target live/TM] or exclude state-bound vertices via `job.autoscaler.vertex.exclude.ids`):
   ```yaml
   state.backend.rocksdb.rescaling.use-delete-files-in-range: true
   state.backend.rocksdb.incremental-restore-async-compact-after-rescale: true
   state.backend.rocksdb.metrics.total-sst-files-size: true
   state.backend.rocksdb.metrics.estimate-live-data-size: true
   cluster.evenly-spread-out-slots: true
   job.autoscaler.stabilization.interval: 15m
   job.autoscaler.scale-up.grace-period: 30m
   job.autoscaler.metrics.window: 15m
   ```

#### Disk-Reduction Tuning Matrix (Audited Across Flink / FRocksDB / RocksDB & Docker-Verified)

Full source analysis in [RocksDB Disk-Reduction Config Audit](../sources/rocksdb-disk-reduction-config-audit.md) and isolated 13-run Docker measurements in [RocksDB Disk-Reduction Config Benchmark](../experiments/rocksdb-config-bench.md):

| Config / JNI Knob | Effective Versions | Docker-Measured Impact | Primary Trade-Off / Recommendation |
|---|---|---|---|
| **`setBottommostCompressionType(ZSTD)`** *(keep `LZ4` on upper levels)* | `1.20+` (`RocksDBOptionsFactory`) | **`-34%` disk, `-38%` CP, `-18%` peak** (`A2`) | **Recommended default** for JSON/text/protobuf state; minor cold-read CPU (`+12%` miss read), no benefit on random/pre-compressed bytes. |
| **`maxManifest=1MB`, `manifestPrealloc=64KB`** | `1.20+` (`RocksDBOptionsFactory`) | **`-98.4%` manifest disk** (`8,192 → 128 KB`, `A6`) | **Recommended** whenever TMs host many slots × stateful operators (`4 MB` saved per RocksDB instance). |
| **`use-delete-files-in-range: true` + `async-compact-after-rescale: true`** | **`2.0+`** (`async-compact` hardcoded `false` in `1.20`) | **`-52%` cluster disk on `6 → 12`** (`B2`) | **Recommended on Flink `2.0+`**; brief post-restore compaction CPU/IOPS spike before halving steady disk. |
| **`use-ingest-db-restore-mode: true`** | **`2.0+`** (hardcoded `false` in `1.20`) | **`-15%` restore peak/TM on `12 → 6`**, `-33%` SSTs (`B5`) | **Recommended on Flink `2.0+`** for scale-down / multi-handle merges via zero-copy `ingestExternalFile` hardlinks. |
| **`use-delete-files-in-range: true` + smaller `target-file-size-base`** (`16–32 MB`) | `1.20+` | **`-32%` cluster disk, `-27%` TM peak** (`B3`, `0` compaction IOPS) | **Best Flink `1.20` rescale lever**; beats `SstPartitioner(1B)` (`B4a`, `-30%` at `6.7×` SSTs because L0 flushes bypass `SstPartitioner`). |
| **`compaction.level.use-dynamic-size: true`** | `1.20+` (overridden `false` at `RocksDBResourceContainer.java:391`) | Steady `~1.11×` cap on large multi-level DBs *(deferred compaction `+15%` on tiny `65 MB` burst in `A1`)* | Enable only on large steady-state DBs (`>> max-size-level-base`). |
| **`periodic-compaction-time`** (`setPeriodicCompactionSeconds`) | YAML **`2.1+`** (`FLINK-37668`); JNI `1.20+` | `+25%` write latency at aggressive `8s` (`A3`) | Use coarse intervals (`12h–3d`) only when cold TTL tombstones or post-rescale SSTs otherwise stay uncompacted. |
| **Avoid:** `BlobDB`, `OptimizeFiltersForHits`, tiny `maxCompactionBytes`, `restore-overlap-fraction-threshold: 1.0` | `1.20–2.5` | `+52%` to `+167%` miss-read latency (`A4`/`A5`) | `BlobDB` re-uploads 100% of `.blob` files every incremental checkpoint (`RocksIncrementalSnapshotStrategy.java:421`); `restore-overlap-fraction-threshold: 1.0` still picks handle `0` (`RocksDBIncrementalCheckpointUtils.java:492`). |

---

## 7. Known Operational Limits & Mined History Links

- **Historical data-loss & silent-corruption census (`499` commits):** [RocksDB Historical Data-Loss Bugs](../sources/flink-rocksdb-dataloss-history.md) · [499-Commit Cluster Report](../experiments/rocksdb-full-499/CLUSTER_REPORT.md)
- **10-year performance, OOM & native-leak lessons:** [RocksDB Performance & Resource Fixes](../sources/flink-rocksdb-perf-history.md)
- **Regression test blueprint (`158` tests, `24` `must_have`):** [RocksDB Regression Test Blueprint](../experiments/rocksdb-tests/TEST_BLUEPRINT.md)
