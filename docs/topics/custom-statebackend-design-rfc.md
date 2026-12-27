---
title: "RFC: Cloud-Native Custom Flink StateBackend Architecture"
category: topic
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-27
sources:
  - ../sources/flink-statebackend-interface-audit.md
  - ../sources/flink-rocksdb-dataloss-history.md
  - ../sources/flink-rocksdb-perf-history.md
  - ../sources/forst-vs-rocksdb-bug-gap-audit.md
  - ../sources/flink-42064-s3-metadata-storm-audit.md
  - ../experiments/rocksdb-full-499/CLUSTER_REPORT.md
  - ../experiments/forst-commits/CLUSTER_REPORT.md
  - ../experiments/aec-commits/CLUSTER_REPORT.md
  - ../experiments/forst-2.4-correctness-repros.md
related:
  - statebackend-interface-and-durability.md
  - forstdb-architectural-critique.md
  - disaggregated-state-and-forst.md
  - checkpointing-and-state-overview.md
tags: [rfc, architecture, custom-state-backend, cloud-native, lsm, object-storage, durability, testing]
---

# RFC: Cloud-Native Custom Flink `StateBackend` Architecture

> **Evidence Foundation:** Synthesized from `702` diff+Jira-classified Flink commits (`499` RocksDB + `139` ForSt + `97` AEC, deduplicated), `436` classified Java tests (`128` `must_have`), `22` audited Flink runtime interfaces, and `5/5` executable `2.4.0` correctness reproducers.

## 1. Core Architectural Thesis

Our empirical census proved a sharp asymmetry:
- **Flink's async execution model (`flink-runtime/asyncprocessing`) is sound:** only `14 / 97` (`14.4%`) bug density, zero bugs since Jan 2025.
- **ForStDB's POSIX-on-S3 RocksDB fork is the reliability liability:** `58 / 139` (`41.7%`) bug density (**2.9× AEC**, **2.25× RocksDB's data-loss rate**), `5` live unported RocksDB bugs from copy-paste fork drift, and unfixed `O(P × N × L)` S3 `HEAD` storms (`FLINK-42064`).
- **Embedded RocksDB's operational wall is local disk + TM compaction:** ~70% of RocksDB data-loss bugs occurred at the TM↔JM incremental SST ownership boundary, while perf/OOM incidents stemmed from off-heap leaks, tombstone scans, small-SST RPC bloat (`FLINK-26050`), and local rescale rewrites.

**Proposal:** Build an **Object-Store-Native Segmented LSM `StateBackend`** that plugs cleanly into **both** Flink's sync `AbstractKeyedStateBackend` (V1) and async `AsyncKeyedStateBackend` (V2 / AEC), speaking **immutable remote segments + atomic manifests directly** — with **zero POSIX filesystem shim**, **zero TM-side deletion of shared objects**, **zero synchronous double-writes**, and **first-class `CANONICAL` + `NATIVE` savepoints**.

---

## 2. Eight Non-Negotiable Design Axioms (Backed by Mined History)

| # | Axiom | Historical Failure Class Eliminated |
|---|---|---|
| **1** | **Zero POSIX Shim on Object Storage** — Read/write immutable segments via manifest `(objectId, byteSize, keyGroupRange, checksum)` + ranged `GET`. **Never** call `listStatus`/`exists`/`rename` on S3/GCS. | Eliminates `FLINK-37437` (×6), `38567`, `40931`, `37442`, and `FLINK-42064` (`768k` S3 `HEAD` storm). |
| **2** | **Single JM-Authoritative Ownership** — Every uploaded segment gets a globally unique immutable `PhysicalStateHandleID` (UUIDv7). TM discards **only** unconfirmed/pre-ACK uploads via `tmpResourcesRegistry`; once registered with JM `SharedStateRegistry`, TM **never** deletes remote objects. Prune re-uploaded segments from older confirmed bases; treat `NO_CLAIM` handles as strictly immutable; serialize external handles as absolute paths. | Eliminates `FLINK-25395`, `26985`, `29913`, `38574`, `39964`, `37686`, and `FileMappingManager.giveUpOwnership()` split-brain. |
| **3** | **Publish-After-Durable-Close Read-Through Cache** — Local NVMe acts strictly as an **immutable block/segment read cache** (and optional async spill), populated **only after** `close()` + checksum verification succeeds. No synchronous double-write on flush. | Eliminates ForSt `CachedDataOutputStream` publish-before-close corruption (`2.4.0` reproducer), `FLINK-37628`, and local write-amplification double-tax. |
| **4** | **Key-Group-First Layout + Value-Prefixed TTL** — Store every key as `[2B keyGroup \| keyBytes \| namespaceBytes \| userKeyBytes]` and every TTL value as `[8B expireTs \| nullFlag \| valueBytes]`. Every prefix scan natively enforces `[prefix, nextPrefix)` upper bounds with isolated `ReadOptions`. | Unlocks O(1) manifest range-clipping & zero-deserialization rescale (`FLINK-21321`, `31238`), eliminates tombstone storms & inherited seek bugs (`FLINK-40584`, `17800`), and enables zero-deserialization TTL compaction (`FLINK-10095`, `10471`). |
| **5** | **Decoupled Compaction + Small-Segment Coalescing** — Flush TaskManager memtables directly to immutable L0 segments on object storage (no local WAL — `FLINK-32326`, no shutdown flush — `FLINK-33946`). Offload LSM compaction to stateless compaction workers (or strictly rate-limited background compactor) that merge small L0s so checkpoint manifests stay `O(log N)`. | Eliminates TM 10×–30× compaction CPU/IOPS stalls (`FLIP-430` gap) and `FLINK-26050` Akka/Pekko frame-size crashes. |
| **6** | **Single Slot/TM Off-Heap Memory Budget + Arena `ResourceGuard`** — One shared `OpaqueMemoryResource` per slot/TM (`isManaged = true`), enforcing `arenaBlockSize < mutableLimit` (`FLINK-19238`) and 2-level partitioned indexes (`FLINK-20496`). Every native/off-heap handle lives in one `ResourceGuard` and is freed even if a snapshot is cancelled before starting. | Eliminates `FLINK-14484`, `15692`, `29928`, `35556`, `21986`, `39753`, `39923`, `5146`, `40327`, `40952`. |
| **7** | **Single Storage Engine & Wire Format for Sync V1 + Async V2 + Defensive `object-reuse` Copy** — Both `KeyedStateBackend` and `AsyncKeyedStateBackend` share one wire codec, one manifest format, and one `StateMetaInfoSnapshot` serializer. Under `AsyncKeyedStateBackend`, defensively copy mutable keys/records when `ExecutionConfig.isObjectReuseEnabled()` before queuing into AEC. Support `CANONICAL` savepoints via streaming key-group merge iterator. | Eliminates `FLINK-37552`/`37419` sync↔async incompatibility, `FLINK-36338`/`36364` key-context corruption, `2.4.0` `object-reuse` overwrite, and ForSt canonical-savepoint lock-in. |
| **8** | **Strict Error Propagation & Cancellation-Aware Parallel I/O** — Never treat `iterator.isValid() == false` as clean EOF without checking error status (`FLINK-9373`); never swallow `clear()` errors (`FLINK-26852`); await all worker futures before cleaning temp dirs on cancel (`FLINK-36108`) and preserve the first root-cause exception (`FLINK-39998`); enforce cancellation checks on every batch write (`FLINK-35580`). | Eliminates silent snapshot truncation, masked `FileNotFoundException`s, and 30s TM shutdown kills on cancel. |

---

## 3. Target System Architecture

```mermaid
flowchart LR
    subgraph TM["TaskManager (Per Subtask / Slot)"]
        API["Sync V1 (AbstractKeyedStateBackend) & Async V2 (AEC + Defensive Copy)"]
        Codec["Single Wire Codec: [2B KeyGroup | Key | NS | UserKey] + [8B TTL | Val]"]
        Mem["Slot-Shared MemTable + Hot Timer Heap Cache + Prefetched MapState Iter"]
        Cache["Immutable NVMe Block Cache (Publish-After-Close + Checksum)"]
        API --> Codec --> Mem
        Mem -->|"Async Flush Immutable L0 Segment"| Obj
        Mem <-->|"Cache Hit"| Cache
        Cache <-->|"Ranged GET (0 HEAD/LIST)"| Obj
    end

    subgraph Storage["Object Storage (S3 / GCS / OSS)"]
        Obj["Immutable SST Segments (UUIDv7 PhysicalStateHandleID)"]
        Man["Checkpoint Manifests (objectId, size, keyGroupRange, checksum, StateMetaInfo)"]
    end

    subgraph Control["Control Plane & Offloaded Compaction"]
        JM["JobManager SharedStateRegistry (Sole Deletion Authority)"]
        Comp["Stateless Compaction Workers (Merge Small L0s + Drop Expired TTL)"]
    end

    Mem -.->|"syncPrepareResources(): Freeze Immutable Manifest Ref"| JM
    Comp <-->|"Read Immutable L0 -> Write Compacted L1+"| Obj
    Comp -.->|"Publish Compacted Manifest Epoch"| Man
    JM -->|"GC Unreferenced Objects (lastUsed < lowestCP && created > highestNotClaimed)"| Obj
```

---

## 4. Flink Runtime Integration Surface

Implement the minimal, clean SPI documented in [StateBackend Interface Audit](../sources/flink-statebackend-interface-audit.md):

1. **Factory (`MyStateBackend` + `MyStateBackendFactory` + `ConfigurableStateBackend`):**
   - `supportsNoClaimRestoreMode() = true` (segments are strictly immutable).
   - `supportsSavepointFormat(CANONICAL) = true` and `supportsSavepointFormat(NATIVE) = true`.
   - `supportsAsyncKeyedStateBackend() = true` (optional in Phase 1; fallback `AsyncKeyedStateBackendAdaptor` works automatically if `setCurrentKeyAndKeyGroup()` is overridden).
   - `createOperatorStateBackend(...)` → delegate directly to `DefaultOperatorStateBackendBuilder`.
2. **Snapshot Lifecycle (`SnapshotStrategyRunner` + `MySnapshotStrategy`):**
   - **`syncPrepareResources(chkId)` (Mailbox thread, sub-ms):** Freeze current mutable MemTable into an immutable MemTable + snapshot current manifest epoch + copy `kvStateInformation` metadata (`FLINK-8699`) + acquire `ResourceGuard.Lease`. **Zero blocking remote I/O on the mailbox thread.**
   - **`asyncSnapshot(resources)` (I/O pool):** Flush frozen MemTable as one immutable L0 segment (UUIDv7) to checkpoint `shared/`, write exclusive metadata (`KeyedBackendSerializationProxy` + manifest with `StateMetaInfoSnapshot` for all states including unaccessed states — `FLINK-11094`), register uploaded handles with `tmpResourcesRegistry`, and return `IncrementalRemoteKeyedStateHandle` (with `PhysicalStateHandleID`s). On `CANONICAL` savepoint, stream sorted `[keyGroup | key | ns | val]` via `FullSnapshotResources` with bounded `[prefix, nextPrefix)` iterators.
   - **ACK / Abort / Subsume:** Rely on `AsyncCheckpointRunnable.declineWithoutDiscard()` on ACK RPC failure; on `notifyCheckpointComplete(chkId)`, update confirmed-base map and run `pruneFirstCheckpointSstFiles()` (`FLINK-38574`).
3. **Zero-`HEAD` Rescale & Restore Protocol:**
   - **Restore (no rescale):** Load manifest directly from `KeyedStateHandle` (`0` `listStatus`, `0` `HEAD`). Populate in-memory segment table with exact `(objectId, byteSize, keyGroupRange)` from manifest. Start serving immediately with lazy ranged `GET`s + read-through NVMe block cache.
   - **Scale-out (`P1 → P2`):** Attach parent manifest segments whose `keyGroupRange` intersects target `keyGroupRange`, attaching a virtual key-group clip filter `[minKG, maxKG]` at read time — **zero temp DBs, zero `deleteRange` tombstones, zero SST copy**. Background compaction later strips out-of-range keys physically.
   - **Scale-in (`P1 → P2`):** Merge multiple non-overlapping subtask manifests into one virtual L0/L1 manifest table (same `PhysicalStateHandleID`s remain immutable until compaction merges them) — **zero `IngestDB` temp DB opens, zero `FLINK-38415` auto-compaction hazards, zero key-by-key fallback!**

---

## 5. Phased Implementation Plan & Mandatory `134`-Test Verification Gate

Every milestone is gated by the **`128` `must_have` tests** mined into LanceDB (`search_tests`) plus **6 net-new gap-closing tests** that Flink's own suites missed:

| Phase | Scope | Mandatory Automated Test Gate |
|---|---|---|
| **Phase 1 — Sync V1 Core Engine** | Local/object immutable segment writer/reader, wire codec (`[keyGroup \| key \| ns \| userKey]`), 5 state types, `StateMetaInfoSnapshot`, `SnapshotStrategyRunner`, `CANONICAL` savepoint. | **All `73` `StateBackendTestBase` tests** (`57` `must_have`), including Kryo/POJO schema evolution, uneven `15↔77` rescale, `testSnapshotNonAccessedState`, and `testValueStateRace`. |
| **Phase 2 — Incremental Checkpoints, Durability & Rescale** | `IncrementalRemoteKeyedStateHandle` (`PhysicalStateHandleID`), confirmed-base pruning, `NO_CLAIM`/`CLAIM`, virtual key-group manifest rescale, read-through NVMe cache. | **All `24` `must_have` RocksDB regression tests** (`CLAIM` savepoint→checkpoint round-trip `FLINK-39964`, `MapState` neighbor-tombstone isolation `FLINK-40584`, async snapshot cancel & pre-start disposal `FLINK-5146`, `2↔7`/`2↔3` rescale matrix). |
| **Phase 3 — Native Async V2 (`AsyncKeyedStateBackend`)** | `StateExecutor` batch MultiGet/WriteBatch, AEC integration, defensive `object-reuse` copying, async `List`/`Map`/`Value`/`Aggregating`/`Reducing` + TTL. | **`6` `StateBackendTestV2Base`** + **`29` `must_have` AEC ordering/drain tests** + **`12` `must_have` ForSt V2 tests**. |
| **Phase 4 — Offloaded Compaction & Gap-Closing Chaos Suite** | Small-segment coalescing + TTL compaction worker + slot-shared memory controller + chaos/fault injection. | **6 Net-New Mandatory Tests (Closing Flink's Blind Spots):** (1) `pipeline.object-reuse` under AEC `RECORD_ORDER` (no silent overwrite or leaked key lock), (2) cache writer crash before `close()` (never serves partial bytes), (3) **zero `HEAD`/`LIST` RPC assertion** during 500-segment restore & rescale (`FLINK-42064`), (4) 100-cycle restart native-memory leak check (`FLINK-39923`/`40327`), (5) `SLOT_SHARED_MANAGED.isManaged() == true` (`FLINK-35556`), (6) mid-flight cancellation during batch write & parallel download (`FLINK-35580`/`36108`/`39998`). |

---

## 6. Four Key Design Decisions to Settle Before Coding

1. **Core Engine Implementation Language:**
   - *Option A (Recommended):* **Rust core engine (e.g., SlateDB-style object-store LSM or custom segmented LSM) bridged via JDK 21+ Panama Foreign Function & Memory (FFM) API** — deterministic off-heap memory, zero GC pause on block cache, clean async I/O (`tokio`/`object_store`), and zero C++ RocksDB JNI fragility.
   - *Option B:* **Pure Java + off-heap `MemorySegment` / `ByteBuffer` pool** — zero FFI boundary, simplest packaging/debugging, easier Flink `FileSystem` plugin reuse, higher GC tuning burden on metadata.
2. **Compaction Topology:**
   - *Option A:* **Embedded rate-limited TaskManager compactor in Phase 1–2 → stateless remote compaction service in Phase 4** (fast path to working MVP without a new distributed control plane on Day 1).
   - *Option B:* **Remote compaction service from Day 1** (zero TM compaction CPU/IOPS, higher operational complexity).
3. **Local NVMe Cache Granularity:**
   - **Fixed-size 64 KB–256 KB content-addressed immutable blocks** (eliminates ForSt's whole-SST download stall on cold LRU promotion and enables instant partial-segment warm-up) vs. **whole-segment caching**.
4. **Timer (`PriorityQueue`) Storage:**
   - **JVM heap-head cache + segment-backed spill** (matching `RocksDBCachingPriorityQueueSet` `FLINK-9491`/`14032` with bounded `[keyGroup, nextKeyGroup)` scans) vs. **pure heap timers** (simplest, fastest, capped by TM heap).
