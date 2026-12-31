---
title: "Source Audit: flink-slatedb-poc (Flink 2.3 Async StateBackend on SlateDB 0.18.1)"
category: source
flink_versions: ["2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-31
sources:
  - "flink-slatedb-poc local source (HEAD bd11d1a, Flink 2.3.0, slatedb-uniffi 0.18.1; delta from 12c9c640 = 6 commits, 33 files, +488/-97): pom.xml, SlateDbStateBackend.java, SlateDbOptions.java, SlateDbResource.java, SlateDbKeyedStateBackend.java, SlateDbStateExecutor.java, SlateDbRequestContainer.java, SlateDbStateSerde.java, SlateDbValueState.java, SlateDbMapState.java, SlateDbListState.java, SlateDbReducingState.java, SlateDbAggregatingState.java, SlateDbSettingsBuilder.java, SlateDbCallbackPool.java, SlateDbFutures.java, SlateDbKeyEncoder.java, SlateDbCheckpointPointer.java, SlateDbMapIterator.java, SlateDbOptionsTest.java"
  - "slatedb/slatedb local source (tag v0.18.1 & HEAD 5918e6f1 v0.18.1-SNAPSHOT, config.rs:857 default_ttl_millis)"
  - slatedb-architecture-and-flink-fit.md
  - slatedb-dataloss-audit.md
  - slatedb-flink-hardening-roadmap.md
  - ../topics/flink-statebackend-engine-comparison.md
  - ../topics/statebackend-interface-and-durability.md
  - ../topics/streaming-state-dataloss-playbook.md
related:
  - slatedb-architecture-and-flink-fit.md
  - slatedb-dataloss-audit.md
  - slatedb-flink-hardening-roadmap.md
  - ../topics/flink-statebackend-engine-comparison.md
  - ../topics/statebackend-interface-and-durability.md
  - ../topics/streaming-state-dataloss-playbook.md
  - ../topics/custom-statebackend-design-rfc.md
tags: [source-audit, slatedb, flink-2.3, async-state, poc, data-loss, silent-corruption, deadlock, oom, state-backend]
---

# Source Audit: `flink-slatedb-poc` (Flink 2.3 Async `StateBackend` on SlateDB `0.18.1`)

Line-level engineering audit of `flink-slatedb-poc/flink-slatedb-backend` at **`HEAD bd11d1a`** (targeting **Apache Flink `2.3.0`** async State V2 and **`io.slatedb:slatedb-uniffi:0.18.1`**), evaluated against our [5 Flink Durability Invariants](../topics/statebackend-interface-and-durability.md), [4-Engine Storage Comparison](../topics/flink-statebackend-engine-comparison.md), [Cross-Engine Data-Loss Playbook](../topics/streaming-state-dataloss-playbook.md), and [23-Bug SlateDB `v0.18.1-SNAPSHOT` Hardening Roadmap](slatedb-flink-hardening-roadmap.md).

## 1. Executive Summary & Delta (`12c9c640 → bd11d1a`)

Six commits landed between our initial audit (`12c9c640`, `slatedb-uniffi:0.14.1`) and `HEAD bd11d1a` (`33` files, `+488/-97`):

| Commit | Change | Net Effect |
|---|---|---|
| `bd11d1a` | Bump `slatedb-uniffi` `0.14.1 → 0.18.1` | **Closed** all 10 post-`0.14.1` upstream data-loss/corruption fixes (`#1984`, `#2132`, `#2134`, `#2194`, `#2231`, `#2282`, RFC-0029); **broke** `SlateDbSettingsBuilder`'s `default_ttl` guard (`0.18.1` renamed the field to `default_ttl_millis`). |
| `f1028e7` | Force `wal_enabled: false`, reject `default_ttl` & `gc min_age < 300s`, enforce finite `checkpoint.lifetime >= 1h` | **Eliminated** `36k` S3 PUTs/hr WAL storm and neutralized SlateDB `#10 (repro_27)` deadlock; `default_ttl_millis` bypasses the guard after `bd11d1a`. |
| `4bb5cb2` | Count only confirmed checkpoints in `completedCheckpoints` toward `numRetainedCheckpoints` | Prevents failed pending checkpoints from evicting confirmed pins, though pin ownership remains TM-side instead of JM `SharedStateRegistry`. |
| `c76b2d6` + `33ab981` | Dedicated static `SlateDbCallbackPool` (`ForkJoinPool`) + `SlateDbFutures.await()` (`5m` admin / `30s` close) | Moves Flink completion work off native pollers and bounds Java waits, but exposes serializer thread-safety races across `callbackPool` and does not stop native Rust uploader retries on `repro_26`. |
| `2ad4293` | Chain cross-batch writes via `lastBatchSettled` | **Introduced** synchronous `earlierBatchesSettled.join()` deadlock/mailbox-stall regression in `readPhase()` while leaving regular `batch.reads` un-gated against in-flight `writePhase`. |

**Bottom Line:** Upgrading to `0.18.1` and forcing `wal_enabled: false` resolved major earlier risks, **but `HEAD bd11d1a` still has 5 new/regression concurrency & guard bugs, 5 unfixed POC-layer data-loss/architecture blockers, and 5 actively exposed upstream SlateDB `v0.18.1` engine bugs (`repro_26`, `repro_28`, `repro_5b`, `repro_30a`, `repro_25`).**

## 2. Verified Architectural Strengths

| Area | Source Evidence (`io.slatedb.flink.state.*`) | Why It Works |
|---|---|---|
| **Async-only State V2 + conflict-aware waves** | `SlateDbStateBackend.java:234-242`, `SlateDbStateExecutor.java:161-215` | Rejects sync `KeyedStateBackend` at deploy time; caps parallel `db.get` fan-out via semaphore (`256` permits), coalesces writes into one `WriteBatch` with `NON_DURABLE`, and splits same-key/prefix conflicts into sequential `readPhase → writePhase → iterationPhase` waves. |
| **Big-endian projected rescale clones + canonical importer** | `SlateDbKeyEncoder.java:20-45, 183-197`, `SlateDbResource.java:579-586` | Layout `[keyGroup 1-2B BE][stateId 2B][key][ns][userKey?]` keeps key-group ranges contiguous for `CloneBuilder.withProjectionRange()`; RocksDB/ForSt canonical savepoint import splices the 2-byte `stateId` without decoding payloads. |
| **WAL disabled + unbounded checkpoint lifetime default** | `SlateDbSettingsBuilder.java:64-92`, `SlateDbOptions.java:62-66` | Forces `wal_enabled: false` (zero WAL S3 PUT storm; avoids SlateDB `repro_27` and `repro_10`), enforces `gc min_age >= 300s`, and defaults checkpoint lifetime to `Duration.ZERO` (unbounded, satisfying `repro_2`). |
| **Savepoint pin isolation & explicit `NO_CLAIM` refusal** | `SlateDbKeyedStateBackend.java:320-340`, `SlateDbStateBackend.java:267-294` | Savepoints pin under `flink-sp-*` with `lifetime=null` outside `pendingCheckpoints`; `supportsNoClaimRestoreMode()` returns `false`. |
| **Settings JSON-diff typo guard** | `SlateDbSettingsBuilder.java:116-143` | Diffs `Settings.toJsonString()` before/after each `state.backend.slatedb.settings.*` key so SlateDB never silently ignores misspelled options. |

## 3. New Bugs & Regressions Found at `HEAD bd11d1a`

### 3.1 `earlierBatchesSettled.join()` Pool Deadlock, Mailbox Stall & Stale Regular Reads (`2ad4293` Regression)

- **Evidence:** `SlateDbStateExecutor.java:116-145, 251-276`.
- **Two failure modes:**
  1. **Synchronous `.join()` deadlock & barrier stall:** `executeBatchRequests()` calls `runWaves(waves, 0, earlierBatchesSettled)` synchronously on Flink's mailbox/AEC thread (wave `0`) and on `SlateDbCallbackPool` worker threads (wave `> 0`). Inside `readPhase()` (`L265, L269`), both `needsReadBeforeWrite` (`LIST_ADD`/`LIST_ADD_ALL`) and `isMapClear` call blocking **`earlierBatchesSettled.join()`**. On wave `0` this blocks Flink's mailbox thread (defeating async execution and stalling checkpoint barriers); on wave `> 0` (or across concurrent subtasks sharing the static `SlateDbCallbackPool` `ForkJoinPool`) it can **deadlock the entire callback pool** if all workers block in `.join()` waiting for earlier batches whose completions are queued on that same pool.
  2. **Stale-read visibility race:** Regular `batch.reads` (`VALUE_GET`, `MAP_GET`, `MAP_CONTAINS`, `LIST_GET`, `MAP_IS_EMPTY` at `L254-262`) do **not** wait on `earlierBatchesSettled`. If Batch 1 is still executing `writePhase` for key `k` when Batch 2 starts `readPhase`, Batch 2 issues `db.get(k)` concurrently with Batch 1's write and returns stale values.
- **Fix (POC):** Chain `readPhase` asynchronously via `earlierBatchesSettled.thenCompose(...)` (never `.join()`), and gate `batch.reads` as well as RMW/clear scans whenever an earlier batch has in-flight writes.

### 3.2 Unsynchronized `IdentityHashMap` Race in `batch.resolved` (Silent `ListState` Truncation / Skipped `MapState.clear()`)

- **Evidence:** `SlateDbRequestContainer.java:63`, `SlateDbStateExecutor.java:311, 408, 513, 567`.
- **Cause:** `SlateDbRequestContainer.resolved` is a plain unsynchronized `new IdentityHashMap<>()`. During `readPhase()`, multiple concurrent `issueReadForWrite` and `issueClearScan` futures run on different `SlateDbCallbackPool` threads and concurrently call `batch.resolved.put(request, bytes/keys)`. Concurrent mutation of `IdentityHashMap` drops entries or corrupts the backing array on resize: a missing entry makes `current == null` in `LIST_ADD`/`LIST_ADD_ALL` (**silently wiping existing list elements**) or `scanned == null` in `clearMap()` (**silently skipping deletes**).
- **Fix (POC):** Replace `IdentityHashMap` with `Collections.synchronizedMap(new IdentityHashMap<>())` or a per-request completion holder (`ConcurrentHashMap` keyed by identity wrapper / `CompletableFuture` array).

### 3.3 Shared Un-Duplicated `TypeSerializer` Race Across `SlateDbCallbackPool` Threads

- **Evidence:** `SlateDbStateSerde.java:28, 60, 82-84`, `SlateDbValueState.java:46-52`, `SlateDbMapState.java:81-94`, `SlateDbListState.java:58-70`, `SlateDbReducingState.java:49-55`, `SlateDbAggregatingState.java:51-57`, `SlateDbStateExecutor.java:294, 307, 495-535`.
- **Cause:** `SlateDbStateSerde` correctly puts `namespaceSerializer`, `userKeySerializer`, and byte buffers in `ThreadLocal`, **but omits both `keySerializer` and `valueSerializer`**:
  - `keySerializer` is a single shared field invoked on the mailbox thread (`splitIntoWaves` / wave `0`) and concurrently on `SlateDbCallbackPool` threads (`writePhase` / wave `> 0`).
  - All 5 state classes call `getValueSerializer()` (the single shared instance on Flink's `Abstract*State`) concurrently across `SlateDbCallbackPool` threads (`completeRead()` deserialization + `addToBatch()` serialization). Stateful Flink serializers (`KryoSerializer`, `PojoSerializer`, `AvroSerializer`, `ScalaCaseClassSerializer`) are explicitly non-thread-safe and silently corrupt bytes or throw under concurrent use (same bug class as RocksDB `FLINK-11148` / `FLINK-36875`).
- **Fix (POC):** Wrap both `keySerializer` and `valueSerializer` in `ThreadLocal.withInitial(serializer::duplicate)` inside `SlateDbStateSerde` (and pass the thread-local element serializer into `SlateDbListState`).

### 3.4 Broken `default_ttl` Guard After `0.18.1` Bump (`bd11d1a` Regression)

- **Evidence:** `SlateDbSettingsBuilder.java:31, 65`, `SlateDbOptionsTest.java:212`, and `slatedb/src/config.rs:857` (verified on `v0.18.1` tag).
- **Cause:** Commit `f1028e7` added a pre-check rejecting `DEFAULT_TTL = "default_ttl"` while the POC was on `0.14.1`. SlateDB `v0.18.1` renamed the field to **`default_ttl_millis`** (PR `#1989`, `b37f69b1`) with **no `#[serde(alias = "default_ttl")]`**. Because `SlateDbSettingsBuilder` checks `passthrough.containsKey("default_ttl")` before invoking `Settings.set()`, the unit test still passes on the obsolete key, while `state.backend.slatedb.settings.default_ttl_millis: 60000` completely bypasses the guard and silently expires live Flink state under Flink's feet.
- **Fix (POC):** Reject both `"default_ttl_millis"` and `"default_ttl"` (and inspect the post-build `Settings.toJsonString()` for non-null `"default_ttl_millis"` so nested/future renames cannot slip through).

### 3.5 Deferred Payload Serialization Under `pipeline.object-reuse`

- **Evidence:** `SlateDbStateExecutor.java:492-542`, `SlateDbRequestContainer.java`.
- **Cause:** Write requests (`VALUE_UPDATE`, `MAP_PUT`, `LIST_ADD`, etc.) retain the live `request.getPayload()` object reference inside `SlateDbRequestContainer` and only serialize it asynchronously later in `writePhase` on `SlateDbCallbackPool`. When `pipeline.object-reuse: true` is enabled, Flink's task thread mutates the reusable POJO/`Tuple2` in place for subsequent records before `writePhase` serializes it—identical to ForSt's `repro2a`/`repro2b` async object-reuse data corruption ([ForSt Reproducers](../experiments/forst-2.4-correctness-repros.md)).
- **Fix (POC):** Eagerly serialize write payloads on submission (or copy via `TypeSerializer.copy()`, or reject `pipeline.object-reuse: true` at startup).

## 4. Unfixed Pre-Existing POC Blockers & Resource Gaps

1. **`sweep-orphans=true` default mutates source DB before `NO_CLAIM` fails + TM-side unpinning bypasses JM `SharedStateRegistry`:** `SlateDbOptions.java:83` still defaults `checkpoint.sweep-orphans` to `true`, sweeping source pins in `SlateDbResource.open()` (`L283`) before Flink checks `supportsNoClaimRestoreMode()` at the first forced-full checkpoint; `notifyCheckpointComplete()` (`SlateDbKeyedStateBackend.java:345-363`) still unpins checkpoints locally without JM `SharedStateRegistry` ownership (`FLINK-25395` / `FLINK-38574`).
2. **Silent `stateId` collision on scale-down copy:** `SlateDbResource.java:544-548` (`copySlice`) still logs `untranslated++` and writes raw keys with untranslated 2-byte `stateId`s into `base` when `idTranslation.get(stateId) == null`, silently colliding with another state's ID.
3. **Non-atomic `freeGeneration()` race, `1,024`-restart cliff & 31-bit `dbPathFor()` hash collision:** `SlateDbResource.java:99, 356-380` probes `g0..g1023` non-atomically (TOCTOU race across attempts + hard crash at restart `1,025` + unbounded generation leak); `SlateDbStateBackend.java:244-249` hashes `operatorIdentifier` via 31-bit `String.hashCode() & 0x7fffffff`; `stateIdFor()` (`SlateDbKeyedStateBackend.java:260`) writes 16-bit `stateId` with no overflow check.
4. **Synchronous `5m`-blocking `snapshot()` ignoring cancellation:** `SlateDbKeyedStateBackend.java:320-335` and `SlateDbResource.java:596-615` synchronously block on `flush(MEM_TABLE)` + `createDetachedCheckpoint()` (`ADMIN_TIMEOUT = 5m`) while passing a live mutable `stateIdsByName` map reference and ignoring `CloseableRegistry`.
5. **Memory/perf/runtime gaps vs. RocksDB:** `useManagedMemory() = false` with **no shared `DbCache`** and default `1 GiB` `max_unflushed_bytes` per subtask DB (off-heap OOM risk); $O(N^2)$ `ListState.add()` RMW and $O(N)$ `MapState.clear()` JVM heap `ArrayList<byte[]>`; lazy read-only Java TTL (unbounded S3 growth); heap-only timers; `DbIterator` leak on early break (`SlateDbMapIterator.java`); **JDK 22+/23+ FFM lock-in** (`523` version-66 classes in `slatedb-uniffi-0.18.1.jar`, incompatible with Flink's supported JDK 17/21).

## 5. Potential POC Data-Loss Bugs Mapped to RocksDB / ForStDB / Cobble History

| POC Bug / Pattern | Historical Engine Precedent | Real-World Failure Trigger |
|---|---|---|
| TM-side unpinning + `sweep-orphans=true` | RocksDB `FLINK-25395`, ForSt `FLINK-38574`, Cobble `10` snapshot-pinning GC bugs | Subtask restart or `NO_CLAIM` restore sweeps a checkpoint pin the JM still holds → `ObjectNotFound` on failover. |
| Un-duplicated `TypeSerializer` on `SlateDbCallbackPool` | RocksDB `FLINK-11148`, `FLINK-36875` | Concurrent async reads + writes with POJO/Kryo/Avro serializers → corrupted bytes persisted to S3. |
| Deferred payload serialization (`pipeline.object-reuse`) | ForSt `repro2a` / `repro2b` (`ForStStateRequest` overwrite) | Reusable POJO/`Tuple2` mutated on task thread before `writePhase` serializes it on `callbackPool` → silent wrong state written. |
| Unsynchronized `batch.resolved` + un-gated `batch.reads` | ForSt AEC ordering & Cobble concurrent-write visibility bugs | Overlapping `LIST_ADD` / `MAP_CLEAR` or consecutive batches touching one key lose updates or read stale values. |
| `copySlice()` raw `stateId` fallback + 31-bit `dbPathFor()` hash | Cobble `10` CF-ID wrap/collision bugs (`1u8 << 8`) | Dropped/renamed state across restore or 31-bit operator hash collision → silent cross-state overwrite. |

## 6. Fix Split: `flink-slatedb-poc` vs. Upstream `slatedb/slatedb`

Cross-referenced against all **23 genuine SlateDB `v0.18.1-SNAPSHOT` bugs + 3 hazards + 5 adapter rules** ([SlateDB Hardening Roadmap](slatedb-flink-hardening-roadmap.md)):

### A. Fix or Guard Directly in `flink-slatedb-poc`

| Area | Concrete POC Fix | SlateDB Bugs / Rules Covered |
|---|---|---|
| **Executor concurrency & ordering** | Replace `earlierBatchesSettled.join()` with non-blocking `.thenCompose()`; gate `batch.reads` on `earlierBatchesSettled`; synchronize `batch.resolved`. | POC-only (`2ad4293` regressions) |
| **Serializer & `object-reuse` safety** | `ThreadLocal` duplicate `keySerializer` + `valueSerializer` in `SlateDbStateSerde`; eagerly serialize write payloads (or reject `pipeline.object-reuse=true`). | POC-only |
| **Settings & UniFFI boundary guards** | Block `default_ttl_millis` + `enable_trivial_move=true` + `bits_per_key=0`; validate non-empty scan ranges & non-disjoint projections before UniFFI; add atomic `db_cache_id` allocator when wiring shared `DbCache`. | **`#4 (repro_22)`**, **`#19 (repro_15)`**, **`#20 (repro_11)`**, `repro_3`, `repro_13` |
| **Checkpoint ownership & restore hygiene** | Default `checkpoint.sweep-orphans=false`; move pin deletion to JM `KeyedStateHandle.discardState()`; fail-fast on `target == null` in `copySlice()`; replace `g0..g1023` + 31-bit `hashCode()` with UUID dirs + full operator UID/SHA-256; make `snapshot()` cancellable/async. | POC-only (plus `repro_2`, `repro_5a`, `repro_10`, `#10/repro_27` already satisfied) |

### B. MUST Fix Upstream in `slatedb/slatedb` (Cannot Be Cleanly Worked Around in Java/UniFFI)

| Priority | Upstream SlateDB Bugs | Why POC Cannot Cleanly Fix Them |
|---|---|---|
| **Exposed in POC today (P0)** | **`#6 (repro_26)`** (`wal_enabled: false` `Db::close()` deadlock), **`#7 (repro_28)`** (`2 s` real-clock NTP skew kills `Db` on first flush), **`#5 (repro_25)`** (`Db::open` opens half-built clones), **`#13 (repro_5b)`** (empty `.compactions` permanently disables GC), **`#15 (repro_30a)`** (stale `DbState.manifest` causes CAS conflict on every checkpoint flush) | Java `30s` `CLOSE_TIMEOUT` only abandons the future while native Rust keeps retrying S3 PUTs forever; clock check, clone `initialized` check, GC watermark, and manifest state sync live exclusively inside Rust `slatedb`. |
| **Gating next POC features** | Before `MergeOperator` `ListState`: **`#1 (repro_21)`**, **`#9 (repro_6b)`**. Before native/compaction TTL: **`#8 (repro_7)`**, **`#21 (repro_16)`**. Before generation cleanup / remote compaction / union clones / seek scans: **`#2 (repro_23)`**, **`#3 (repro_12)`**, **`#14 (repro_14)`**, **`#12 (repro_29)`**, **`#16 (repro_24)`**, **`#11 (repro_9)`**, **`#17 (repro_18)`**, **`#18 (repro_19)`**, **`#22 (repro_17)`**, **`#23 (repro_20)`**. | All 14 are Rust storage-engine/iterator/compactor/GC invariants; enabling the corresponding Flink feature in `flink-slatedb-poc` before upstream fixes directly exposes silent data loss or panics. |
