---
title: "Source Audit: flink-slatedb-poc (Flink 2.3 Async StateBackend on SlateDB)"
category: source
flink_versions: ["2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-30
sources:
  - "flink-slatedb-poc local source (HEAD 12c9c640, 22 Java files / 4,843 LOC, Flink 2.3.0, slatedb-uniffi 0.14.1): flink-slatedb-backend/pom.xml, DESIGN-GAP-PLAN.md, SlateDbStateBackend.java, SlateDbOptions.java, SlateDbResource.java, SlateDbKeyedStateBackend.java, SlateDbStateExecutor.java, SlateDbKeyEncoder.java, SlateDbCheckpointPointer.java, SlateDbSettingsBuilder.java, SlateDbMapIterator.java, SlateDbListTable.java"
  - "slatedb/slatedb local source (v0.14.1 tag 3fe856c1 2026-07-01 vs HEAD 5918e6f1 v0.18.1-SNAPSHOT)"
  - slatedb-architecture-and-flink-fit.md
  - slatedb-dataloss-audit.md
  - ../topics/statebackend-interface-and-durability.md
  - ../topics/streaming-state-dataloss-playbook.md
related:
  - slatedb-architecture-and-flink-fit.md
  - slatedb-dataloss-audit.md
  - ../topics/statebackend-interface-and-durability.md
  - ../topics/streaming-state-dataloss-playbook.md
  - ../topics/custom-statebackend-design-rfc.md
tags: [source-audit, slatedb, flink-2.3, async-state, poc, data-loss, oom, state-backend]
---

# Source Audit: `flink-slatedb-poc` (Flink 2.3 Async `StateBackend` on SlateDB)

Line-level engineering audit of `flink-slatedb-poc/flink-slatedb-backend` (`HEAD 12c9c640`, `4,843` LOC across 22 Java files, targeting **Apache Flink `2.3.0`** async State V2 and **`io.slatedb:slatedb-uniffi:0.14.1`**), evaluated against our [5 Flink Durability Invariants](../topics/statebackend-interface-and-durability.md), [8 SlateDB Weak Points](slatedb-architecture-and-flink-fit.md), and [519-Commit SlateDB Data-Loss Census](slatedb-dataloss-audit.md).

## 1. Executive Summary

`flink-slatedb-poc` already solves several subtle Flink 2.x async SPI hazards cleanly (async-only enforcement, conflict-aware batch waves, big-endian projected clones, canonical savepoint `stateId` splicing, `flink-sp-*` savepoint pin isolation, and JSON-diff settings validation). However, it currently ships with **5 production data-loss/correctness blockers** and **5 memory/cost/performance gaps** — led by pinning `slatedb-uniffi:0.14.1` (`2026-07-01`), which predates **4 SlateDB data-loss** and **6 silent-corruption** fixes merged between `v0.14.1` and `v0.18.1`.

## 2. Verified Architectural Strengths

| Area | Source Evidence (`io.slatedb.flink.state.*`) | Why It Works |
|---|---|---|
| **Async-only State V2 + conflict-aware waves** | `SlateDbStateBackend.java:234-242`, `SlateDbStateExecutor.java:161-215` | Rejects sync `KeyedStateBackend` at deploy time; caps parallel `db.get` fan-out via semaphore (`256` permits), coalesces writes into one `WriteBatch` with `NON_DURABLE` (`awaitDurable=false`), and splits same-key/prefix conflicts into sequential `readPhase → writePhase → iterationPhase` waves (eliminating SQL window-agg races). |
| **Big-endian projected rescale clones + canonical importer** | `SlateDbKeyEncoder.java:20-45, 183-197`, `SlateDbResource.java:311, 560` | Layout `[keyGroup 1-2B BE][stateId 2B][key][ns][userKey?]` keeps key-group ranges contiguous for `CloneBuilder.withProjectionRange()`; RocksDB/ForSt canonical savepoint import splices the 2-byte `stateId` without decoding key/namespace payloads. |
| **Savepoint vs. checkpoint pin isolation** | `SlateDbKeyedStateBackend.java:316-333`, `SlateDbResource.java:595-616` | Savepoints pin under `flink-sp-*` with `lifetime=null` and never enter `pendingCheckpoints`; `sweepBelow()` ignores unnamed clone-parent pins and `flink-sp-*` pins. |
| **Explicit `NO_CLAIM` refusal** | `SlateDbStateBackend.java:267-294` | Returns `supportsNoClaimRestoreMode() = false` and documents that cloned DBs retain parent-checkpoint dependencies. |
| **Settings typo guard** | `SlateDbSettingsBuilder.java:77-110` | Diffs `Settings.toJsonString()` before/after each `state.backend.slatedb.settings.*` key so SlateDB never silently ignores misspelled options. |

## 3. Critical Data-Loss & Correctness Blockers

### 3.1 Pinned `slatedb-uniffi:0.14.1` (`2026-07-01`) Exposes 10 Unpatched Upstream Correctness Bugs

- **Evidence:** `flink-slatedb-backend/pom.xml:32` pins `<slatedb.version>0.14.1</slatedb.version>` (`slatedb/slatedb` tag `v0.14.1`, commit `3fe856c1`, `2026-07-01`), four minor releases behind `v0.18.1`.
- **Cross-check against [SlateDB 519-Commit Census](../experiments/slatedb-commits/CLUSTER_REPORT.md):** **4 `data_loss_or_unrestorable`** and **6 `silent_corruption_or_wrong_result`** fixes landed after `2026-07-01`, several directly on paths exercised by this PoC:

| PR | Date | Cluster | Impact on `flink-slatedb-poc` |
|---|---|---|---|
| `#1984` | `2026-07-29` | `silent_corruption` | `disallow clone with projection when WAL must be copied` — PoC uses `withProjectionRange()` (`SlateDbResource.java:565`) while leaving `wal_enabled: true` by default. |
| `#2134` | `2026-09-29` | `data_loss` | `preserve unread views when merging compaction watermarks` — live compaction data loss under active readers/checkpoints. |
| `#2132` | `2026-10-02` | `data_loss` | `prevent data loss after union clone compaction` — blocks safe adoption of multi-source union clones on scale-down. |
| `#2194` | `2026-10-28` | `data_loss` | `take the L0 watermark from the newest absorbed L0` — live L0 compaction data loss. |
| `#2231` | `2026-11-07` | `data_loss` | `Validate writer ownership after WAL replay` — split-brain fencing bypass on TaskManager failover. |
| `#2282` | `2026-11-20` | `silent_corruption` | `Report SSTs shorter than the footer as truncated, not as WAL fences` — misclassifies truncated SSTs as WAL fences. |
| `#2053`, `#2067`, `#2107`, `#2248` | `2026-08..11` | `silent_corruption` | Sequence tracker interval deserialization (`#2053`), descending sorted-run scan (`#2067`), union clone clock inheritance (`#2107`), file handle cache mirroring (`#2248`). |

- **Fix:** Upgrade `slatedb-uniffi` to `>= 0.18.1` and default `wal_enabled: false`.

### 3.2 `sweepOrphanedCheckpoints` Mutates Source DB Before `NO_CLAIM` Fails + TM-Side Pin Deletion Bypasses `SharedStateRegistry`

- **Evidence:** `SlateDbOptions.java:78-84` (`checkpoint.sweep-orphans` defaults to `true`), `SlateDbResource.java:377-445` (`sweepOrphanedCheckpoints` / `sweepBelow`), `SlateDbKeyedStateBackend.java:353-356` (`notifyCheckpointComplete`), `SlateDbCheckpointPointer.java`, and `SlateDbStateBackend.java:279-291`.
- **Two failure modes:**
  1. **`NO_CLAIM` pre-rejection mutation:** As the PoC's own comment in `SlateDbStateBackend.java:279-291` confirms, Flink only enforces `supportsNoClaimRestoreMode() == false` in `StreamTask.checkForcedFullSnapshotSupport` at the **first forced-full checkpoint**, *not* at `open()`. Because `sweepOrphanedCheckpoints()` executes inside `SlateDbResource.open()` with `default = true`, launching a shadow/replay job in `NO_CLAIM` mode deletes older `flink-cp-*` pins from the **production source DB** before Flink rejects the restore.
  2. **TM-vs-JM ownership split-brain (`FLINK-25395` / `FLINK-38574`):** `SlateDbCheckpointPointer` serializes opaque metadata inside a `ByteStreamStateHandle` (`KeyGroupsStateHandle`) and registers zero shared handles with JobManager's `SharedStateRegistry`. Unpinning checkpoints from TM-local `completedCheckpoints.size() > numRetainedCheckpoints` in `notifyCheckpointComplete()` creates split-brain whenever JM retains an externalized checkpoint, cancels a job, or recovers an older checkpoint across subtasks.
- **Fix:** Default `state.backend.slatedb.checkpoint.sweep-orphans` to `false`, and migrate checkpoint-pin lifecycle to JM-owned `StreamStateHandle.discardState()` registered in `SharedStateRegistry` (see [Durability Invariant #3](../topics/statebackend-interface-and-durability.md)).

### 3.3 Silent `stateId` Collision on Scale-Down Copy

- **Evidence:** `SlateDbResource.java:514-519` (`copySlice`).
- **Cause:** On scale-down (`P1 > P2`), only the single max-overlap handle is cloned (`cloneFrom(base)`); remaining handles are scanned via `DbReader.scan()` and rewritten into `base` with translated `stateId`s. If `idTranslation.get(stateId)` returns `null`, `copySlice()` increments `untranslated++` and **writes the raw key with its original untranslated `stateId` into `base`**, where that 2-byte numeric ID can collide with a *different* state's ID in `base`.
- **Fix:** Throw `IllegalStateException` immediately on any unmapped `stateId` instead of logging and writing corrupted keys.

### 3.4 Non-Atomic `freeGeneration()` Race & Hard 1,024-Restart Ceiling

- **Evidence:** `SlateDbResource.java:341-368` (`freeGeneration`, `MAX_GENERATION_PROBE = 1024`).
- **Cause:** Each restart/rescale probes `g0..g1023` via `readManifest(null) == null` to allocate a new generation directory:
  - **TOCTOU race:** A zombie TaskManager attempt and replacement attempt for the same subtask can both observe `gN` empty and attempt concurrent clones into `gN`.
  - **Unbounded storage leak & `ExternalDb` chain:** Old generation directories are never deleted (UniFFI lacks store prefix listing), every restart appends another `ExternalDb` parent pointer, and the `1,025`th restart hard-crashes with `FlinkRuntimeException`.
- **Fix:** Use collision-free UUIDv7 / `<checkpointId>-<attemptUuid>` generation paths and schedule periodic full compaction + retired-generation GC.

### 3.5 Synchronous Blocking `flush(MEM_TABLE)` + `createDetachedCheckpoint()` Inside `snapshot()`

- **Evidence:** `SlateDbKeyedStateBackend.java:316-333`, `SlateDbResource.java:595-616`.
- **Cause:** `snapshot()` synchronously blocks on `db.flushWithOptions(MEM_TABLE).get()` and `admin.createDetachedCheckpoint(options).get()`, returning an already-completed `CompletedRunnableFuture` and ignoring Flink's `CloseableRegistry` cancellation handle. Under S3 tail latency or `64 MB` memtables, every checkpoint barrier stalls task processing for the entire S3 L0 upload + CAS manifest round-trip.
- **Fix:** Move memtable flush and detached checkpoint creation into a cancellable async `FutureTask` wired to `CloseableRegistry` (freezing the memtable/snapshot sequence synchronously if supported by SlateDB's API).

## 4. Memory, S3 Cost & Performance Gaps vs. RocksDB

1. **Unbounded off-heap OOM risk (zero shared `DbCache`, zero Flink `MemoryManager`):** `SlateDbResource.java:250-266` builds an isolated `DbBuilder` per operator subtask without calling `withDbCache(...)`, and `SlateDbStateBackend.java:296-304` returns `useManagedMemory() = false`. Each DB allocates its own Foyer cache plus SlateDB's default `1 GiB` `max_unflushed_bytes` (`4` slots × `4` keyed operators = `16` DBs × `1 GiB` native buffers → Kubernetes `OOMKilled`). *Caveat:* Share one TM-wide `DbCache` only after upgrading past SlateDB `#1654` (cross-DB cache isolation).
2. **Default `wal_enabled: true` S3 PUT storm:** `SlateDbOptions.java` and `SlateDbSettingsBuilder.java` leave SlateDB's default `wal_enabled: true` + `flush_interval: 100ms` active even though `SlateDbStateExecutor` writes with `NON_DURABLE` and checkpoints explicitly call `flush(MEM_TABLE)`. That burns `~10` S3 PUTs/sec (`~36,000` PUTs/hour) per subtask, adds WAL replay overhead on failover, and activates `#1984`/`#2231`.
3. **$O(N^2)$ `ListState.add()` RMW & $O(N)$ `MapState.clear()` scan-delete:** `SlateDbStateExecutor.java:460-476` executes `LIST_ADD`/`LIST_ADD_ALL` as remote `db.get` → delimiter byte-splice → full-blob `wb.put` instead of SlateDB's native `db.merge()` (`MergeOperator`). `MAP_CLEAR` (`SlateDbStateExecutor.java:377-405, 495-530`) scans all keys into a JVM `ArrayList<byte[]>` and emits point tombstones (SlateDB lacks `DeleteRange`), risking heap OOM on large maps.
4. **Unbounded TTL growth, heap-only timers & early-break `DbIterator` leaks:** State TTL uses lazy read-only `TtlStateFactory` (`SlateDbKeyedStateBackend.java:69-71`) with zero compaction reclamation (needs SlateDB `PutOptions.ttl`); timers remain on JVM heap (`SlateDbOptions.java:101-109`); breaking out of a `MapState` iterator early leaks the native `DbIterator` until GC cleaner runs (`SlateDbMapIterator.java:18-24`).
5. **JDK 22+/23+ Panama FFM lock-in:** `pom.xml:15-31` compiles for JDK 23 because `slatedb-uniffi` JAR bytecode is class-file version `66` (JDK 22+), blocking Flink's officially supported JDK `17` and `21` cluster runtimes.

## 5. Ranked Remediation Checklist

1. **Upgrade `slatedb-uniffi` `0.14.1` → `0.18.1+` & default `wal_enabled: false`** — closes 10 upstream data-loss/corruption bugs and `36,000` wasted S3 PUTs/hour/subtask.
2. **Default `checkpoint.sweep-orphans` to `false` & move checkpoint unpinning to JM `SharedStateRegistry`** — closes `NO_CLAIM` prod-pin deletion and `FLINK-25395` split-brain.
3. **Hard-fail on unmapped `stateId` in `copySlice()` & replace `g0..g1023` with UUID generation dirs** — eliminates silent key corruption and the `1,024`-restart cliff.
4. **Make `flush(MEM_TABLE)` + `createDetachedCheckpoint()` cancellable & async** — eliminates checkpoint barrier stalls under S3 latency.
5. **Add TM-scoped shared `DbCache` + slot-budgeted `max_unflushed_bytes`, plus native `PutOptions.ttl` and `MergeOperator` for `ListState`** — closes off-heap OOM, unbounded TTL disk growth, and $O(N^2)$ list write amplification.
