---
title: "Source Audit: Flink 2.4.0 AEC Runtime & ForStFlinkFileSystem I/O Flaws"
category: source
flink_versions: ["2.4"]
status: verified
confidence: high
last_verified: 2026-12-26
sources:
  - https://github.com/apache/flink/tree/release-2.4.0/flink-runtime/src/main/java/org/apache/flink/runtime/asyncprocessing
  - https://github.com/apache/flink/tree/release-2.4.0/flink-state-backends/flink-statebackend-forst/src/main/java/org/apache/flink/state/forst/fs
related:
  - topics/disaggregated-state-and-forst.md
  - sources/flink-2.4-forst-source-audit.md
  - OPEN_QUESTIONS.md
tags: [source-audit, aec, flip-425, flip-455, forst, s3, file-system, concurrency, flink-2.4]
---

# Source Audit: Flink `release-2.4.0` AEC Runtime & `ForStFlinkFileSystem`

Direct line-level audit of `apache/flink` **`release-2.4.0`** covering Track 1 (`AsyncExecutionController` / `EpochManager`) and Track 2 (`ForStFlinkFileSystem` / `CachedDataOutputStream` / `ForStGeneralMultiGetOperation`).

## Track 1 — `FLIP-425` / `FLIP-455` AEC Runtime Flaws

1. **Every watermark / non-record hard-drains the async pipeline to ZERO:**
   - `AbstractAsyncStateStreamOperator.java:83` hardcodes `EpochManager.ParallelMode.SERIAL_BETWEEN_EPOCH` (`EpochManager.java:39-41` notes `PARALLEL_BETWEEN_EPOCH` is kept internal and unused).
   - `EpochManager.java:128-136`: `onNonRecord()` calls `asyncExecutionController.drainInflightRecords(0)` whenever `parallelMode == SERIAL_BETWEEN_EPOCH`—stopping the pipeline on every watermark (default 200ms) until the slowest remote read finishes.
2. **Hot-key / skewed-key serialization collapse:**
   - `AsyncExecutionController.java:260-269, 291-306`: `KeyAccountingUnit` allows at most **1 active in-flight record per key**. Repeated hot-key records are queued in `blockingBuffer` and unblocked 1-by-1 only in `disposeContext()` after the previous record's entire callback chain finishes—collapsing concurrency to 1 and hitting `maxInFlightRecordNum` to backpressure the whole subtask.
3. **Unconfigurable +100ms buffer timeout tail latency:**
   - `AsyncExecutionController.java:56, 75-81`: `DEFAULT_BUFFER_TIMEOUT_CHECK_INTERVAL = 100` ms (non-configurable), so real flush latency for low-volume streams spans `[bufferTimeout, bufferTimeout + 100ms]`.
4. **Mailbox `Object.wait(1)` polling under drain:**
   - `AsyncExecutionController.java:468-477`: `drainInflightRecords()` yields mailbox and falls into `synchronized (notifyLock) { notifyLock.wait(1); }` wait loops whenever `inFlightRecordNum` reaches `maxInFlightRecordNum` or drains to `0` on watermarks.
5. **Disabled readahead & 1-by-1 `MapCheck` fallback:**
   - `ForStGeneralMultiGetOperation.java:84`: hardcodes `readOptions.setReadaheadSize(0)`.
   - `ForStGeneralMultiGetOperation.java:178-199`: `ForStDBMapCheckRequest` bypasses `db.multiGetAsList` completely and executes 1-by-1 (`processOneByOne`).

## Track 2 — `ForStFlinkFileSystem` & Local-Cache S3 Flaws

1. **Global `synchronized` monitor lock held across blocking remote S3/DFS RPCs:**
   - `ForStFlinkFileSystem.java:188, 224, 245, 265, 290, 310, 353, 405, 410`: `create()`, `open()`, `rename()`, `exists()`, `getFileStatus()`, `listStatus()`, `delete()`, `mkdirs()`, and `link()` are all **`public synchronized`** on the single `ForStFlinkFileSystem` instance.
   - `create()` (`line 202`), `exists()` (`lines 293, 305`), `getFileStatus()` (`lines 313, 327`), and `listStatus()` (`line 364`) execute blocking `delegateFS` network RPCs **while holding the monitor lock**, serializing concurrent ForSt read/write/compaction threads behind slow S3 calls.
2. **Serial N+1 remote `HEAD` storm inside `listStatus()` + JM stale-file race (`FLINK-37686`):**
   - `ForStFlinkFileSystem.java:353-399`: `listStatus()` loops over every mapped child path and calls `getFileStatus()` (1 remote `HEAD` per file) serially while holding `synchronized`.
   - Lines `366-387` (`FLINK-37686`): JobManager's `SharedStateRegistry` can delete `NOT_OWNED` remote objects while `fileMappingManager` still holds stale entries; `listStatus()` catches `FileNotFoundException` mid-loop to lazily prune stale mappings.
3. **Synchronous double-write on EVERY new SST flush & compaction:**
   - `CachedDataOutputStream.java:70-125`: `write()`, `flush()`, `sync()`, and `close()` write **100% of every new SST synchronously to BOTH local disk (`cacheOutputStream`) AND remote S3/DFS (`originOutputStream`)**—so local disk write I/O is not removed; every flush/compaction pays local disk + remote S3 latency together.
4. **Coarse-grained cache locks & hardcoded pools:**
   - `FileBasedCache.java:118, 200-222`: `synchronized (this)` on `get`/`addFirst`/`addSecond`/`remove` and a hardcoded 4-thread `ForSt-LruLoader` pool.
   - `ForStFlinkFileSystem.java:68`: `DEFAULT_INPUT_STREAM_CAPACITY = 32` (`// TODO: make it configurable`).
