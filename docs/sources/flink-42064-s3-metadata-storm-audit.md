---
title: "Source Audit & Empirical Benchmark: FLINK-42064 S3 HEAD/LIST Storms in ForSt"
category: source
flink_versions: ["2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-27
sources:
  - "https://issues.apache.org/jira/browse/FLINK-42064 (Status: Created/Open, Affects: 2.3.1)"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../fs/ForStFlinkFileSystem.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../fs/StringifiedForStFileSystem.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../fs/filemapping/FileBackedMappingEntrySource.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../fs/filemapping/HandleBackedMappingEntrySource.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../datatransfer/ReusableDataTransferStrategy.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../restore/ForStIncrementalRestoreOperation.java"
  - "../experiments/forst-2.4-correctness-repros.md"
related:
  - flink-2.4-aec-and-forstfs-audit.md
  - ../topics/forstdb-architectural-critique.md
  - ../OPEN_QUESTIONS.md
tags: [source-audit, benchmark, minio, forst, s3, metadata-storm, flink-42064, restore, rescale, object-storage]
---

# Source Audit & Empirical Benchmark: `FLINK-42064` S3 `HEAD`/`LIST` Storms in ForSt

Direct source verification and live Docker MinIO benchmark of **`FLINK-42064`** (*"ForSt: avoid a remote metadata request per SST file on every directory listing"*, Apache Jira Status: **Created / Open**, Affects `2.3.1`) against `apache/flink` `release-2.4.0` (`forstjni 0.1.8`) and `master` (`f3753791160`, `2.5-SNAPSHOT`).

**Verdict:** **Unfixed in both `release-2.4.0` and `master` (`f3753791160`) — and empirically worse than analytical estimates.** Against live Docker MinIO, restoring a single ForSt subtask with `N` SSTs fires **exactly `10 × N + 1` serial HTTP `HEAD`s + `2 × N` HTTP `GET`s (`12 × N + 1` remote S3 RPCs)** on `DB::Open`, plus **`1 × N` HTTP `HEAD`s** on every checkpoint's `enableFileDeletions(false)` — even when every SST's exact byte size was already known in `FileStateHandle`.

---

## 1. Verified Java & JNI Entry-Point Audit (`master` `f3753791160`)

All **9 JNI methods** exposed to C++ `FlinkEnv` in `StringifiedForStFileSystem.java` (`L44–L80`) — `exists`, `getFileStatus`, `listStatus`, `delete`, `mkdirs`, `rename`, `open`, `create`, `link` — acquire `ForStFlinkFileSystem`'s single global `synchronized` monitor:

1. **Serial N+1 `HEAD` loop (`ForStFlinkFileSystem.java:365-407`):** `listStatus(Path)` scans `fileMappingManager.listByPrefix(pathStr)` (`O(N)`) and loops serially calling `getFileStatus(new Path(mappingFile))` (`L378`).
2. **Uncached remote `HEAD` discarding in-memory handle size (`ForStFlinkFileSystem.java:325-343`):** `getFileStatus(Path)` calls blocking `delegateFS.getFileStatus(mappingEntry.getSourcePath())` (`L341`) on every mapped remote file — ignoring `HandleBackedMappingEntrySource.getSize()` (`L72–L74`), which already holds `stateHandle.getStateSize()` in memory from `ReusableDataTransferStrategy.reuseFileFromCheckpoint()` (`L144`).
3. **Hidden extra `HEAD`s inside `open()` and `toStateHandle()` (`ForStFlinkFileSystem.java:258-276`, `FileBackedMappingEntrySource.java:65-86`):**
   - For newly flushed/compacted SSTs (`FileBackedMappingEntrySource`), `open()` calls `source.getSize()` (`L275`), which invokes `filePath.getFileSystem().getFileStatus(filePath).getLen()` (`L66`) — firing **an extra blocking remote `HEAD` inside the global lock on every file open**.
   - `toStateHandle()` (`L86`) calls `getSize()` again during checkpoint handoff.
4. **Uncached & doubled remote `exists()` RPCs (`ForStFlinkFileSystem.java:304-322`):** `exists(Path)` calls `delegateFS.exists(mappingEntry.getSourcePath())` (`L320`), and for unmapped paths (`L307`) fires **two** remote RPCs: `delegateFS.exists(f) && delegateFS.getFileStatus(f).isDir()`.
5. **IngestDB scale-in multiplies listings by handles × column families (`ForStIncrementalRestoreOperation.java:750-780, 872, 944`):** `restoreTempDBInstance()` opens a separate temporary DB per restored handle, repeating full `DB::Open` listings, and `exportColumnFamily()` calls `listStatus(new Path(exportBasePath, uuid))` (`L764`) per column family solely to count `.sst` files.

---

## 2. Empirical Measurements (`Flink 2.4.0` + `forstjni 0.1.8` + Docker MinIO)

Reproducible via [ForSt & Async Correctness Reproducers](../experiments/forst-2.4-correctness-repros.md) (`ForStMetadataStormReproTest` + `ForStMinioBenchmarkTest` against Docker `minio/minio:latest`, `512m` RAM / `1` vCPU):

### Exact Measured RPC Slope (In-Process Counting Spy, `ForStMetadataStormReproTest`)
- **`N = 20` SSTs:** `DB::Open` = `171` `getFileStatus` + `51` `exists` = **`222` remote `HEAD`s** | `enableFileDeletions(false)` = **`22` `HEAD`s**.
- **`N = 100` SSTs:** `DB::Open` = `811` `getFileStatus` + `211` `exists` = **`1,022` remote `HEAD`s** | `enableFileDeletions(false)` = **`102` `HEAD`s**.
- **Exact Slope:** **`10.00` remote `HEAD`s/SST** (`8.00` `getFileStatus` + `2.00` `exists`) on `DB::Open`, plus **`1.00` remote `HEAD`/SST** on every checkpoint's `enableFileDeletions(false)`.

### Live Docker MinIO HTTP Benchmark (`ForStMinioBenchmarkTest`, `s3://forst-bench`)

| Workload (Single Subtask) | `DB::Open` HTTP `HEAD`s | `DB::Open` HTTP `GET`s | `DB::Open` Wall Time | `enableFileDeletions` HTTP `HEAD`s | `enableFileDeletions` Wall Time |
|---|---:|---:|---:|---:|---:|
| **`N = 100` SSTs (`0 ms` loopback MinIO)** | **`1,001`** (`10N + 1`) | **`200`** (`2N`) | `1,545 ms` *(628 ms warm)* | **`100`** (`1N`) | `72 ms` *(38 ms warm)* |
| **`N = 500` SSTs (`0 ms` loopback MinIO)** | **`5,001`** (`10N + 1`) | **`1,000`** (`2N`) | **`2,897 ms`** *(2.58s warm)* | **`500`** (`1N`) | `223 ms` |
| **`N = 100` SSTs (`+15 ms` S3 RTT)** | **`1,001`** (`10N + 1`) | **`200`** (`2N`) | **`20,889 ms` (`20.9s`)** | **`100`** (`1N`) | **`2,080 ms` (`2.1s`)** |
| *Linear scaling: `N = 500` SSTs @ `15 ms` S3 RTT* | *`5,001` / subtask* | *`1,000` / subtask* | ***~`75s–104s` serial stall*** | *`500` / subtask* | ***~`7.5s–10.4s` / checkpoint*** |
| *Cluster burst: `P = 256` × `500` SSTs* | ***`1,280,256` `HEAD`s*** | ***`256,000` `GET`s*** | ***`1.54M` S3 RPCs → `503 SlowDown`*** | ***`128,000` `HEAD`s / CP*** | — |

---

## 3. Structural Catch-22 With `FLINK-37686`

Fixing `FLINK-42064` by serving `FileStatus` from in-memory `MappingEntry` metadata directly collides with `FLINK-37686` (`ForStFlinkFileSystem.java:379-400`). Because ForSt splits file ownership between `FileMappingManager` and JobManager's `SharedStateRegistry`, `listStatus()` currently **relies on remote `delegateFS.getFileStatus()` throwing `FileNotFoundException`** to lazily discover and prune `NOT_OWNED` files deleted by the JobManager. Eliminating remote `HEAD`s cleanly requires eliminating TM↔JM ownership split-brain first.
