---
title: "Source Audit: FLINK-42064 & High-Parallelism S3 HEAD/LIST Metadata Storms in ForSt"
category: source
flink_versions: ["2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-27
sources:
  - "https://issues.apache.org/jira/browse/FLINK-42064 (Status: Created/Open, Affects: 2.3.1)"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../fs/ForStFlinkFileSystem.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../datatransfer/ReusableDataTransferStrategy.java"
  - "apache/flink master (f3753791160): flink-state-backends/flink-statebackend-forst/.../restore/ForStIncrementalRestoreOperation.java"
related:
  - flink-2.4-aec-and-forstfs-audit.md
  - ../topics/forstdb-architectural-critique.md
  - ../topics/custom-statebackend-design-rfc.md
  - ../OPEN_QUESTIONS.md
tags: [source-audit, forst, s3, metadata-storm, flink-42064, restore, rescale, object-storage]
---

# Source Audit: `FLINK-42064` & High-Parallelism S3 `HEAD`/`LIST` Storms in ForSt

Direct source verification of **`FLINK-42064`** (*"ForSt: avoid a remote metadata request per SST file on every directory listing"*, Apache Jira Status: **Created / Open**, Affects `2.3.1`) against `apache/flink` `release-2.4.0` and `master` (`f3753791160`, `2.5-SNAPSHOT`).

**Verdict:** **Unfixed in both `release-2.4.0` and `master` (`f3753791160`).** Zero commits referencing `FLINK-42064` exist in `apache/flink` `HEAD`. Every `listStatus`, `getFileStatus`, and `exists` call in `ForStFlinkFileSystem` executes blocking, serialized remote object-store `HEAD` RPCs per SST file—even when `StreamStateHandle.getStateSize()` was already known in memory during restore.

---

## 1. Verified Code Paths (`master` `f3753791160`)

1. **Serial N+1 `HEAD` loop inside global lock (`ForStFlinkFileSystem.java:365-407`):**
   - `public synchronized FileStatus[] listStatus(Path path)` scans `fileMappingManager.listByPrefix(pathStr)` (`O(N)`) and loops sequentially over every direct child calling `getFileStatus(new Path(mappingFile))` (`L378`).
2. **Uncached remote `HEAD` per SST (`ForStFlinkFileSystem.java:325-343`):**
   - `public synchronized FileStatus getFileStatus(Path path)` calls `delegateFS.getFileStatus(mappingEntry.getSourcePath())` (`L341`) for every non-writing remote file—**discarding** the file size already passed in `StreamStateHandle` during `ReusableDataTransferStrategy.reuseFileFromCheckpoint()` (`ReusableDataTransferStrategy.java:144`).
3. **Uncached & doubled remote `exists()` RPCs (`ForStFlinkFileSystem.java:304-322`):**
   - `public synchronized boolean exists(Path f)` invokes `delegateFS.exists(mappingEntry.getSourcePath())` (`L320`) for mapped files, and when `mappingEntry == null` (`L307`), issues **two** remote calls: `delegateFS.exists(f) && delegateFS.getFileStatus(f).isDir()`.
4. **Scale-in IngestDB multiplies listings by handles × column families (`ForStIncrementalRestoreOperation.java:750-780, 872, 944`):**
   - `restoreTempDBInstance()` opens a **separate temporary RocksDB instance per restored handle** (`L872`/`L944`), triggering full `DB::Open` directory listings on every temp DB.
   - `exportColumnFamily()` then calls `getFileSystem(exportBasePath).listStatus(new Path(exportBasePath, uuid))` (`L764`) for **every column family** solely to count `.sst` files.

---

## 2. Quantitative Burst Impact on S3

During `DB::Open`, RocksDB/ForSt performs ~5–6 directory listing passes (trash cleanup, unreferenced SSTs, WALs, old `OPTIONS`, obsolete files, `SstFileManager`), plus per-file `exists()`/`getFileStatus()` checks.

| Parameter | Example Production Scale | Formula / Result |
|---|---|---|
| Subtasks (`P`) × SSTs (`N`) × `DB::Open` listings (`L`) | `256` subtasks × `500` SSTs × `6` listings | **`3,000` serial `HEAD`s per subtask** · **`768,000` `HEAD` burst cluster-wide** |
| Per-subtask serial metadata stall (`15 ms` S3 `HEAD` RTT) | `3,000 × 15 ms` under `synchronized` lock | **`45 seconds` pure serial stall** before reading a single state block (parallel file-open threads blocked on one monitor) |
| AWS S3 prefix throttle ceiling | `5,500` GET/HEAD RPS per partitioned prefix | `768k` concurrent burst easily trips **`503 SlowDown`** & retry cascades on rescale/failover |

---

## 3. Structural Catch-22 With `FLINK-37686`

Fixing `FLINK-42064` by serving `FileStatus` from in-memory `MappingEntry` metadata directly collides with `FLINK-37686` (`ForStFlinkFileSystem.java:379-400`). Because ForSt splits file ownership between `FileMappingManager` and JobManager's `SharedStateRegistry`, `listStatus()` currently **relies on remote `delegateFS.getFileStatus()` throwing `FileNotFoundException`** to lazily discover and prune `NOT_OWNED` files deleted by the JobManager. Eliminating remote `HEAD`s requires eliminating TM↔JM ownership split-brain first.

## 4. Design Requirement for Custom StateBackends

- **Manifest-authoritative metadata (`0` `HEAD`/`LIST` on open/restore):** Store every immutable segment's `(objectId, byteSize, keyGroupRange, checksum)` inside the checkpoint manifest. Open and restore read the manifest once and issue direct ranged `GET`s—never calling `listStatus` or `exists` on remote object storage.
