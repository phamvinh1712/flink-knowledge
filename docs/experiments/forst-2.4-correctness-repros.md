---
title: "Experiment: Deterministic JUnit 5 Reproducers & MinIO Benchmark for Flink 2.4.0 ForSt Bugs"
category: experiment
flink_versions: ["2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-27
sources:
  - sources/flink-2.4-correctness-and-dataloss-audit.md
  - sources/flink-42064-s3-metadata-storm-audit.md
related:
  - topics/forstdb-architectural-critique.md
  - OPEN_QUESTIONS.md
tags: [experiment, repro, benchmark, minio, junit, forst, async-state, data-loss, flink-42064, flink-2.4]
---

# Experiment: Deterministic JUnit 5 Reproducers & MinIO Benchmark (`Flink 2.4.0`)

Self-contained Maven + JUnit 5 test suite in `docs/experiments/forst-correctness-repro/` running directly against published Maven Central artifacts **`org.apache.flink:flink-statebackend-forst:2.4.0`** (`com.ververica:forstjni:0.1.8`) and **`org.apache.flink:flink-runtime:2.4.0`** (also verified present on `apache/flink` `master` commit `f3753791160`).

## Environment & How to Run
- **Flink artifacts:** `2.4.0` (`flink-statebackend-forst`, `flink-runtime`, `forstjni:0.1.8`)
- **JDK / Maven:** OpenJDK 25.0.5 (`--release 17`), Apache Maven 3.9.9, macOS arm64
- **Offline reproducers (`6` tests, ~0.45 s):**
  ```bash
  mvn -o -f docs/experiments/forst-correctness-repro/pom.xml test
  ```
- **Live Docker MinIO `FLINK-42064` benchmark (`+1` test, ~35 s):**
  ```bash
  docker run -d --name forst-minio-bench --memory=512m --cpus=1 -p 127.0.0.1:9000:9000 \
    -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin minio/minio:latest server /data
  docker exec forst-minio-bench mc alias set local http://127.0.0.1:9000 minioadmin minioadmin
  docker exec forst-minio-bench mc mb --ignore-existing local/forst-bench
  docker exec forst-minio-bench mc anonymous set public local/forst-bench
  mvn -o -f docs/experiments/forst-correctness-repro/pom.xml test -Dminio.endpoint=http://127.0.0.1:9000
  docker rm -f forst-minio-bench
  ```

## Verified Results (`2026-12-27`)
`Tests run: 7, Failures: 0, Errors: 0, Skipped: 0` (`0.45 s` offline `6/6`; `33.25 s` live Docker MinIO benchmark)

| Test Method | Target Class (`2.4.0`) | Proven Bug / Measured Behavior |
| :--- | :--- | :--- |
| `repro1a_cachedOutputStreamPublishesCorruptFileWhenCacheCloseFails` | `CachedDataOutputStream` + `FileBasedCache` | `close()` calls `putIntoCache(size)` before `cacheOutputStream.close()`. When `close()` throws `IOException`, remote file has 33 valid bytes, local cache file has **0 bytes**, and `FileBasedCache.open()` serves **EOF (`-1`)** as `EntryStatus.LOADED`. |
| `repro1b_concurrentReaderSeesTruncatedLocalFileBeforeCacheCloseCompletes` | `CachedDataOutputStream` + `FileBasedCache` | A concurrent reader calling `FileBasedCache.open()` while `cacheOutputStream.close()` is flushing immediately observes `EntryStatus.LOADED` and reads **EOF (`-1`)** instead of 29 valid bytes. |
| `repro2a_asyncRecordOrderSilentlyOverwritesReusedRecord` | `AsyncKeyOrderedProcessing` (`RECORD_ORDER`) | Deferring `() -> processor.accept(record)` without copying causes reused records (as under `pipeline.object-reuse` + `ChainingOutput`) to **silently drop `"k1:FIRST"` and process `"k1:SECOND"` twice**. |
| `repro2b_keyAccountingUnitBreaksAndLeaksLockOnMutableReusedKey` | `KeyAccountingUnit` | Mutating a reused key in-place while in-flight causes `release()` to throw `IllegalStateException` and **permanently leaks the key lock** (`occupiedCount() == 1`). |
| `repro3_giveUpOwnershipCausesOrphanedSstAndLiveReadFailure` | `ForStFlinkFileSystem` + `FileMappingManager` | Irreversible `giveUpOwnership()` (`NOT_OWNED`) leaves the physical SST **orphaned forever** on `forStFs.delete()` after checkpoint abort, and crashes live `forStFs.open().read()` with `IOException` if JM deletes a `NOT_OWNED` file while still mapped. |
| `repro4_flink42064_linearRemoteHeadStormOnRestoreAndCheckpoint` | `ForStFlinkFileSystem` + `FlinkEnv` + `org.forstdb.RocksDB` | Counts exact delegateFS RPCs on real `DB::Open` (`N=20` → `222` `HEAD`s; `N=100` → `1,022` `HEAD`s) and `enableFileDeletions(false)` (`22` → `102` `HEAD`s), proving exact **`10.00` remote `HEAD`s/SST on restore** + **`1.00` `HEAD`/SST on every checkpoint**. |
| `benchmark_flink42064_minioRestoreStorm` *(Docker MinIO)* | `ForStFlinkFileSystem` over live HTTP S3 (`minio/minio`) | Real Docker MinIO HTTP measurements: `N=100` (`0 ms`) = **`1,001` `HEAD` + `200` `GET` (`1,545 ms`)**; `N=500` (`0 ms`) = **`5,001` `HEAD` + `1,000` `GET` (`2,897 ms`)**; `N=100` (`+15 ms` RTT) = **`20,889 ms` (`20.9 s`)** on `DB::Open` + **`2,080 ms` (`2.1 s`)** on `enableFileDeletions`. |

## Source Code
- [pom.xml](forst-correctness-repro/pom.xml)
- [ForStAndAsyncCorrectnessReproTest.java](forst-correctness-repro/src/test/java/io/flinkknowledge/ForStAndAsyncCorrectnessReproTest.java)
- [ForStMetadataStormReproTest.java](forst-correctness-repro/src/test/java/io/flinkknowledge/ForStMetadataStormReproTest.java)
- [ForStMinioBenchmarkTest.java](forst-correctness-repro/src/test/java/io/flinkknowledge/ForStMinioBenchmarkTest.java)
