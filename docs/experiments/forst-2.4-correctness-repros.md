---
title: "Experiment: Deterministic JUnit 5 Reproducers for Flink 2.4.0 ForSt & Async-State Bugs"
category: experiment
flink_versions: ["2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-26
sources:
  - sources/flink-2.4-correctness-and-dataloss-audit.md
related:
  - topics/forstdb-architectural-critique.md
  - OPEN_QUESTIONS.md
tags: [experiment, repro, junit, forst, async-state, data-loss, cache-corruption, object-reuse, flink-2.4]
---

# Experiment: Deterministic JUnit 5 Reproducers (`Flink 2.4.0`)

Self-contained Maven + JUnit 5 test suite in `docs/experiments/forst-correctness-repro/` running directly against published Maven Central artifacts **`org.apache.flink:flink-statebackend-forst:2.4.0`** and **`org.apache.flink:flink-runtime:2.4.0`** (also verified present on `apache/flink` `master` commit `f3753791160`).

## Environment & How to Run
- **Flink artifacts:** `2.4.0` (`flink-statebackend-forst`, `flink-runtime`)
- **JDK / Maven:** OpenJDK 25.0.5 (`--release 17`), Apache Maven 3.9.9, macOS arm64
- **Command:**
  ```bash
  mvn -f docs/experiments/forst-correctness-repro/pom.xml test
  ```

## Verified Results (2026-12-26)
`Tests run: 5, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 0.090 s`

| Test Method | Target Class (`2.4.0`) | Proven Bug Behavior |
| :--- | :--- | :--- |
| `repro1a_cachedOutputStreamPublishesCorruptFileWhenCacheCloseFails` | `CachedDataOutputStream` + `FileBasedCache` | `close()` calls `putIntoCache(size)` before `cacheOutputStream.close()`. When `close()` throws `IOException`, remote file has 33 valid bytes, local cache file has **0 bytes**, and `FileBasedCache.open()` serves **EOF (`-1`)** as `EntryStatus.LOADED`. |
| `repro1b_concurrentReaderSeesTruncatedLocalFileBeforeCacheCloseCompletes` | `CachedDataOutputStream` + `FileBasedCache` | A concurrent reader calling `FileBasedCache.open()` while `cacheOutputStream.close()` is flushing immediately observes `EntryStatus.LOADED` and reads **EOF (`-1`)** instead of 29 valid bytes. |
| `repro2a_asyncRecordOrderSilentlyOverwritesReusedRecord` | `AsyncKeyOrderedProcessing` (`RECORD_ORDER`) | Deferring `() -> processor.accept(record)` without copying causes reused records (as under `pipeline.object-reuse` + `ChainingOutput`) to **silently drop `"k1:FIRST"` and process `"k1:SECOND"` twice**. |
| `repro2b_keyAccountingUnitBreaksAndLeaksLockOnMutableReusedKey` | `KeyAccountingUnit` | Mutating a reused key in-place while in-flight causes `release()` to throw `IllegalStateException` and **permanently leaks the key lock** (`occupiedCount() == 1`). |
| `repro3_giveUpOwnershipCausesOrphanedSstAndLiveReadFailure` | `ForStFlinkFileSystem` + `FileMappingManager` | Irreversible `giveUpOwnership()` (`NOT_OWNED`) leaves the physical SST **orphaned forever** on `forStFs.delete()` after checkpoint abort, and crashes live `forStFs.open().read()` with `IOException` if JM deletes a `NOT_OWNED` file while still mapped. |

## Source Code
- [pom.xml](forst-correctness-repro/pom.xml)
- [ForStAndAsyncCorrectnessReproTest.java](forst-correctness-repro/src/test/java/io/flinkknowledge/ForStAndAsyncCorrectnessReproTest.java)
