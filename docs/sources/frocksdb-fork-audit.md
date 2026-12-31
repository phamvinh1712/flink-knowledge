---
title: "Source Audit: FRocksDB Fork Diff & Rationale (4.11.2 → 8.10.0)"
category: source
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-31
sources:
  - https://github.com/ververica/frocksdb
  - https://github.com/facebook/rocksdb
  - https://github.com/apache/flink
related:
  - topics/rocksdb-architecture-and-flink-fit.md
  - topics/rocksdb-statebackend-internals.md
  - sources/rocksdb-disk-reduction-config-audit.md
tags: [frocksdb, rocksdb, jni, compaction-filter, perf-context, ingestdb, ttl, audit]
---

# Source Audit: FRocksDB Fork Diff & Rationale (`4.11.2` → `8.10.0`)

Direct git audit of **`ververica/frocksdb`** across all 7 release branches (`FRocksDB-4.11.2`, `5.17.2`, `6.10.2`, `6.11.6`, `6.20.3`, `8.5.3`, `8.10.0`) compared against upstream **`facebook/rocksdb`** and call sites in **`apache/flink`** (`master` / `2.5-SNAPSHOT`, `<rocksdb.version>8.10.0-ververica-1.0</rocksdb.version>` in `pom.xml:233`).

## Executive Summary

Unlike `ForStDB`, **FRocksDB is NOT a divergent storage engine**. On `origin/FRocksDB-8.10.0` (head `7a7672305`), the fork is **exactly `26` commits (`44` files, `+2,572 / -255` lines)** ahead of upstream RocksDB `8.10.0` (`54d628602`):
- **2 permanent Flink-only engine/build patches** (never merged upstream: C++ `FlinkCompactionFilter` and `-DNPERF_CONTEXT`).
- **10 cherry-picked upstream RocksDB `8.11+` bugfixes/enhancements** (primarily unblocking Flink `2.0` `IngestDB` rescaling, range compaction, and compaction parallelism).
- **12 packaging, CI, and dependency-pinning commits** shipping `com.ververica:frocksdbjni` as a 10-target static fat JAR.

## 1. The 2 Permanent Flink-Only Patches (Why Flink Still Cannot Drop FRocksDB)

### 1.1 `FlinkCompactionFilter` (C++ Native TTL Eviction)
- **Commits:** `d606c9450` (`[FLINK-10471]`, 15 files, `+1,415/-3`), `927b17e10` (avoid unconditional `ToString(true)` in non-debug builds), `09e645b80` (`[FLINK-23346]`), `96705d214` (namespace hotfix).
- **Files:** `utilities/flink/flink_compaction_filter.{h,cc}`, `java/rocksjni/flink_compactionfilterjni.cc`, `java/src/main/java/org/rocksdb/FlinkCompactionFilter.java`.
- **Flink call site:** `RocksDbTtlCompactFiltersManager.java` (`createForValue`, `createForMap`, `createForFixedElementList`, `createForList`).
- **Why it exists:**
  - RocksJava's `AbstractCompactionFilter` exists upstream, but invoking Java over JNI for every KV entry inside C++ background compaction threads destroys compaction throughput and triggers JVM GC pauses on multi-hundred-GB state.
  - `FlinkCompactionFilter` decodes Flink's 8-byte big-endian TTL timestamp directly in C++ (`timestamp_offset = 0` for `ValueState`, `1` for `MapState` null-flag prefix, fixed stride for fixed-length `ListState`), polls the Java `TimeProvider` only once every `query_time_after_num_entries` (default `1,000`), and crosses JNI (`ListElementFilter::NextUnexpiredOffset`) *only* for variable-length `ListState` element boundaries.
  - **`FLINK-23346` (`09e645b80`):** Fixed a native JVM core dump in `CheckAndRethrowException` where `env->ExceptionDescribe()` cleared the pending JNI exception before `env->Throw(env->ExceptionOccurred())` passed `NULL`.
  - **Why not upstream:** Meta's `facebook/rocksdb` rejects application-specific binary codecs (`utilities/flink/` still does not exist in upstream `rocksdb` as of PR `#16014+`).

### 1.2 `-DNPERF_CONTEXT` Default Compile Flag (Replacing `FLINK-19710`)
- **Commits:** `7a7672305` (`[FLINK-35575]`, `Makefile` + `.circleci/config.yml` on `FRocksDB-8.10.0`); predecessor `d6f50f330` (`[FLINK-19710]` on `6.11.6`, `6.20.3`, `8.5.3`).
- **Why it exists:**
  - Upstream RocksDB migrated `PerfContext` from GCC `__thread` to C++11 `thread_local`. Inside a dynamically loaded JNI shared library (`-fPIC` `.so`), C++11 `thread_local` emits dynamic TLS guard/lookup calls (`__tls_get_addr`) on every hot-path `Get`/`Put`/`Next`, causing measurable throughput regression in Flink state benchmarks (`FLINK-19710`).
  - On `FRocksDB-6.x`/`8.5.3`, Flink maintained a 587-line revert (`+95/-492`) back to `__thread`. On `FRocksDB-8.10.0`, Flink replaced that fragile revert with a 6-line `Makefile` default (`DISABLE_PERF_CONTEXT ?= 1` → `-DNPERF_CONTEXT`) because Flink never exposes RocksDB's `PerfContext` to Java callers.

## 2. The 10 Upstream RocksDB `8.11+` Cherry-Picks in `FRocksDB-8.10.0`

Flink `1.19–1.20` had to explicitly deactivate `IngestDB` rescale and async post-rescale compaction (`268a30802ed`, `FLINK-31238`) until `FRocksDB-8.10.0` (`FLINK-35579`/`FLINK-35578`) landed these backports:

| Category | FRocksDB Commit (Upstream PR) | Why Flink Needed It Urgently |
| :--- | :--- | :--- |
| **`IngestDB` L0 epoch corruption** | `051f508a0` (`#12602`) | `CreateColumnFamilyWithImport()` (`RocksDBOperationUtils.java:376`) reused source CF L0 epoch numbers; after intra-L0 compaction, L0 files shared an epoch with overlapping key ranges → DB corruption. |
| **`IngestDB` min/max key overlap check** | `ed46268ea` (`#12526`) | `ImportColumnFamilyJob::Prepare` miscomputed CF smallest/largest keys and failed to detect overlapping CFs during rescale import. |
| **Ingested SST older seqno bug** | `8fe04d84e` (`#12257`) | `ExternalSstFileIngestionJob` could assign an older sequence number to newly ingested data, causing reads to return stale overwritten values. |
| **`ClipColumnFamily` wrong CF handle** | `39abded9c` (`#12219`) | `ClipColumnFamily` omitted the `ColumnFamilyHandle` when calling `CompactRange`, compacting only the default CF and failing to physically delete clipped SSTs in state CFs. |
| **RocksJava `compactRange` `null` bound bug** | `ef430fc72` (`#12328`) + `5db6ad70c` (`#12333`) | `db.compactRange(cf, start, null)` converted Java `null` to empty slice `""` instead of C++ `nullptr`, breaking open-ended rescale range compactions in `RocksDBIncrementalCheckpointUtils.java:292-310`. |
| **Compaction debt speedup (3 PRs)** | `d313386ca` (`#12130`), `a826affca` (`#12236`), `69ba29adf` (`#12306`) | Upstream self-throttled per-DB compaction threads unless `soft_pending_compaction_bytes_limit` was approached; Flink sets high limits to avoid write stalls, leaving rescale/TTL compactions single-threaded until debt-ratio & marked-file triggers were backported. |
| **Native SST CRC32C checksums + JNI fix** | `703d00a69` (`#11770`), `3e4e540d5` (`#12474`) | Exposes RocksDB's native file checksum via `getLiveFilesMetadata()` without re-reading multi-GB SSTs in Java; `#12474` fixed the JNI `SstFileMetaData` constructor signature crash introduced by `#11770` on `getColumnFamilyMetaData()`. |

## 3. Historical FRocksDB Fork Patches That Graduated Upstream (`2017–2024`)

Tracking earlier branches shows why FRocksDB was originally forked and how almost every non-TTL patch eventually merged upstream:

1. **`FRocksDB-4.11.2` (`0427a862b`, `FLINK-5756`, Apr 2017 — 1 line):** The original reason FRocksDB was created. RocksJava's `StringAppendOperator` mapped to `"stringappend"` (using `PartialMerge`, **O(N²) copying** on `RocksDBListState.add()`). FRocksDB changed 1 string to `"stringappendtest"` to unlock O(N) `PartialMergeMulti`. Later merged upstream.
2. **`FRocksDB-5.17.2` (`d21562490`, `#4492`/`#4579`/`#4695`/`#4589`, `FLINK-15034`, 2019):** Added variable-length delimiter `StringAppendOperator` + backported `WriteBufferManager` and `BlockBasedTableConfig` JNI so `RocksDBMemoryControllerUtils` could cap native RocksDB memory inside Flink TaskManager managed memory. Merged in upstream `6.x+`.
3. **`FRocksDB-6.20.3` (`ebed4b132` `FLINK-30457`, `#9254`/`#9662`, `3eac40960` `FLINK-30321`, 2021–2023):** Backported `periodic_compaction_seconds` RocksJava bindings, Apple Silicon ARM64 macOS `.jnilib`, and `zlib 1.2.13` CVE fix. Merged in upstream `8.x`.
4. **`FRocksDB-8.5.3` (`fa05ea41e`, 676 lines, 2023):** Added RocksJava JNI for `CreateColumnFamilyWithImport` to power Flink `IngestDB` rescale (`FLINK-31238`). Merged into upstream RocksDB `8.9+`.

## 4. Packaging & Release Cadence (`FROCKSDB-RELEASE.md`)

- Publishes **`com.ververica:frocksdbjni`** as a single cross-built static fat JAR bundling 10 native libraries (`linux32/64`, `aarch64`, `ppc64le` × `glibc`/`musl`, macOS `.jnilib` with `ROCKSDB_DISABLE_JEMALLOC=true` per upstream `#5787`, and Windows x64 `.dll`).
- Allows Flink to ship urgent static C dependency CVE fixes (`bzip2 1.0.8` via `FLINK-21411`, `zlib 1.2.13` via `FLINK-30321`) and CI/folly pin fixes (`#12795`, `#12801`) without waiting on Meta's `rocksdbjni` release cadence.
