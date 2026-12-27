---
title: "RocksDB 100% Git Commit Census Receipt (671 Commits / 36 Unported)"
category: experiment
flink_versions: ["1.2", "1.8", "1.14", "1.18", "1.20", "2.0", "2.4", "2.5-SNAPSHOT"]
status: verified
last_verified: 2026-12-27
tags: [experiment, rocksdb, forst, git-census, repo-miner]
---

# Git Commit Census Receipt

- **Repository:** `/Users/vinhpham/Documents/GitHub/flink`
- **HEAD SHA:** `f3753791160`
- **Paths scanned:** `flink-state-backends/flink-statebackend-rocksdb, flink-contrib/flink-statebackend-rocksdb`
- **Compare path:** `flink-state-backends/flink-statebackend-forst` (since `2024-04-01`)
- **Total non-merge commits accounted for:** **671 / 671 (100.0%)**

## Subtractive Bucket Accounting

| Bucket | Commits | Share | Output File |
|---|---:|---:|---|
| `data_loss_correctness` | 87 | 13.0% | `data_loss_correctness.tsv` |
| `perf_memory` | 165 | 24.6% | `perf_memory.tsv` |
| `uncategorized_main` (MUST review — neutral titles) | 211 | 31.4% | `uncategorized_main.tsv` |
| `excluded_noise` (spot-checkable mechanical commits) | 36 | 5.4% | `excluded_noise.tsv` |
| `excluded_non_main` (zero `src/main` changes) | 172 | 25.6% | *(omitted — test/doc/build only)* |
| **TOTAL** | **671** | **100.0%** | `all_main_commits.tsv` (499 `src/main`) |

## Unported Main Commits (`!touches_compare`, since `2024-04-01`): **36**

| Hash | Date | JIRA | Bucket | Subject |
|---|---|---|---|---|
| `91bbaa59dda` | 2026-08-02 | FLINK-40297 | `data_loss_correctness` | [FLINK-40297][runtime] Route TTL-aware value migration through the migrate hook |
| `2d30c035068` | 2026-09-15 | FLINK-40584 | `data_loss_correctness` | [FLINK-40584][state/rocksdb] Clear inherited seek restrictions on bounded iterators |
| `ce32f1ef562` | 2026-09-15 | FLINK-40584 | `data_loss_correctness` | [FLINK-40584][state/rocksdb] Bound MapState and timer prefix iterators |
| `c3e2f30c6a7` | 2026-09-14 | FLINK-40584 | `data_loss_correctness` | [FLINK-40584][state/rocksdb] Check MapState iterator validity before advancing |
| `3e3e270c98d` | 2026-07-07 | FLINK-39923 | `perf_memory` | [FLINK-39923][state] Fix RocksDB Statistics native memory leak (#28489) |
| `5d5184e0427` | 2026-06-26 | FLINK-39998 | `perf_memory` | [FLINK-39998][state] Surface root cause exception when parallel RocksDB state download fails |
| `75120b525b8` | 2026-05-27 | FLINK-39753 | `perf_memory` | [FLINK-39753][state/rocksdb] Close ColumnFamilyOptions from getDescriptor() in Compactor (#28251) |
| `1e367509833` | 2025-11-06 | - | `data_loss_correctness` | [hotfix] Suppress log for reusing sst files (#27197) |
| `31b44d2c050` | 2025-10-22 | FLINK-35556 | `perf_memory` | [FLINK-35556] Harden RocksDBSharedResourcesFactoryTest |
| `dda7045b80c` | 2025-10-22 | FLINK-35556 | `perf_memory` | [FLINK-35556] Fix constant in RocksDBSharedResourcesFactory |
| `b4eaf3ce6fc` | 2025-09-26 | FLINK-38415 | `data_loss_correctness` | [FLINK-38415][checkpoint] Disable auto compaction to prevent Index OutOfBounds |
| `724d3df8927` | 2025-09-26 | FLINK-38415 | `perf_memory` | [FLINK-38415][refactor] Extract single state handle processing logic for testability |
| `c55909c9e35` | 2025-05-19 | - | `data_loss_correctness` | [hotfix][state] Remove duplicate comparing about intersect group range. (#26544) |
| `16e5fbd3c1d` | 2025-05-15 | FLINK-37807 | `perf_memory` | [FLINK-37807][rocksdb] Do not log CancelTaskException during RocksDB building as errors |
| `a31ad06ddc1` | 2025-05-15 | - | `perf_memory` | [hotfix] Log State Backend build exception ASAP |
| `7b5936b515f` | 2025-04-14 | FLINK-37668 | `perf_memory` | [FLINK-37668][state] Make compaction filter related config take effect for RocksDBStateBackend |
| `f2568dee631` | 2025-02-06 | FLINK-35780 | `data_loss_correctness` | [FLINK-35780][state] Support state migration between disabling and enabling state ttl in RocksDBKeyedStateBackend (#25035) |
| `b48ccce1ce2` | 2024-09-18 | FLINK-36714 | `perf_memory` | [FLINK-36714][state] Ignore interrupted in sstmerge.CompactionScheduler#stop |
| `255ca526bf6` | 2024-10-30 | FLINK-4602 | `uncategorized_main` | [FLINK-4602][State] Add constructors for o.a.f.contrib.streaming.state.EmbeddedRocksDBStateBackend to maintain interface compatibility. (#25586) |
| `36c3d778b45` | 2024-09-30 | FLINK-36323 | `uncategorized_main` | [FLINK-36323][State] Remove deprecated FsStateBackend and RocksDBStateBackend |
| `7e1d1457bf6` | 2024-09-19 | FLINK-34511 | `uncategorized_main` | [FLINK-34511][State/rocksdb] Cleanup deprecated APIs in rocksdb state backend |
| `15361471676` | 2024-09-16 | FLINK-14068 | `uncategorized_main` | [FLINK-14068][core] Removes deprecated org.apache.flink.api.common.time.Time (#25250) |
| `95ef07b789b` | 2024-04-17 | FLINK-35580 | `perf_memory` | [FLINK-35580] Improve logging for IngestDB to make key range checks more observable. |
| `830a17155cf` | 2024-06-12 | FLINK-35580 | `uncategorized_main` | [FLINK-35580] Ensure RocksDB working directory is created before opening DB. |
| `42757607f23` | 2024-05-07 | FLINK-35580 | `data_loss_correctness` | [FLINK-35580] Fix synchronization issue when closing RocksDBWriteBatchWrapper |
| `a13b7eaa28a` | 2024-09-05 | FLINK-36149 | `perf_memory` | [FLINK-36149][state] Make the RocksdbCompactFilter parameters take effect directly at the statebackend level. (#25257) |
| `0cde81ab266` | 2024-08-30 | FLINK-35581 | `perf_memory` | [FLINK-35581] Remove comments from the code related to ingestDB (#25263) |
| `0daca7b6db8` | 2024-05-02 | FLINK-35771 | `perf_memory` | [FLINK-35771][s3] Limit the amount of work per s5cmd call |
| `576b30820ff` | 2024-04-12 | FLINK-36108 | `perf_memory` | [FLINK-36108][s3] Wait for state download on cancellation to enforce cleanup |
| `0b0158b4df9` | 2024-04-04 | - | `perf_memory` | [hotfix] Propagate cancellation to RocksDBWriteBatchWrapper during recovery |
| `fb5fd483f91` | 2024-06-12 | FLINK-35570 | `uncategorized_main` | [FLINK-35570][Checkpoint] Consider PlaceholderStreamStateHandle in file merging |
| `20816c906a2` | 2024-06-06 | FLINK-35537 | `uncategorized_main` | [FLINK-35537] Fix exception when setting 'state.backend.rocksdb.compression.per.level' in yaml |
| `9708f9fd657` | 2024-05-29 | FLINK-35501 | `uncategorized_main` | [FLINK-35501] Use common IO thread pool for RocksDB data transfer |
| `5855f535498` | 2024-05-29 | FLINK-35501 | `uncategorized_main` | [FLINK-35501] Replace inheritance with encapsulation for RocksDBStateDataTransfer* |
| `6ee30947a91` | 2024-05-17 | FLINK-32088 | `uncategorized_main` | [FLINK-32088][checkpoint] Space control in file merging |
| `31ea1a9358f` | 2024-04-09 | FLINK-34936 | `data_loss_correctness` | [FLINK-34936][Checkpointing] Register reused shared state handle to FileMergingSnapshotManager |
