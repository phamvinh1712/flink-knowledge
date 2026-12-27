# LLM-Classified Cluster Report (100% Rust Pipeline)

- **Scope:** repo=`apache/flink`, module=`flink-statebackend-rocksdb`, compare_target=`flink-statebackend-forst`
- **Commits classified:** **36 / 36 (100.0% accounted)**
- **Jira metadata enriched:** **32 / 36**
- **Real bugs vs. non-bugs:** **17 bugs**, **19 features/refactors**
- **Classifier model:** `flash`

## Cluster Summary

| Cluster | Count | Real Bugs | `likely_affected` in `flink-statebackend-forst` |
|---|---:|---:|---:|
| `data_loss_or_unrestorable` | 1 | 1 | 0 |
| `silent_corruption_or_wrong_result` | 1 | 1 | 0 |
| `crash_or_recovery_failure` | 7 | 7 | 1 |
| `memory_leak_or_oom` | 3 | 3 | 0 |
| `perf_or_compaction_or_io` | 1 | 1 | 0 |
| `config_or_observability_bug` | 4 | 4 | 0 |
| `non_bug_feature_or_refactor` | 19 | 0 | 0 |
| **TOTAL** | **36** | **17** | **1** |

## Regex vs. LLM Disagreements (11 caught by diff + Jira reading)

| Delta Type | SHA | JIRA | Regex Bucket | LLM Cluster | Root Cause |
|---|---|---|---|---|---|
| `regex_false_positive` | `91bbaa59dda` | FLINK-40297 | `data_loss_correctness` | `non_bug_feature_or_refactor` | Threads the persisted prior TypeSerializerSnapshot through RocksDB state restoration into TtlAwareSerializer.migrateValueFromPriorSerializer so FLIP-527 migrate hooks can adapt values without changing current behavior. |
| `regex_false_positive` | `1e367509833` | - | `data_loss_correctness` | `non_bug_feature_or_refactor` | Demotes the reused SST files log message in RocksIncrementalSnapshotStrategy from INFO to TRACE to reduce log verbosity without altering state or checkpoint behavior. |
| `regex_false_positive` | `c55909c9e35` | - | `data_loss_correctness` | `non_bug_feature_or_refactor` | Removes a redundant duplicate .thenComparing(Score::getIntersectGroupRange) call in RocksDBIncrementalCheckpointUtils without changing comparison behavior. |
| `regex_false_positive` | `f2568dee631` | FLINK-35780 | `data_loss_correctness` | `non_bug_feature_or_refactor` | Adds support for migrating RocksDB state between TTL-disabled and TTL-enabled schemas using TtlAwareSerializer and TtlTimeProvider. |
| `upgraded_from_perf_to_reliability` | `b48ccce1ce2` | FLINK-36714 | `perf_memory` | `crash_or_recovery_failure` | CompactionScheduler#stop called interruptible awaitTermination, allowing thread interruption during close to abort waiting for scheduled SST merge tasks. |
| `regex_false_negative_caught` | `830a17155cf` | FLINK-35580 | `uncategorized_main` | `crash_or_recovery_failure` | RocksDBOperationUtils.openDB did not ensure the RocksDB working directory existed before calling RocksDB.open, causing DB open failures. |
| `upgraded_from_perf_to_reliability` | `576b30820ff` | FLINK-36108 | `perf_memory` | `crash_or_recovery_failure` | RocksDBStateDownloader did not wait for in-flight download futures on cancellation before cleanup, risking incomplete cleanup of downloaded state files. |
| `upgraded_from_perf_to_reliability` | `0b0158b4df9` | - | `perf_memory` | `crash_or_recovery_failure` | RocksDB restore operations did not register RocksDBWriteBatchWrapper with cancelStreamRegistryForRestore, causing cancelled slow recoveries (>30s) to trigger TaskManager shutdown. |
| `regex_false_negative_caught` | `fb5fd483f91` | FLINK-35570 | `uncategorized_main` | `data_loss_or_unrestorable` | RocksDBSnapshotStrategyBase created PlaceholderStreamStateHandle without propagating whether the referenced handle is a file-merged handle, breaking file-merging lifecycle tracking. |
| `regex_false_negative_caught` | `20816c906a2` | FLINK-35537 | `uncategorized_main` | `config_or_observability_bug` | EmbeddedRocksDBStateBackend serialized merged list-typed config values via validValue.toString() (producing bracketed strings like '[NO_COMPRESSION]') instead of preserving the raw config map string. |
| `regex_false_positive` | `31ea1a9358f` | FLINK-34936 | `data_loss_correctness` | `non_bug_feature_or_refactor` | Collects reused SST handles in RocksIncrementalSnapshotStrategy and reports them via checkpointStreamFactory.reusePreviousStateHandle on completion for file-merging cleanup tracking. |

## Cluster: `data_loss_or_unrestorable` (1)

| SHA | Date | JIRA | Sev | Compare Status | Root Cause | Evidence Quote |
|---|---|---|---|---|---|---|
| `fb5fd483f91` | 2024-06-12 | FLINK-35570 | `high` | `check_needed` | RocksDBSnapshotStrategyBase created PlaceholderStreamStateHandle without propagating whether the referenced handle is a file-merged handle, breaking file-merging lifecycle tracking. | `take {{PlaceholderStreamStateHandle}} into account during lifecycle, since it can be a file merged one.` |

## Cluster: `silent_corruption_or_wrong_result` (1)

| SHA | Date | JIRA | Sev | Compare Status | Root Cause | Evidence Quote |
|---|---|---|---|---|---|---|
| `2d30c035068` | 2026-09-15 | FLINK-40584 | `high` | `check_needed` | getRocksIteratorBoundedByPrefix copied the backend ReadOptions without clearing prefixSameAsStart or iterate_lower_bound, causing bounded scans to silently drop keys when an options factory set them globally. | `and silently drop keys inside the bound: the first stops at the next` |

## Cluster: `crash_or_recovery_failure` (7)

| SHA | Date | JIRA | Sev | Compare Status | Root Cause | Evidence Quote |
|---|---|---|---|---|---|---|
| `c3e2f30c6a7` | 2026-09-14 | FLINK-40584 | `high` | `check_needed` | Refilling RocksDBMapIterator after MapState.remove() deleted the resume key left currentEntry.deleted false even when the resumed seek was invalid, violating the RocksDB API contract by calling iterator.next() on an invalid iterator. | `A resumed seek can therefore return an invalid iterator even if 'deleted' is false.` |
| `b4eaf3ce6fc` | 2025-09-26 | FLINK-38415 | `high` | `not_applicable` | Temporary RocksDB instances created during incremental ingest-DB restore left auto-compactions enabled, causing background compaction races and an IndexOutOfBoundsException during handle merging. | `columnFamilyOptionsFactory.apply(stateName).setDisableAutoCompactions(true);` |
| `b48ccce1ce2` | 2024-09-18 | FLINK-36714 | `medium` | `not_applicable` | CompactionScheduler#stop called interruptible awaitTermination, allowing thread interruption during close to abort waiting for scheduled SST merge tasks. | `if (!awaitTerminationUninterruptibly(scheduledExecutor, 5, TimeUnit.SECONDS)) {` |
| `830a17155cf` | 2024-06-12 | FLINK-35580 | `medium` | `check_needed` | RocksDBOperationUtils.openDB did not ensure the RocksDB working directory existed before calling RocksDB.open, causing DB open failures. | `if (!pathFile.exists() && !pathFile.mkdirs() && !pathFile.isDirectory()) {` |
| `42757607f23` | 2024-05-07 | FLINK-35580 | `high` | `likely_affected` | Concurrent closing of RocksDBWriteBatchWrapper during task cancellation caused a synchronization issue, fixed via a volatile cancelled flag and CancelCloseable. | `private volatile boolean cancelled;` |
| `576b30820ff` | 2024-04-12 | FLINK-36108 | `medium` | `check_needed` | RocksDBStateDownloader did not wait for in-flight download futures on cancellation before cleanup, risking incomplete cleanup of downloaded state files. | `FutureUtils.ConjunctFuture<Void> downloadFuture` |
| `0b0158b4df9` | 2024-04-04 | - | `high` | `check_needed` | RocksDB restore operations did not register RocksDBWriteBatchWrapper with cancelStreamRegistryForRestore, causing cancelled slow recoveries (>30s) to trigger TaskManager shutdown. | `prevents TM shutdown in case when the task is cancelled` |

## Cluster: `memory_leak_or_oom` (3)

| SHA | Date | JIRA | Sev | Compare Status | Root Cause | Evidence Quote |
|---|---|---|---|---|---|---|
| `3e3e270c98d` | 2026-07-07 | FLINK-39923 | `critical` | `check_needed` | RocksDB Statistics JNI objects allocated for ticker metrics were never closed in RocksDBNativeMetricMonitor.close() or on partial RocksDBHandle initialization, leaking native shared_ptr memory across backend rebuilds until OOMKill. | `Wrapper holds a JNI shared_ptr that leaks without explicit close. See FLINK-39923.` |
| `75120b525b8` | 2026-05-27 | FLINK-39753 | `critical` | `not_applicable` | Compactor.compact() called ColumnFamilyHandle.getDescriptor().getOptions() without closing the allocated native ColumnFamilyOptions, leaking the wrapper and keeping the shared LRUCache reference count pinned until OOM. | `leaking it keeps the LRUCache alive and grows native memory until OOM.` |
| `dda7045b80c` | 2025-10-22 | FLINK-35556 | `medium` | `check_needed` | RocksDBSharedResourcesFactory.SLOT_SHARED_MANAGED passed false instead of true for the managed-memory flag, preventing slot-shared RocksDB memory from being tracked as Flink-managed. | `-    SLOT_SHARED_MANAGED(false, MemoryShareScope.SLOT) {` |

## Cluster: `perf_or_compaction_or_io` (1)

| SHA | Date | JIRA | Sev | Compare Status | Root Cause | Evidence Quote |
|---|---|---|---|---|---|---|
| `ce32f1ef562` | 2026-09-15 | FLINK-40584 | `high` | `check_needed` | Unbounded RocksDB iterators in RocksDBMapState and RocksDBCachingPriorityQueueSet lacked iterate_upper_bound, forcing prefix seeks to scan across unrelated tombstones to the end of the column family. | `Without an upper bound it keeps stepping over deletion markers and overwritten entries` |

## Cluster: `config_or_observability_bug` (4)

| SHA | Date | JIRA | Sev | Compare Status | Root Cause | Evidence Quote |
|---|---|---|---|---|---|---|
| `5d5184e0427` | 2026-06-26 | FLINK-39998 | `medium` | `check_needed` | CompletableFuture.get() stripped the CompletionException wrapper and its suppressed exception list from parallel download failures, causing RocksDBStateDownloader to surface a cascade ClosedChannelException instead of the root cause. | `Capture the raw CompletionException before get() strips it.` |
| `16e5fbd3c1d` | 2025-05-15 | FLINK-37807 | `low` | `check_needed` | Task cancellation while building RocksDBKeyedStateBackend logged a failure warning and threw an unexpected exception instead of logging info and wrapping CancelTaskException. | `logger.info("RocksDB state backend build cancelled");` |
| `7b5936b515f` | 2025-04-14 | FLINK-37668 | `medium` | `check_needed` | COMPACT_FILTER_QUERY_TIME_AFTER_NUM_ENTRIES and COMPACT_FILTER_PERIODIC_COMPACTION_TIME were omitted from CANDIDATE_CONFIGS and periodic compaction seconds were not applied to ColumnFamilyOptions. | `it cannot work due to ignorant of RocksDB CANDIDATE_CONFIGS.` |
| `20816c906a2` | 2024-06-06 | FLINK-35537 | `medium` | `check_needed` | EmbeddedRocksDBStateBackend serialized merged list-typed config values via validValue.toString() (producing bracketed strings like '[NO_COMPRESSION]') instead of preserving the raw config map string. | `Could not parse value '[NO_COMPRESSION]' for key 'state.backend.rocksdb.compression.per.level'.` |

## Cluster: `non_bug_feature_or_refactor` (19)

| SHA | Date | JIRA | Sev | Compare Status | Root Cause | Evidence Quote |
|---|---|---|---|---|---|---|
| `91bbaa59dda` | 2026-08-02 | FLINK-40297 | `none` | `check_needed` | Threads the persisted prior TypeSerializerSnapshot through RocksDB state restoration into TtlAwareSerializer.migrateValueFromPriorSerializer so FLIP-527 migrate hooks can adapt values without changing current behavior. | `Behavior is unchanged: migrate defaults to identity, so every existing state type migrates exactly as before.` |
| `1e367509833` | 2025-11-06 | - | `none` | `not_applicable` | Demotes the reused SST files log message in RocksIncrementalSnapshotStrategy from INFO to TRACE to reduce log verbosity without altering state or checkpoint behavior. | `LOG.info("Will re-use {} SST files. {}", sstFiles.size(), sstFiles);` |
| `31b44d2c050` | 2025-10-22 | FLINK-35556 | `none` | `not_applicable` | Adds @VisibleForTesting getters isManaged() and getShareScope() to RocksDBSharedResourcesFactory solely to harden unit tests without changing runtime behavior. | `import org.apache.flink.annotation.VisibleForTesting;` |
| `724d3df8927` | 2025-09-26 | FLINK-38415 | `none` | `not_applicable` | Extracts single state-handle processing from RocksDBIncrementalRestoreOperation into DistributeStateHandlerHelper to improve separation of concerns and testability. | `encapsulates the logic for processing a single state handle.` |
| `c55909c9e35` | 2025-05-19 | - | `none` | `not_applicable` | Removes a redundant duplicate .thenComparing(Score::getIntersectGroupRange) call in RocksDBIncrementalCheckpointUtils without changing comparison behavior. | `.thenComparing(Score::getIntersectGroupRange)` |
| `a31ad06ddc1` | 2025-05-15 | - | `none` | `check_needed` | Adds an early warning log when RocksDBKeyedStateBackendBuilder fails before resource cleanup runs in case close blocks or throws. | `// log ASAP because close can block or fail too` |
| `f2568dee631` | 2025-02-06 | FLINK-35780 | `none` | `check_needed` | Adds support for migrating RocksDB state between TTL-disabled and TTL-enabled schemas using TtlAwareSerializer and TtlTimeProvider. | `ttlAwareNewSerializer.migrateValueFromPriorSerializer(` |
| `255ca526bf6` | 2024-10-30 | FLINK-4602 | `none` | `not_applicable` | Adds delegating constructors to EmbeddedRocksDBStateBackend to maintain interface compatibility during package cleanup. | `public EmbeddedRocksDBStateBackend(boolean enableIncrementalCheckpointing)` |
| `36c3d778b45` | 2024-09-30 | FLINK-36323 | `none` | `not_applicable` | Deletes deprecated RocksDBStateBackend, RocksDBStateBackendFactory, and LegacyEnumBridge classes for Flink 2.0. | `Those two state backends should be removed in Flink 2.0.` |
| `7e1d1457bf6` | 2024-09-19 | FLINK-34511 | `none` | `not_applicable` | Removes deprecated RocksDB state backend APIs and deletes DefaultConfigurableOptionsFactory. | `[FLINK-34511][State/rocksdb] Cleanup deprecated APIs in rocksdb state backend` |
| `15361471676` | 2024-09-16 | FLINK-14068 | `none` | `not_applicable` | Migrates RocksDbTtlCompactFiltersManager from deprecated Flink Time to java.time.Duration via getTimeToLive().toMillis(). | `long ttl = ttlConfig.getTimeToLive().toMillis();` |
| `95ef07b789b` | 2024-04-17 | FLINK-35580 | `none` | `not_applicable` | Refactors checkSstDataAgainstKeyGroupRange and RangeCheckResult to expose detailed key-range bounds for IngestDB logging. | `[FLINK-35580] Improve logging for IngestDB to make key range checks more observable.` |
| `a13b7eaa28a` | 2024-09-05 | FLINK-36149 | `none` | `check_needed` | Adds statebackend-level ConfigOptions for RocksDB TTL compaction filter query-time interval and periodic compaction time. | `public static final ConfigOption<Duration> COMPACT_FILTER_PERIODIC_COMPACTION_TIME =` |
| `0cde81ab266` | 2024-08-30 | FLINK-35581 | `none` | `not_applicable` | Uncomments previously disabled ingestDB compaction and exportColumnFamilies code and restores required imports. | `[FLINK-35581] Remove comments from the code related to ingestDB (#25263)` |
| `0daca7b6db8` | 2024-05-02 | FLINK-35771 | `none` | `check_needed` | Passes handle state size into CopyRequest in RocksDBStateDownloader so s5cmd can bound work per invocation to avoid TM CPU overload and refresh credentials. | `limit CPU usage by S5cmd to prevent TM overload` |
| `9708f9fd657` | 2024-05-29 | FLINK-35501 | `none` | `check_needed` | Allows RocksDB state upload and download to share the common TaskManager IO thread pool when transfer thread count is configured as negative. | `If negative, the common (TM) IO thread pool is used` |
| `5855f535498` | 2024-05-29 | FLINK-35501 | `none` | `not_applicable` | Replaces the RocksDBStateDataTransfer base class with composition via RocksDBStateDataTransferHelper as a preparatory refactor. | `Replace inheritance with encapsulation for RocksDBStateDataTransfer*` |
| `6ee30947a91` | 2024-05-17 | FLINK-32088 | `none` | `check_needed` | Checks checkpointStreamFactory.couldReuseStateHandle before reusing uploaded SST files in RocksIncrementalSnapshotStrategy to support space amplification control in file merging. | `&& checkpointStreamFactory.couldReuseStateHandle(uploaded.get()))` |
| `31ea1a9358f` | 2024-04-09 | FLINK-34936 | `none` | `check_needed` | Collects reused SST handles in RocksIncrementalSnapshotStrategy and reports them via checkpointStreamFactory.reusePreviousStateHandle on completion for file-merging cleanup tracking. | `checkpointStreamFactory.reusePreviousStateHandle(reusedHandle);` |

