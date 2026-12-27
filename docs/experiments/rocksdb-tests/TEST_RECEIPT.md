---
title: "RocksDB StateBackend Test Census Receipt (158 Tests)"
category: experiment
flink_versions: ["2.5-SNAPSHOT"]
status: verified
last_verified: 2026-12-27
tags: [experiment, rocksdb, test-census, repo-miner]
---

# Test Case Census Receipt (100% Pure Rust)

- **Scope:** repo=`apache/flink`, module=`flink-statebackend-rocksdb`
- **Paths scanned:** `flink-state-backends/flink-statebackend-rocksdb/src/test/java`
- **Java files scanned:** **40** (**33** contain `@Test` methods)
- **Total `@Test` / `@ParameterizedTest` methods extracted:** **158** (**0** reference `FLINK-*` JIRAs)
- **Batches written:** **8** (`test_batches/batch_*.jsonl`)

## Test Methods by Class

| Test Class | Methods |
|---|---:|
| `RocksDBStateBackendConfigTest` | 32 |
| `CompactionTaskProducerTest` | 13 |
| `RocksDBPrefixIteratorTest` | 12 |
| `EmbeddedRocksDBStateBackendTest` | 11 |
| `RocksDBResourceContainerTest` | 11 |
| `RocksDBRecoveryTest` | 8 |
| `RocksDBSharedResourcesFactoryTest` | 8 |
| `RocksDBStateDownloaderTest` | 7 |
| `RocksDBWriteBatchWrapperTest` | 6 |
| `RocksDBMapStateTest` | 5 |
| `RocksDBAsyncSnapshotTest` | 4 |
| `RocksDBMemoryControllerUtilsTest` | 4 |
| `RocksDBNativeMetricMonitorTest` | 3 |
| `RocksDBStateUploaderTest` | 3 |
| `RocksDBTtlStateTestBase` | 3 |
| `RocksKeyGroupsRocksSingleStateIteratorTest` | 3 |
| `HeapTimersSnapshottingTest` | 2 |
| `KeyGroupPartitionedPriorityQueueWithRocksDBStoreTest` | 2 |
| `RocksDBIncrementalCheckpointUtilsTest` | 2 |
| `RocksDBInitITCase` | 2 |
| `RocksDBOperationsUtilsTest` | 2 |
| `RocksDBStateOptionTest` | 2 |
| `RocksIncrementalCheckpointRescalingTest` | 2 |
| `RocksIncrementalSnapshotStrategyTest` | 2 |
| `CompactionSchedulerTest` | 1 |
| `DistributeStateHandlerHelperTest` | 1 |
| `RocksDBAutoCompactionIngestRestoreTest` | 1 |
| `RocksDBClaimSavepointThenCheckpointRestoreTest` | 1 |
| `RocksDBNativeMetricOptionsTest` | 1 |
| `RocksDBPropertyTest` | 1 |
| `RocksDBRocksStateKeysAndNamespacesIteratorTest` | 1 |
| `RocksDBRocksStateKeysIteratorTest` | 1 |
| `RocksDbMultiClassLoaderTest` | 1 |
