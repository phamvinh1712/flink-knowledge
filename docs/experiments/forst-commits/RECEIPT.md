---
title: "Git Commit Census Receipt (f3753791160)"
category: experiment
flink_versions: ["2.5-SNAPSHOT"]
status: verified
last_verified: 2026-12-27
tags: [experiment, git-census, repo-miner]
---

# Git Commit Census Receipt

- **Repository:** `/Users/vinhpham/Documents/GitHub/flink`
- **HEAD SHA:** `f3753791160`
- **Paths scanned:** `flink-state-backends/flink-statebackend-forst`
- **Compare path:** `flink-state-backends/flink-statebackend-rocksdb` (since `2024-04-01`)
- **Total non-merge commits accounted for:** **170 / 170 (100.0%)**

## Subtractive Bucket Accounting

| Bucket | Commits | Share | Output File |
|---|---:|---:|---|
| `data_loss_correctness` | 13 | 7.6% | `data_loss_correctness.tsv` |
| `perf_memory` | 41 | 24.1% | `perf_memory.tsv` |
| `uncategorized_main` (MUST review — neutral titles) | 80 | 47.1% | `uncategorized_main.tsv` |
| `excluded_noise` (spot-checkable mechanical commits) | 5 | 2.9% | `excluded_noise.tsv` |
| `excluded_non_main` (zero `src/main` changes) | 31 | 18.2% | *(omitted — test/doc/build only)* |
| **TOTAL** | **170** | **100.0%** | `all_main_commits.tsv` (139 `src/main`) |

## Unported Main Commits (`!touches_compare`, since `2024-04-01`): **121**

| Hash | Date | JIRA | Bucket | Subject |
|---|---|---|---|---|
| `474012a987c` | 2026-10-17 | FLINK-40931 | `uncategorized_main` | [FLINK-40931][state/forst] Track renamed directories in `ForStFileSystemTrackingCreatedDirDecorator` (#29475) |
| `8fc9538b0dd` | 2026-10-09 | FLINK-40952 | `perf_memory` | [FLINK-40952][state/forst] Close the DBOptions copy of temporary restore DBs (#29430) |
| `0edbffc538a` | 2026-10-08 | FLINK-40327 | `perf_memory` | [FLINK-40327][state/forst] Close ReadOptions in ForStGeneralMultiGetOperation to fix native memory leak (#28985) |
| `89265005f9d` | 2026-10-07 | FLINK-40645 | `perf_memory` | [FLINK-40645][state/forst] Unregister closed streams from FileCacheEntry#openedStreams (#29169) |
| `44bdd917cb8` | 2026-10-06 | FLINK-40644 | `perf_memory` | [FLINK-40644][state/forst] Close the remote stream when a CachedDataInputStream is closed |
| `bbde1d5631f` | 2026-08-06 | FLINK-39900 | `uncategorized_main` | [FLINK-39900][forst] Add configuration option for setting the number of ForSt transfer threads |
| `bb8599fa780` | 2026-08-01 | FLINK-39900 | `data_loss_correctness` | Revert "[FLINK-39900][forst] Add configuration option for setting the number of ForSt transfer threads (#28373)" |
| `01a5a7f78b4` | 2026-07-31 | FLINK-39900 | `uncategorized_main` | [FLINK-39900][forst] Add configuration option for setting the number of ForSt transfer threads (#28373) |
| `9542791071b` | 2026-07-29 | FLINK-37686 | `uncategorized_main` | [FLINK-37686] Do not fail on NOT_OWNED deleted files (#28801) |
| `642673e8d4e` | 2026-07-17 | FLINK-40157 | `uncategorized_main` | [FLINK-40157][state/ForSt] Fix MapState putAll value serialization (#28762) |
| `498954941b2` | 2025-11-05 | FLINK-38567 | `uncategorized_main` | [FLINK-38567][state/forst] Adapt ForStFileSystem to dummy mkdir() implementation (#27185) |
| `78f6e779137` | 2025-10-14 | FLINK-38336 | `perf_memory` | [FLINK-38336][state/forst] Avoid data copy during failover for ForSt statebackend (#27042) |
| `a644a8243a5` | 2025-09-29 | FLINK-38433 | `perf_memory` | [FLINK-38433][state/forst] Avoid delete ForSt's directory when there happened to be an existing one (#27040) |
| `97af1ef65e6` | 2025-06-20 | FLINK-37422 | `uncategorized_main` | [FLINK-37422][state/forst] Respect the `maxTransferBytes` when using path copying in ForSt (#26700) |
| `9d257a4fad3` | 2025-06-20 | FLINK-37867 | `perf_memory` | [FLINK-37867][state/forst] Ensure files of half-uploaded checkpoints are cleaned when using path copying (#26696) |
| `81aaff4581d` | 2025-04-14 | FLINK-37930 | `uncategorized_main` | [FLINK-37930][Runtime] Generalize the AsyncExecutionController and futures |
| `707bae0fb11` | 2025-05-11 | FLINK-37552 | `uncategorized_main` | [FLINK-37552][state/forst] Support switching between ForStKeyedStatebackend and ForStSyncKeyedStatebackend (#26466) |
| `95bf63841dc` | 2025-04-28 | FLINK-37693 | `perf_memory` | [FLINK-37693][state] Avoid reading NOT_OWNED file by local file system when restoring (#26497) |
| `8fff1c0e61a` | 2025-04-14 | FLINK-37668 | `perf_memory` | [FLINK-37668][state] Make compaction filter related config take effect for ForStStateBackend |
| `40ffc158755` | 2025-04-09 | FLINK-37553 | `data_loss_correctness` | [FLINK-37553] Make ForStKeyedStateBackend update NamespaceSerializer during restoring state (#26416) |
| `9cfd7ca5b3a` | 2025-04-09 | FLINK-37628 | `perf_memory` | [FLINK-37628] Fix reference counting in ForSt file cache (#26415) |
| `3bc96001656` | 2025-04-09 | FLINK-37620 | `uncategorized_main` | [FLINK-37620][state/forst] ForSt Sync mode support remote storage (#26412) |
| `b0ad87a76f5` | 2025-04-07 | FLINK-37524 | `uncategorized_main` | [FLINK-37524][state/forst] Make ForStState Restore from previous StateMetaInfo (#26391) |
| `36eb336e4a6` | 2025-04-01 | FLINK-37597 | `perf_memory` | [FLINK-37597][state/forst] Use ResourceGuard to make sure snapshot quit before ForSt disposal |
| `39aa79ed5ec` | 2025-04-02 | FLINK-37569 | `data_loss_correctness` | [FLINK-37569] Add userKeySerializer in RegisteredKeyValueStateBackend V2 (#26364) |
| `1c5a295ec5f` | 2025-03-19 | FLINK-37463 | `uncategorized_main` | [FLINK-37463][state/forst] make serialzer in ForStMapState Threadlocal (#26286) |
| `0d0c185c7c2` | 2025-03-13 | FLINK-37158 | `data_loss_correctness` | Revert "[FLINK-37158][tests] Introduce ForSt to existing ITCases (#26000)" (#26291) |
| `972e205f8f6` | 2025-03-10 | FLINK-37437 | `perf_memory` | [FLINK-37437][state/forst] Bundle file cache entry with mapping entry and release properly |
| `3e399312ddc` | 2025-03-10 | FLINK-37437 | `uncategorized_main` | [FLINK-37437][state/forst] Store misc files in local for rescaling |
| `d3015df4189` | 2025-03-09 | FLINK-37437 | `perf_memory` | [FLINK-37437][state/forst] Avoid the deletion of primary directory in ForSt |
| `7b1e3581633` | 2025-03-09 | FLINK-37437 | `uncategorized_main` | [FLINK-37437][state/forst] Unguarded file system to enable stream sharing between threads. |
| `67b02e48941` | 2025-03-09 | FLINK-37437 | `uncategorized_main` | [FLINK-37437][state/forst] Support file override in wrapped file system |
| `9da1e10699b` | 2025-03-08 | FLINK-37437 | `uncategorized_main` | [FLINK-37437][state/forst] Fix #exist and #getFileStatus to give the information of writing files (#26271) |
| `c3190b7bce5` | 2025-03-07 | FLINK-37434 | `uncategorized_main` | [FLINK-37434][state/forst] Make incremental checkpoint configurable in ForStSyncKeyedStateBackend (#26267) |
| `c098ebbb56b` | 2025-03-06 | FLINK-37425 | `perf_memory` | [FLINK-37425] Sanity check before ForSt cache created (#26253) |
| `45fcd56bbe4` | 2025-03-06 | FLINK-37367 | `perf_memory` | [FLINK-37367][state/forst] Make ForSt inherit uploaded SST files after restorations (#26202) |
| `ff70dd68395` | 2025-03-04 | FLINK-37419 | `uncategorized_main` | [FLINK-37419] Align the map value serialization in ForSt sync and async states (#26245) |
| `d76e3e57405` | 2025-03-03 | FLINK-37379 | `perf_memory` | [FLINK-37379][state/forst] Enrich the interfaces of `CacheLimitPolicy` to make cache run smooth |
| `b76108ccdb4` | 2025-03-03 | FLINK-37379 | `perf_memory` | [FLINK-37379][state/forst] Enable forst file cache by default |
| `9f5f13ba9d4` | 2025-02-28 | FLINK-37379 | `perf_memory` | [FLINK-37379][state/forst] Double list LRU in ForSt state and cache reload |
| `9de7d1ff13d` | 2025-02-19 | FLINK-37335 | `uncategorized_main` | [FLINK-37335][state/forst] Handle the first full checkpoint for ForStIncrementalSnapshotStrategy (#26165) |
| `bd82cb462aa` | 2025-02-12 | - | `perf_memory` | [hotfix][state/forst] Make file cache options recognize size type (#26148) |
| `62c0899f48e` | 2025-02-12 | FLINK-37301 | `data_loss_correctness` | [FLINK-37301][state/forst] Fix wrong flag returned by `ForStStateBackend#supportsSavepointFormat` (#26143) |
| `e299645bf5c` | 2025-02-12 | FLINK-37021 | `data_loss_correctness` | [FLINK-37021][state/forst] Support reusing files in LEGACY recovery mode. (#26142) |
| `4facda6e11e` | 2025-02-08 | - | `uncategorized_main` | [hotfix] Make ForSt state backend use checkpoint directory as its primary storage by default |
| `f3fe66df08f` | 2025-02-08 | - | `uncategorized_main` | [hotfix] Remove inappropriate annotation in `flink-statebackend-forst` (#26123) |
| `f975783ce9a` | 2025-02-05 | FLINK-37021 | `data_loss_correctness` | [FLINK-37021][state/forst] Fix incorrect paths when reusing and creating files. (#26040) |
| `7b2e9c41034` | 2025-01-23 | FLINK-36868 | `uncategorized_main` | [FLINK-36868][state/forst] Fix the deadlock when quit forst state backend (#26053) |
| `dccb782134b` | 2025-01-17 | FLINK-37021 | `perf_memory` | [FLINK-37021][state/forst] Leverage fast-copying of FileSystems for snapshots |
| `25d34b996aa` | 2025-01-10 | FLINK-37021 | `perf_memory` | [FLINK-37021][state/forst] Implement fast cp/restore for ForSt StateBackend |
| `64f686c705d` | 2025-01-19 | FLINK-37021 | `uncategorized_main` | [FLINK-37021][state/forst] Forst remote dir share checkpoint dir (#26006) |
| `180d587717b` | 2025-01-18 | FLINK-37164 | `perf_memory` | [FLINK-37164][Runtime] Speed up state v2 synchronous methods execution (#26005) |
| `2f2018f30e3` | 2025-01-15 | FLINK-37130 | `data_loss_correctness` | [FLINK-37130][State] An util converting future of StateIterator to Iterable |
| `c9311756582` | 2025-01-14 | FLINK-36899 | `perf_memory` | [FLINK-36899][state/forst] Introduce metrics for forst cache (#25884) |
| `d63a7a44912` | 2025-01-03 | - | `data_loss_correctness` | [hotfix][state] Fix the wrong type cast in ForStMapState |
| `4fce102f844` | 2025-01-08 | FLINK-37045 | `uncategorized_main` | [FLINK-37045][Runtime] Move state descriptor v2 to flink-core |
| `a79f2e2f1b4` | 2025-01-09 | FLINK-37031 | `uncategorized_main` | [FLINK-37031][state/forst] Bump forstjni to 0.1.5 && make ForStFlinkFileSystem thread safe" (#25927) |
| `7597fe34dbc` | 2025-01-09 | FLINK-37030 | `data_loss_correctness` | [FLINK-37030][Runtime/State] Support lazy initialization for state serializer in State V2 (#25918) |
| `9878e561af3` | 2025-01-06 | FLINK-36935 | `perf_memory` | [FLINK-36935][state/forst] Implement fast link for ForStFileSystem (#25818) |
| `1fc886b5103` | 2025-01-01 | FLINK-36961 | `uncategorized_main` | [FLINK-36961][state/forst] Wait ForSt state excutor shutdown when disposing (#25854) |
| `96773507be2` | 2024-12-16 | FLINK-36749 | `uncategorized_main` | [FLINK-36749][state/forst] Implement rescaling for ForStKeyedStateBackend (#25676) |
| `31d6ce89c19` | 2024-12-11 | FLINK-36868 | `uncategorized_main` | [FLINK-36868][State] Provide file system methods with string parameters for ForSt JNI (#25772) |
| `6a85f8047b2` | 2024-12-11 | FLINK-34974 | `uncategorized_main` | [FLINK-34974][state] Support getOrCreateKeyedState for AsyncKeyedStateBackend (#25745) |
| `e016051e2c1` | 2024-12-07 | FLINK-36860 | `uncategorized_main` | [FLINK-36860][State/v2] Make internal list state inherit the internal merging state |
| `ae52bf2d6cc` | 2024-12-03 | FLINK-36838 | `uncategorized_main` | [FLINK-36838][state] Join background threads when ForSt state backend quit |
| `7341b6ef050` | 2024-11-19 | FLINK-36693 | `uncategorized_main` | [FLINK-36693][state/forst] Implement checkpoint/restore for ForStSyncKeyedStateBackend (#25643) |
| `c825e15567b` | 2024-11-13 | FLINK-36598 | `uncategorized_main` | [FLINK-36598][state/ForSt] Provide FileSystem instance in initialization (#25638) |
| `2ceb62da555` | 2024-11-07 | FLINK-36592 | `perf_memory` | [FLINK-36592][state/forst] Support file cache for ForStStateBackend (#25561) |
| `dbfc83d1cfd` | 2024-10-30 | FLINK-35268 | `perf_memory` | [FLINK-35268][state] Add ttl interface for Async State API && implement TtlListStateV2/TtlValueStateV2 (#25515) |
| `039a07d09cf` | 2024-10-23 | FLINK-35029 | `perf_memory` | [FLINK-35029][state/forst] Store timer in JVM heap when use async state backend (#25501) |
| `f7a532a66c3` | 2024-10-15 | FLINK-36526 | `perf_memory` | [FLINK-36526][state/forst] Optimize the overhead of writing with direct buffer (#25508) |
| `0e776fee86b` | 2024-10-10 | - | `uncategorized_main` | [hotfix][state/forst] Remove string.format() in critical path (#25473) |
| `dc2bf35bd7b` | 2024-09-26 | FLINK-36374 | `uncategorized_main` | [FLINK-36374][state/forst] Bundle forst statebackend in flink-dist and provide shortcut to enable |
| `6f132a8de49` | 2024-09-30 | FLINK-35928 | `uncategorized_main` | [FLINK-35928][state/forst] Bump forstjni version to 0.1.2-beta |
| `a6a5ee64d57` | 2024-06-05 | FLINK-36325 | `uncategorized_main` | [FLINK-36325][statebackend] ForStStateBackend implement basic restore from incremental checkpoint |
| `c50f18a1da8` | 2024-09-27 | FLINK-36325 | `uncategorized_main` | [FLINK-36325][statebackend] Skip snapshot and checkpoint notify in ForStSyncKeyedStateBackend |
| `d42110e323a` | 2024-09-26 | - | `uncategorized_main` | [hotfix] Fix ForStStateBackend checkpoint current file not end with newline. |
| `660ace7927c` | 2024-09-27 | - | `uncategorized_main` | [hotfix][state/forst] Use correct executor for ForSt coordinator |
| `8d2e955762a` | 2024-09-27 | FLINK-36395 | `uncategorized_main` | [FLINK-36395][state/forst] Allow interrupt in forst library load |
| `f8ef7c510e7` | 2024-09-27 | FLINK-36395 | `data_loss_correctness` | [FLINK-36395][state/forst] Graceful quit for forst threads |
| `773ea76e046` | 2024-09-30 | FLINK-34975 | `uncategorized_main` | [FLINK-34975][state/forst] Implement Aggregating Async State API for ForStStateBackend (#25125) |
| `73a02855caf` | 2024-09-29 | FLINK-36373 | `uncategorized_main` | [FLINK-36373][state/forst] Support distribute state requests in task thread (#25408) |
| `aa514a03175` | 2024-09-23 | FLINK-36366 | `uncategorized_main` | [FLINK-36366][core] Remove deprecate API in flink-core exclude connector and state part |
| `82582b3a7b7` | 2024-09-26 | FLINK-36364 | `data_loss_correctness` | [FLINK-36364][state/forst] Do not reuse serialized key in Forst map state and/or other namespaces (#25394) |
| `f33abffe1da` | 2024-09-25 | FLINK-34975 | `uncategorized_main` | [FLINK-34975][state/forst] Support multiget for forstdb (#25363) |
| `8bb2f4d7479` | 2024-09-23 | FLINK-35411 | `uncategorized_main` | [FLINK-35411][State] Support process write state requests within coordinator thread |
| `475a751e4de` | 2024-09-17 | FLINK-35411 | `perf_memory` | [FLINK-35411][Runtime] Optimize drain of async state requests |
| `1d1bf5c8f69` | 2024-09-23 | FLINK-34975 | `uncategorized_main` | [FLINK-34975][state/forst] Execute read/write state request in different executor (#25360) |
| `1ba890062d9` | 2024-09-20 | FLINK-36314 | `uncategorized_main` | [FLINK-36314][state/forst] Support state V1 interface in forst statebackend (#25349) |
| `433794b565d` | 2024-09-13 | FLINK-36117 | `uncategorized_main` | [FLINK-36117] Setup internal interface hierarchy for state v2 |
| `ffd05220ffe` | 2024-09-19 | FLINK-35510 | `uncategorized_main` | [FLINK-35510][state/forst] Implement basic incremental checkpoint for ForStStateBackend (#24879) |
| `d8b3243eaa5` | 2024-09-14 | FLINK-35667 | `uncategorized_main` | [FLINK-35667][state/forst] Implement Reducing Async State API for ForStStateBackend (#25308) |
| `f520674f52e` | 2024-09-13 | FLINK-35927 | `uncategorized_main` | [FLINK-35927][state/forst] Make ForStFlinkFileSystem write misc file in local filesystem (#25310) |
| `25969c9de1e` | 2024-09-11 | FLINK-36243 | `uncategorized_main` | [FLINK-36243][state/forst] Store namespace in state request and  contextKey (#25300) |
| `277706d8cb2` | 2024-09-06 | FLINK-35049 | `uncategorized_main` | [FLINK-35049][state] Implement Map Async State API for ForStStateBackend (#24812) |
| `c58a6ebbae5` | 2024-09-03 | FLINK-35389 | `uncategorized_main` | [FLINK-35389][State/ForSt] Async list state (#25126) |
| `f5bcb6ff0d7` | 2024-08-14 | FLINK-35858 | `uncategorized_main` | [FLINK-35858][State] Default namespace in async state (#25135) |
| `d4294c59e6f` | 2024-07-18 | FLINK-35858 | `uncategorized_main` | [FLINK-35858][State/ForSt] Support state namespace |
| `055e11e6b46` | 2024-07-18 | FLINK-35858 | `uncategorized_main` | [FLINK-35858][Runtime/State] Create state with namespaces |
| `b07b0b4d994` | 2024-07-17 | FLINK-35858 | `uncategorized_main` | [FLINK-35858][Runtime/State] Add namespace in internal async states |
| `adfbbbd14fa` | 2024-06-14 | - | `uncategorized_main` | [hotfix] Fix exception when setting 'state.backend.forst.compression.per.level' in yaml |
| `30d75f1511b` | 2024-05-27 | - | `uncategorized_main` | [hotfix][statebackend] Normalize ForSt working dir |
| `9a7b976364d` | 2024-05-27 | - | `uncategorized_main` | [hotfix][statebackend] Normalize ForSt option names |
| `9fbe9f30480` | 2024-05-27 | FLINK-35460 | `perf_memory` | [FLINK-35460][state] Adjust read size when ByteBuffer size is larger than file size for ForSt (#24847) |
| `2f7099e77e4` | 2024-05-23 | FLINK-35434 | `uncategorized_main` | [FLINK-35434][statebackend] ForSt supports to pass db exception to runtime |
| `77111f7d33d` | 2024-05-23 | FLINK-35410 | `perf_memory` | [FLINK-35410][state] Avoid sync waiting in coordinator thread of ForSt executor (#24819) |
| `d43aeafa5a5` | 2024-05-10 | FLINK-35047 | `perf_memory` | [FLINK-35047][state] Shutdown StateExecutors when ForStKeyedStateBackend is disposed (#24768) |
| `5a2c1e07194` | 2024-05-21 | - | `uncategorized_main` | [hotfix][state] Create new copy for each SerializedCompositeKeyBuilder in ForStStateBackend (#24816) |
| `be03be93c09` | 2024-04-29 | FLINK-35048 | `uncategorized_main` | [FLINK-35048][state] Support AsyncKeyedStateBackend for ForStKeyedStateBackend |
| `ea4112aefa7` | 2024-04-29 | FLINK-35161 | `uncategorized_main` | [FLINK-35161][state] Implement StateExecutor for ForStStateBackend |
| `88f6d069784` | 2024-04-29 | FLINK-35161 | `perf_memory` | [FLINK-35161][state] Refactor ForStGeneralMultiGetOperation and ForStWriteBatchOperation |
| `fb5838042cd` | 2024-04-23 | FLINK-35162 | `uncategorized_main` | [FLINK-35162][state] Attach the keyGroup and payload into RecordContext |
| `1c4eb9143a6` | 2024-04-18 | FLINK-35162 | `uncategorized_main` | [FLINK-35162][state]Support grouping state get and put access |
| `e05701029d5` | 2024-04-18 | FLINK-35125 | `uncategorized_main` | [FLINK-35125][state] Implement ValueState for ForStStateBackend |
| `19577b0da7f` | 2024-04-19 | FLINK-35047 | `uncategorized_main` | [FLINK-35047][state] Support FlinkEnv to init ForSt |
| `417484e6029` | 2024-04-16 | FLINK-35047 | `uncategorized_main` | [FLINK-35047][state] Introduce ForStStateBackend and ForStKeyedStateBackend |
| `625d8a5853f` | 2024-04-15 | FLINK-35047 | `uncategorized_main` | [FLINK-35047][state] Support restoring and building ForSt |
| `5f5d5022c03` | 2024-04-15 | FLINK-35047 | `perf_memory` | [FLINK-35047][state] Introduce ResourceContainer for ForStStateBackend |
| `8411367ab0a` | 2024-04-15 | FLINK-35047 | `uncategorized_main` | [FLINK-35047][state] Introduce Metrics for ForStStateBackend |
| `92d7f653860` | 2024-04-15 | FLINK-35047 | `uncategorized_main` | [FLINK-35047][state] Introduce ForSt related options |
| `a1476843d37` | 2024-04-18 | FLINK-35045 | `perf_memory` | [FLINK-35045][state] Introduce ByteBufferReadable to support reading and positionable reading with ByteBuffer |
