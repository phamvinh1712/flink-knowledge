---
title: "Test Case Census Receipt (flink-runtime-asyncprocessing)"
category: experiment
flink_versions: ["2.5-SNAPSHOT"]
status: verified
last_verified: 2026-12-27
tags: [experiment, test-census, repo-miner]
---

# Test Case Census Receipt (100% Pure Rust)

- **Scope:** repo=`apache/flink`, module=`flink-runtime-asyncprocessing`
- **Paths scanned:** `flink-runtime/src/test/java/org/apache/flink/runtime/asyncprocessing, flink-runtime/src/test/java/org/apache/flink/streaming/util/asyncprocessing`
- **Java files scanned:** **17** (**10** contain `@Test` methods)
- **Total `@Test` / `@ParameterizedTest` methods extracted:** **64** (**0** reference `FLINK-*` JIRAs)
- **Batches written:** **4** (`test_batches/batch_*.jsonl`)

## Test Methods by Class

| Test Class | Methods |
|---|---:|
| `AsyncIntervalJoinOperatorTest` | 15 |
| `AbstractAsyncRunnableStreamOperatorTest` | 12 |
| `AbstractAsyncStateStreamOperatorTest` | 12 |
| `StateExecutionControllerTest` | 11 |
| `ContextStateFutureImplTest` | 5 |
| `AbstractStateIteratorTest` | 3 |
| `EpochManagerTest` | 2 |
| `ReferenceCountedTest` | 2 |
| `CallbackRunnerWrapperTest` | 1 |
| `KeyAccountingUnitTest` | 1 |
