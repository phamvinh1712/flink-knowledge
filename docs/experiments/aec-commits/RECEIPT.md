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
- **Paths scanned:** `flink-runtime/src/main/java/org/apache/flink/runtime/asyncprocessing, flink-runtime/src/main/java/org/apache/flink/streaming/runtime/operators/asyncprocessing, flink-runtime/src/test/java/org/apache/flink/runtime/asyncprocessing, flink-runtime/src/test/java/org/apache/flink/streaming/util/asyncprocessing`
- **Total non-merge commits accounted for:** **112 / 112 (100.0%)**

## Subtractive Bucket Accounting

| Bucket | Commits | Share | Output File |
|---|---:|---:|---|
| `data_loss_correctness` | 6 | 5.4% | `data_loss_correctness.tsv` |
| `perf_memory` | 18 | 16.1% | `perf_memory.tsv` |
| `uncategorized_main` (MUST review — neutral titles) | 71 | 63.4% | `uncategorized_main.tsv` |
| `excluded_noise` (spot-checkable mechanical commits) | 2 | 1.8% | `excluded_noise.tsv` |
| `excluded_non_main` (zero `src/main` changes) | 15 | 13.4% | *(omitted — test/doc/build only)* |
| **TOTAL** | **112** | **100.0%** | `all_main_commits.tsv` (97 `src/main`) |
