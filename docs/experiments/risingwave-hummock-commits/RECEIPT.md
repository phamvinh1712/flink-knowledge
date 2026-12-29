---
title: "RisingWave Hummock Git Commit Census Receipt (81299456436)"
category: experiment
flink_versions: ["1.20", "2.0", "2.5-SNAPSHOT"]
status: verified
last_verified: 2026-12-29
tags: [experiment, git-census, repo-miner]
---

# Git Commit Census Receipt

- **Repository:** `/Users/vinhpham/Documents/GitHub/risingwave`
- **HEAD SHA:** `81299456436`
- **Paths scanned:** `src/storage/src/hummock, src/meta/src/hummock, src/object_store`
- **Total non-merge commits accounted for:** **1705 / 1705 (100.0%)**

## Subtractive Bucket Accounting

| Bucket | Commits | Share | Output File |
|---|---:|---:|---|
| `data_loss_correctness` | 106 | 6.2% | `data_loss_correctness.tsv` |
| `perf_memory` | 724 | 42.5% | `perf_memory.tsv` |
| `uncategorized_main` (MUST review — neutral titles) | 807 | 47.3% | `uncategorized_main.tsv` |
| `excluded_noise` (spot-checkable mechanical commits) | 18 | 1.1% | `excluded_noise.tsv` |
| `excluded_non_main` (zero `src/main` changes) | 50 | 2.9% | *(omitted — test/doc/build only)* |
| **TOTAL** | **1705** | **100.0%** | `all_main_commits.tsv` (1655 `src/main`) |
