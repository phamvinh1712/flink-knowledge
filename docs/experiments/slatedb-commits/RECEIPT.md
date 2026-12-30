---
title: "SlateDB Git Commit Census Receipt (5918e6f17bb)"
category: experiment
flink_versions: ["1.20", "2.0", "2.5-SNAPSHOT"]
status: verified
last_verified: 2026-12-30
tags: [experiment, git-census, repo-miner]
---

# Git Commit Census Receipt

- **Repository:** `/Users/vinhpham/Documents/GitHub/slatedb`
- **HEAD SHA:** `5918e6f17bb`
- **Paths scanned:** `slatedb/src`
- **Total non-merge commits accounted for:** **745 / 745 (100.0%)**

## Subtractive Bucket Accounting

| Bucket | Commits | Share | Output File |
|---|---:|---:|---|
| `data_loss_correctness` | 61 | 8.2% | `data_loss_correctness.tsv` |
| `perf_memory` | 356 | 47.8% | `perf_memory.tsv` |
| `uncategorized_main` (MUST review — neutral titles) | 316 | 42.4% | `uncategorized_main.tsv` |
| `excluded_noise` (spot-checkable mechanical commits) | 10 | 1.3% | `excluded_noise.tsv` |
| `excluded_non_main` (zero `src/main` changes) | 2 | 0.3% | *(omitted — test/doc/build only)* |
| **TOTAL** | **745** | **100.0%** | `all_main_commits.tsv` (743 `src/main`) |
