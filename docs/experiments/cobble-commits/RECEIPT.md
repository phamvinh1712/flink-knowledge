---
title: "Git Commit Census Receipt (e71ec73cdfb)"
category: experiment
flink_versions: ["2.5-SNAPSHOT"]
status: verified
last_verified: 2026-12-31
tags: [experiment, git-census, repo-miner]
---

# Git Commit Census Receipt

- **Repository:** `/Users/vinhpham/Documents/GitHub/cobble`
- **HEAD SHA:** `e71ec73cdfb`
- **Paths scanned:** `cobble/src, cobble-common/src, src`
- **Total non-merge commits accounted for:** **450 / 450 (100.0%)**

## Subtractive Bucket Accounting

| Bucket | Commits | Share | Output File |
|---|---:|---:|---|
| `data_loss_correctness` | 42 | 9.3% | `data_loss_correctness.tsv` |
| `perf_memory` | 170 | 37.8% | `perf_memory.tsv` |
| `uncategorized_main` (MUST review — neutral titles) | 231 | 51.3% | `uncategorized_main.tsv` |
| `excluded_noise` (spot-checkable mechanical commits) | 7 | 1.6% | `excluded_noise.tsv` |
| `excluded_non_main` (zero `src/main` changes) | 0 | 0.0% | *(omitted — test/doc/build only)* |
| **TOTAL** | **450** | **100.0%** | `all_main_commits.tsv` (450 `src/main`) |
