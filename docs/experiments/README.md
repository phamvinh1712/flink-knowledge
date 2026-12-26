---
title: Experiments & Benchmarks Guide
category: experiment
flink_versions: ["1.20", "2.0"]
status: verified
last_verified: 2026-12-26
tags: [experiments, benchmarks, methodology]
---

# Experiments & Benchmarks Guide

Store each reproducible experiment in its own subfolder or markdown file under `docs/experiments/` (for example, `docs/experiments/forst-vs-rocksdb-skewed-join.md`).

## Required Metadata per Experiment
1. **Flink version & exact commit/image tag**
2. **Cluster topology** (JobManager/TaskManager CPU, RAM, disk type, remote storage)
3. **Key configuration overrides** (`flink-conf.yaml` / `config.yaml`)
4. **Workload definition** (key cardinality, state size, skew profile, throughput)
5. **Observed metrics** (throughput, P50/P99 latency, checkpoint duration, checkpoint size, GC/CPU)
6. **Conclusion & link back to `docs/topics/` and `docs/OPEN_QUESTIONS.md`**
