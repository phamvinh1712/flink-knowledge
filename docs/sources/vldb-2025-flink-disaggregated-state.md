---
title: "PVLDB 2025: Disaggregated State Management in Apache Flink 2.0"
category: source
flink_versions: ["2.0"]
status: partial
confidence: high
last_verified: 2026-12-26
sources:
  - https://www.vldb.org/pvldb/vol18/
related:
  - sources/flip-423-disaggregated-state.md
  - topics/disaggregated-state-and-forst.md
tags: [paper, vldb-2025, disaggregated-state, forst, benchmarks, flink-2.0]
---

# Disaggregated State Management in Apache Flink 2.0 (PVLDB 2025)

- **Authors:** Yuan Mei, Zhaoqian Lan, Lei Huang, Yanfei Lei, Han Yin, Rui Xia, Kaitian Hu, Paris Carbone, Vasiliki Kalavri, Feng Wang (Alibaba Group, Boston University, KTH Royal Institute of Technology)
- **Venue:** Proceedings of the VLDB Endowment (PVLDB), Vol. 18, No. 12 (VLDB 2025)

## Core Contributions
1. **Compute-Storage Disaggregation:** Moves primary working state from TaskManager-local disks to a remote Distributed File System (DFS) / object store, repurposing local disk strictly as a secondary cache.
2. **Asynchronous Execution Model (AEC):** Splits operator record processing into non-blocking phases (pre-state transform → async state request → callback continuation) and batches concurrent state requests so CPU throughput does not collapse under remote I/O latency.
3. **ForSt ("For Streaming") State Store:** RocksDB-inspired embedded LSM key-value store with a unified remote/local file system abstraction enabling continuous streaming of SST updates to DFS and physical file sharing (zero-copy) between working directories and checkpoints.

## Paper-Reported Production Highlights
> **Note:** Figures below are reported by the paper's evaluation and Alibaba production workloads; treat as external benchmark claims until reproduced locally in `docs/experiments/`.

- **Checkpoint duration:** up to **94% reduction** compared to local-disk state upload checkpoints.
- **Failure recovery / rescaling:** up to **49× faster** recovery because TaskManagers avoid downloading full state bundles locally before resuming.
- **Infrastructure cost:** up to **50% overall cost savings** by scaling compute and storage independently without over-provisioning local SSDs.

## Next Reading Checklist
- [ ] Extract exact ForSt file-layout details (SST sharing, manifest handling, local cache eviction policy).
- [ ] Extract AEC ordering guarantees (per-key sequentiality vs. cross-key concurrency) and watermark barrier interaction.
- [ ] Record exact benchmark cluster specs and workload sizes into `docs/experiments/`.
