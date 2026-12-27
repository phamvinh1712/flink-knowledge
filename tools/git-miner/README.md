# `git-miner` — Reproducible 100%-Accounting Git Commit Census

Stdlib-only Rust CLI (zero external Cargo dependencies) for **subtractive commit mining** across Apache Flink and sibling storage-engine repositories.

## Why Subtractive Instead of Keyword Grep?

Keyword-filtered `git log | head -n 160` silently drops neutral-titled bug fixes and truncates history. `git-miner` enforces `assert_eq!(sum(buckets), total_commits)` so **100% of non-merge commits** are accounted for in a verifiable `RECEIPT.md` + TSV files:

- `data_loss_correctness.tsv` — Data-loss, corruption, restore, ownership, iterator, and serializer commits touching `src/main/`.
- `perf_memory.tsv` — Performance, memory, native leak, compaction, WAL, and rescale commits touching `src/main/`.
- `uncategorized_main.tsv` — **Every remaining `src/main/` commit with neutral titles** (never dropped).
- `excluded_noise.tsv` — Mechanical `src/main/` commits (typos, javadoc, formatting) saved for 10-second spot-checking.
- `unported_gaps.tsv` — Optional cross-module check (`--compare-path` + `--compare-since`) listing every non-noise `src/main/` commit that did **not** touch the comparison module (e.g., RocksDB fixes never ported to ForStDB).

## Build & Test

```bash
cargo build --release --manifest-path tools/git-miner/Cargo.toml --jobs 2
cargo test --manifest-path tools/git-miner/Cargo.toml --jobs 2
```

## Example: Full RocksDB Census + Unported ForSt Gap Check

```bash
./tools/git-miner/target/release/git-miner \
  --repo /Users/vinhpham/Documents/GitHub/flink \
  --paths flink-state-backends/flink-statebackend-rocksdb,flink-contrib/flink-statebackend-rocksdb \
  --compare-path flink-state-backends/flink-statebackend-forst \
  --compare-since 2024-04-01 \
  --out docs/experiments/rocksdb-census
```
