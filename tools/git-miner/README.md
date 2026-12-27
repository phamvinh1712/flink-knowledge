# `git-miner` — Reproducible 100%-Accounting Rust Git Commit Census & LLM Cluster Aggregator

Pure-Rust CLI (`serde` + `serde_json`, zero Python) for **subtractive commit mining**, cached Apache Jira enrichment, batch export for parallel LLM diff/Jira triage, and 100%-validated cluster aggregation into `classified_commits.jsonl` (indexed by `mcp-server` into LanceDB).

## Build & Test

```bash
cargo build --release --manifest-path tools/git-miner/Cargo.toml --jobs 2
cargo test --manifest-path tools/git-miner/Cargo.toml --jobs 2
```

## Step 1: Harvest Census + Enrich Apache Jira + Split Batches

```bash
./tools/git-miner/target/release/git-miner \
  --repo /Users/vinhpham/Documents/GitHub/flink \
  --paths flink-state-backends/flink-statebackend-rocksdb,flink-contrib/flink-statebackend-rocksdb \
  --compare-path flink-state-backends/flink-statebackend-forst \
  --compare-since 2024-04-01 \
  --export-jsonl unported \
  --fetch-jira \
  --jira-cache .jira_cache \
  --split-batches 9 \
  --max-diff-bytes 3500 \
  --out docs/experiments/rocksdb-census
```

## Step 2: Aggregate LLM Verdicts (100% Accounting + Generic Schema)

```bash
./tools/git-miner/target/release/git-miner --aggregate \
  --input docs/experiments/rocksdb-census/commits_enriched.jsonl \
  --verdicts-dir docs/experiments/rocksdb-census/verdicts \
  --out docs/experiments/rocksdb-census \
  --repo-name apache/flink \
  --module flink-statebackend-rocksdb \
  --compare-target flink-statebackend-forst \
  --model flash
```

## Step 3: Index & Query via LanceDB (`mcp-server`)

```bash
cargo run --features lancedb-store --manifest-path mcp-server/Cargo.toml --jobs 2 -- index
cargo run --features lancedb-store --manifest-path mcp-server/Cargo.toml --jobs 2 -- search-commits \
  --repo apache/flink \
  --module flink-statebackend-rocksdb \
  --cluster data_loss_or_unrestorable
```
