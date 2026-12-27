# `repo-miner` — Pure-Rust Commit & Test-Case Census Miner

Reproducible, 100%-accounting Rust CLI (`serde` + `serde_json`, zero Python) combining:
1. **Commit History Mining (`commits` / `aggregate-commits`)** — Subtractive commit census, cached Apache Jira enrichment, diff batch export, and LLM cluster aggregation into `classified_commits.jsonl` + `CLUSTER_REPORT.md`.
2. **Test-Case Mining (`tests` / `aggregate-tests`)** — Brace-matching Java `@Test` / `@ParameterizedTest` / `@TestTemplate` extractor, JIRA ref extraction, batch export, and LLM blueprint aggregation into `classified_tests.jsonl` + `TEST_BLUEPRINT.md`.

## Build & Test

```bash
cargo build --release --offline --manifest-path tools/repo-miner/Cargo.toml --jobs 2
cargo test --offline --manifest-path tools/repo-miner/Cargo.toml --jobs 2
```

## Subcommands

### 1. Commit Census & Enrichment

```bash
./tools/repo-miner/target/release/repo-miner commits \
  --repo /Users/vinhpham/Documents/GitHub/flink \
  --paths flink-state-backends/flink-statebackend-rocksdb,flink-contrib/flink-statebackend-rocksdb \
  --compare-path flink-state-backends/flink-statebackend-forst \
  --compare-since 2024-04-01 \
  --export-jsonl all-main --fetch-jira --jira-cache .jira_cache \
  --split-batches 20 --max-diff-bytes 1400 --max-desc-chars 600 \
  --out docs/experiments/rocksdb-full-499
```

### 2. Aggregate Commit Verdicts

```bash
./tools/repo-miner/target/release/repo-miner aggregate-commits \
  --input docs/experiments/rocksdb-full-499/commits_enriched.jsonl \
  --verdicts-dir docs/experiments/rocksdb-full-499/verdicts \
  --out docs/experiments/rocksdb-full-499 \
  --repo-name apache/flink --module flink-statebackend-rocksdb \
  --compare-target flink-statebackend-forst --model flash
```

### 3. Test-Case Census

```bash
./tools/repo-miner/target/release/repo-miner tests \
  --repo /Users/vinhpham/Documents/GitHub/flink \
  --paths flink-state-backends/flink-statebackend-rocksdb/src/test/java \
  --repo-name apache/flink --module flink-statebackend-rocksdb \
  --split-batches 20 --max-body-bytes 1600 \
  --out docs/experiments/rocksdb-tests
```

### 4. Aggregate Test Verdicts

```bash
./tools/repo-miner/target/release/repo-miner aggregate-tests \
  --input docs/experiments/rocksdb-tests/tests_extracted.jsonl \
  --verdicts-dir docs/experiments/rocksdb-tests/verdicts \
  --out docs/experiments/rocksdb-tests --model flash
```
