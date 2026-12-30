---
title: "Source Audit: SlateDB Data-Loss & Correctness Bugs (519-Commit Census, 2025–2026)"
category: source
flink_versions: ["1.20", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5-SNAPSHOT"]
status: verified
confidence: high
last_verified: 2026-12-30
sources:
  - "../experiments/slatedb-commits/RECEIPT.md"
  - "../experiments/slatedb-commits/CLUSTER_REPORT.md"
  - "../experiments/slatedb-commits/classified_commits.jsonl"
  - "slatedb/slatedb git history (HEAD 5918e6f17bb, v0.18.1-SNAPSHOT): slatedb/src"
related:
  - slatedb-architecture-and-flink-fit.md
  - ../topics/streaming-state-dataloss-playbook.md
  - risingwave-hummock-dataloss-audit.md
  - flink-rocksdb-dataloss-history.md
tags: [source-audit, slatedb, data-loss, silent-corruption, fencing, l0-watermark, projected-clone, cache-poisoning, bug-history]
---

# Source Audit: SlateDB Data-Loss & Correctness Bugs (`2025–2026`)

> **100% Census Coverage Receipt:** Backed by a pure-Rust `tools/repo-miner` subtractive census of all **`745 / 745`** commits touching `slatedb/src` (`HEAD 5918e6f17bb`, `v0.18.1-SNAPSHOT`; `743` Rust prod commits), with **`519 / 519`** non-feature/bug-candidate commits diff-classified across 10 batches (`--export-jsonl non-feature`, catching free-form bug titles without `fix:` prefixes): **`188` real bugs** (`158` regex vs. LLM disagreements caught), including **`19` `data_loss_or_unrestorable`** (`10.1%` of bugs, `14` in `2026`) and **`40` `silent_corruption_or_wrong_result`** (`21.3%` of bugs). Full dataset: [RECEIPT.md](../experiments/slatedb-commits/RECEIPT.md) · [CLUSTER_REPORT.md](../experiments/slatedb-commits/CLUSTER_REPORT.md) · [classified_commits.jsonl](../experiments/slatedb-commits/classified_commits.jsonl).

---

## 1. Four-Engine Storage Bug Comparison (Same `repo-miner` Taxonomy)

| Cluster | SlateDB *(519 non-feat of 743)* | Flink RocksDB *(499 all `src/main`)* | Flink ForStDB *(139 all `src/main`)* | RW Hummock *(499 fix/bug of 1,655)* |
|---|---:|---:|---:|---:|
| **`data_loss_or_unrestorable`** | **`19`** *(`10.1%`)* | `8` *(`5.3%`)* | `5` *(`8.6%`)* | `34` *(`8.9%`)* |
| **`silent_corruption_or_wrong_result`** | **`40`** *(`21.3%`)* | `26` *(`17.2%`)* | `9` *(`15.5%`)* | `52` *(`13.7%`)* |
| `crash_or_recovery_failure` | `58` | `57` | `27` | `100` |
| `memory_leak_or_oom` | `14` | `18` | `3` | `14` |
| `perf_or_compaction_or_io` | `28` | `19` | `4` | `118` |
| `config_or_observability_bug` | `29` | `23` | `4` | `62` |
| `non_bug_feature_or_refactor` | `331` | `348` | `81` | `119` |
| **Total Real Bugs / Classified** | **`188 / 519`** | **`151 / 499`** | **`58 / 139`** | **`380 / 499`** |

---

## 2. All 19 `data_loss_or_unrestorable` Bugs (5 Systemic Classes)

### A. CAS Writer / Compactor Fencing Breaches (`5` critical/high bugs)

| PR / SHA | Date | Severity | Verified Root Cause |
|---|---|---|---|
| `#2231` (`617dacbb`) | `2026-11-07` | high | `DbInner::replay_wal` did not refresh and re-validate `writer_epoch` after completing WAL replay, letting a writer fenced during replay finish opening with a stale epoch. |
| `#1694` (`bd686f37`) | `2026-05-20` | **critical** | `replay_wal` replayed an unbounded WAL range instead of stopping at the writer's own fencing WAL ID, letting a paused writer replay past a newer writer's fence and keep committing (split-brain). |
| `#1672` (`73b654b0`) | `2026-05-19` | **critical** | WAL GC deleted zero-byte WAL fence objects under normal `wal_options`, letting a stalled older writer overwrite the vacated WAL slot and acknowledge silently lost writes. |
| `#1682` (`09a6773a`) | `2026-05-18` | **critical** | `fence_writers` returned without refreshing the manifest and verifying `empty_wal_id > replay_after_wal_id`, allowing a fence to land behind an older writer's L0 flush barrier (split-brain). |
| `#1152` (`c48dac67`) | `2025-12-30` | high | `CompactorStateWriter` incremented `compactor_epoch` independently in `.manifest` and `.compactions`, allowing epochs to diverge and weakening compactor fencing. |

### B. L0 Compaction Watermark & Projected-Clone View Drops (`5` critical/high bugs, `2026`)

| PR / SHA | Date | Severity | Verified Root Cause |
|---|---|---|---|
| `#2194` (`d1dc56f1`) | `2026-10-28` | high | `CompactorState::finish_compaction` derived `last_compacted_l0_sst_view_id` from `spec.sources().first()` instead of walking `tree.l0` oldest-to-newest, risking writer manifest merge discarding uncompacted L0 SSTs. |
| `#2132` (`4923bf83`) | `2026-10-02` | **critical** | `Manifest::projected` reused `SsTableView` IDs across projected shards of the same parent SST, causing union-clone compaction to drop sibling views and permanently lose committed data. |
| `#2134` (`484d595d`) | `2026-09-29` | **critical** | `LsmTreeState` manifest merge fell through from `last_compacted_l0_sst_view_id` to `last_compacted_l0_sst_id`, dropping uncompacted views sharing a physical SST with the compacted view. |
| `#1576` (`f9b99771`) | `2026-04-22` | high | `Manifest::cloned_from_union` copied `parent_external_db.final_checkpoint_id` verbatim instead of generating a fresh UUID, letting union clones delete a parent's pinning checkpoint on the grandparent. |
| `#1459` (`2f9b8e23`) | `2026-03-27` | **critical** | `validate_compaction` permitted concurrent L0 compactions; out-of-order completion advanced `last_compacted_l0` and caused `merge_remote_manifest` to truncate still-in-flight L0 SSTs. |

### C. S3 GC Deleting Live Manifests, Fresh L0s & Active Compactions (`4` critical/high bugs)
- **`#1657` (`2e21cdf2`, `2026-05`, critical):** Deleting old manifest/`.compactions` objects without a monotonic `.boundary` watermark allowed stalled writers/compactors to recreate stale versions at or behind deleted IDs.
- **`#1071` (`47cceb5a`, `2025-12`, high), `#1028` (`b847b99d`, `2025-11`, critical), `#984` (`0874b23b`, `2025-11`, critical):** GC lacked active-compaction low-watermark coordination (and reset watermark to `u64::MAX` when idle), prematurely deleting newly flushed L0 SSTs and uncommitted SSTs from in-flight compactions.

### D. WAL Replay Boundary & `Db::close()` Flush Loss (`5` bugs)
- **`#1857` (`21779954`, `2026-06`, critical):** Concurrent flush and `write_batch` raced on WAL replay-point propagation across memtables/manifests.
- **`#1625` (`9d54e2a1`, `2026-05`, critical):** Flushing a replayed memtable to L0 during WAL replay advanced `replay_after_wal_id` past unflushed replayed batches, permanently skipping them after a crash.
- **`#637` (`1535fc1b`, `2025-06`, high):** `flush_imm_table` advanced `last_remote_persisted_seq` on L0 flush even with WAL enabled, letting `WalBufferManager` drop unflushed WAL tables.
- **`#1595` (`6f234802`, `2026-04`, medium) & `#1238` (`565598d1`, `2026-01`, medium):** `Db::close()` skipped flushing buffered writes on clean shutdown (`#1238`) and swallowed final flush errors while returning `Ok(())` (`#1595`).

---

## 3. Top `silent_corruption_or_wrong_result` Classes (`40` Bugs)

1. **Cross-Database Shared Cache Poisoning (`3` high bugs — direct hazard for Flink multi-operator shared `DbCache`):** `#1087` (`Db` `CachedKey` lacked per-DB scope ID), `#1350` (`CachedObjectStore` keyed relative paths without bucket root prefix), and `#1654` (`DbReaderBuilder` bypassed `DbCacheWrapper`)—all allowed shared caches to return **another database's blocks**.
2. **Projected-Clone Range Leaks (`2` critical/high bugs — Flink rescale path):** `#1781` (`SortedRunView::pop_sst` ignored `visible_range`, returning out-of-range parent keys) and `#1984` (projected clone copied and replayed parent WAL verbatim, leaking out-of-range keys).
3. **Compaction / Snapshot Retention & Key-Split Corruption (`5` high bugs):** `#1372` (compaction rolled over to a new SST mid-key, splitting one key across two SSTs in a `SortedRun`), `#1060` (merge compaction collapsed operands newer than `retention_min_seq`), `#976` & `#768` (compaction dropped tombstones/versions needed by active snapshots), `#1191` (L0 flush dropped durable `seq1` overwritten by non-durable `seq2`).
4. **Descending Scan, WAL Order & TTL Resurrection (`5` high bugs):** `#2067` & `#1484` (descending scans emitted key versions in wrong seq order), `#1389` (`DbReaderInner` pushed replayed WAL memtables with `push_back` instead of `push_front`), `#947` (`MergeIteratorHeapEntry::cmp` inverted seq order), `#939` (`FilterIterator` dropped expired TTL entries instead of converting to tombstones, reviving older values).
5. **Durability Filter, Transaction, Truncation & Codec Bugs (`5` high bugs):** `#2282` (`read_info` misclassified truncated corrupt SSTs `<= 10 B` as zero-byte WAL fences), `#1022` & `#937` (`DurabilityLevel::Remote` reads missed L0 or returned uncommitted RAM writes), `#1710` & `#1301` (SSI phantom/oracle races), `#763` (non-atomic WAL batch loop caused torn writes), `#679` (`as u16`/`as u32` length truncation).
