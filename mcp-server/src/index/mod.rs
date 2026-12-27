pub mod commits_store;
#[cfg(feature = "vectors")]
pub mod lance_store;
pub mod tantivy_store;
pub mod tests_store;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[cfg(feature = "vectors")]
use anyhow::Context;
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

use crate::embedder::Embedder;
pub use crate::index::commits_store::{ClassifiedCommit, CommitSearchFilter, CommitsStore};
#[cfg(feature = "vectors")]
use crate::index::lance_store::LanceStore;
use crate::index::tantivy_store::TantivyStore;
pub use crate::index::tests_store::{ClassifiedTest, TestSearchFilter, TestsStore};
use crate::parser::{Chunk, ParsedDocument, chunk_document, load_documents};

const RRF_K: f32 = 60.0;
const SNIPPET_MAX_CHARS: usize = 500;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum SearchMode {
    #[default]
    Hybrid,
    Keyword,
    Semantic,
}

#[derive(Debug, Clone, Default)]
pub struct SearchFilter {
    pub category: Option<String>,
    pub flink_version: Option<String>,
    pub status: Option<String>,
    pub limit: usize,
}

#[derive(Debug, Clone)]
pub struct ChunkCandidate {
    pub chunk_id: String,
    pub doc_path: String,
    pub title: String,
    pub heading_path: String,
    pub category: String,
    pub flink_versions: Vec<String>,
    pub status: String,
    pub content: String,
    #[allow(dead_code)]
    pub raw_score: f32,
}

#[derive(Debug, Clone, Serialize)]
pub struct SearchHit {
    pub doc_path: String,
    pub title: String,
    pub heading_path: String,
    pub category: String,
    pub flink_versions: Vec<String>,
    pub status: String,
    pub score: f32,
    pub matched_by: Vec<String>,
    pub snippet: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct IndexStats {
    pub documents: usize,
    pub chunks: usize,
    pub commits_indexed: usize,
    pub tests_indexed: usize,
    pub lancedb_commits_enabled: bool,
    pub vectors_indexed: bool,
    pub tantivy_dir: String,
    pub lancedb_dir: Option<String>,
}

pub fn matches_filters(c: &ChunkCandidate, filter: &SearchFilter) -> bool {
    if let Some(cat) = &filter.category
        && !c.category.eq_ignore_ascii_case(cat.trim())
    {
        return false;
    }
    if let Some(status) = &filter.status
        && !c.status.eq_ignore_ascii_case(status.trim())
    {
        return false;
    }
    if let Some(ver) = &filter.flink_version {
        let needle = ver.trim().to_lowercase();
        if !c
            .flink_versions
            .iter()
            .any(|v| v.to_lowercase().contains(&needle))
        {
            return false;
        }
    }
    true
}

fn truncate_snippet(content: &str, max_chars: usize) -> String {
    let trimmed = content.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_string();
    }
    let truncated: String = trimmed.chars().take(max_chars).collect();
    format!("{truncated}...")
}

/// Fuse lexical and semantic candidates via Reciprocal Rank Fusion (RRF).
pub fn fuse_rrf(
    lexical: Vec<ChunkCandidate>,
    semantic: Vec<ChunkCandidate>,
    limit: usize,
) -> Vec<SearchHit> {
    struct Accum {
        candidate: ChunkCandidate,
        score: f32,
        matched_by: Vec<String>,
    }

    let mut map: HashMap<String, Accum> = HashMap::new();

    for (rank, cand) in lexical.into_iter().enumerate() {
        let rrf = 1.0 / (RRF_K + (rank as f32) + 1.0);
        let entry = map.entry(cand.chunk_id.clone()).or_insert_with(|| Accum {
            candidate: cand,
            score: 0.0,
            matched_by: Vec::new(),
        });
        entry.score += rrf;
        entry.matched_by.push("keyword".to_string());
    }

    for (rank, cand) in semantic.into_iter().enumerate() {
        let rrf = 1.0 / (RRF_K + (rank as f32) + 1.0);
        let entry = map.entry(cand.chunk_id.clone()).or_insert_with(|| Accum {
            candidate: cand,
            score: 0.0,
            matched_by: Vec::new(),
        });
        entry.score += rrf;
        if !entry.matched_by.iter().any(|m| m == "semantic") {
            entry.matched_by.push("semantic".to_string());
        }
    }

    let mut items: Vec<Accum> = map.into_values().collect();
    items.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.candidate.doc_path.cmp(&b.candidate.doc_path))
    });

    items
        .into_iter()
        .take(limit)
        .map(|acc| SearchHit {
            doc_path: acc.candidate.doc_path,
            title: acc.candidate.title,
            heading_path: acc.candidate.heading_path,
            category: acc.candidate.category,
            flink_versions: acc.candidate.flink_versions,
            status: acc.candidate.status,
            score: acc.score,
            matched_by: acc.matched_by,
            snippet: truncate_snippet(&acc.candidate.content, SNIPPET_MAX_CHARS),
        })
        .collect()
}

pub struct KnowledgeIndex {
    docs_dir: PathBuf,
    tantivy: RwLock<TantivyStore>,
    commits: RwLock<CommitsStore>,
    tests: RwLock<TestsStore>,
    #[cfg(feature = "vectors")]
    lance: Option<RwLock<LanceStore>>,
    #[cfg(feature = "vectors")]
    embedder: Option<Arc<dyn Embedder>>,
}

impl KnowledgeIndex {
    pub async fn open(
        docs_dir: PathBuf,
        index_dir: PathBuf,
        embedder: Option<Arc<dyn Embedder>>,
    ) -> Result<Self> {
        let tantivy_store = TantivyStore::open_or_create(index_dir.join("tantivy"))?;
        let commits_store = CommitsStore::open_or_create(docs_dir.clone(), &index_dir).await?;
        let tests_store = TestsStore::open_or_create(docs_dir.clone(), &index_dir).await?;

        #[cfg(feature = "vectors")]
        {
            let lance = if embedder.is_some() {
                Some(RwLock::new(
                    LanceStore::open_or_create(index_dir.join("lancedb")).await?,
                ))
            } else {
                None
            };
            Ok(Self {
                docs_dir,
                tantivy: RwLock::new(tantivy_store),
                commits: RwLock::new(commits_store),
                tests: RwLock::new(tests_store),
                lance,
                embedder,
            })
        }

        #[cfg(not(feature = "vectors"))]
        {
            let _ = embedder;
            Ok(Self {
                docs_dir,
                tantivy: RwLock::new(tantivy_store),
                commits: RwLock::new(commits_store),
                tests: RwLock::new(tests_store),
            })
        }
    }

    pub fn docs_dir(&self) -> &Path {
        &self.docs_dir
    }

    pub fn vectors_enabled(&self) -> bool {
        #[cfg(feature = "vectors")]
        {
            self.embedder.is_some() && self.lance.is_some()
        }
        #[cfg(not(feature = "vectors"))]
        {
            false
        }
    }

    pub async fn ensure_indexed(&self) -> Result<Option<IndexStats>> {
        let tantivy_ready = self.tantivy.read().await.is_ready();
        let commits_ready = self.commits.read().await.is_ready().await;
        let tests_ready = self.tests.read().await.is_ready().await;
        #[cfg(feature = "vectors")]
        let lance_ready = match &self.lance {
            Some(l) => l.read().await.is_ready().await,
            None => true,
        };
        #[cfg(not(feature = "vectors"))]
        let lance_ready = true;

        if !tantivy_ready || !commits_ready || !tests_ready || !lance_ready {
            let stats = self.reindex().await?;
            return Ok(Some(stats));
        }
        Ok(None)
    }

    pub async fn reindex(&self) -> Result<IndexStats> {
        let docs = load_documents(&self.docs_dir)?;
        let chunks: Vec<Chunk> = docs.iter().flat_map(chunk_document).collect();

        let tantivy_dir = {
            let mut tantivy = self.tantivy.write().await;
            tantivy.rebuild(&chunks)?;
            tantivy.dir().display().to_string()
        };

        #[allow(unused_mut)]
        let mut vectors_indexed = false;
        #[allow(unused_mut)]
        let mut lancedb_dir = {
            let commits_guard = self.commits.read().await;
            commits_guard.lancedb_dir()
        };

        let (commits_indexed, lancedb_commits_enabled) = {
            let commits_guard = self.commits.write().await;
            let count = commits_guard.rebuild().await?;
            (count, commits_guard.lancedb_enabled())
        };
        let tests_indexed = {
            let tests_guard = self.tests.write().await;
            tests_guard.rebuild().await?
        };

        #[cfg(feature = "vectors")]
        if let (Some(embedder), Some(lance_lock)) = (&self.embedder, &self.lance) {
            let texts: Vec<String> = chunks
                .iter()
                .map(|c| {
                    format!(
                        "{} | {} | {}\n{}",
                        c.title,
                        c.heading_path,
                        c.flink_versions.join(", "),
                        c.content
                    )
                })
                .collect();

            let embedder_clone = Arc::clone(embedder);
            let vectors = tokio::task::spawn_blocking(move || embedder_clone.embed_passages(&texts))
                .await
                .context("embedding task panicked")??;

            let lance = lance_lock.write().await;
            lance.rebuild(&chunks, &vectors, embedder.dim()).await?;
            vectors_indexed = true;
            lancedb_dir = Some(lance.dir().display().to_string());
        }

        Ok(IndexStats {
            documents: docs.len(),
            chunks: chunks.len(),
            commits_indexed,
            tests_indexed,
            lancedb_commits_enabled,
            vectors_indexed,
            tantivy_dir,
            lancedb_dir,
        })
    }

    pub async fn search_commits(
        &self,
        filter: &CommitSearchFilter,
    ) -> Result<Vec<ClassifiedCommit>> {
        self.commits.read().await.search(filter).await
    }

    pub async fn search_tests(&self, filter: &TestSearchFilter) -> Result<Vec<ClassifiedTest>> {
        self.tests.read().await.search(filter).await
    }

    pub async fn search(
        &self,
        query: &str,
        mode: SearchMode,
        filter: &SearchFilter,
    ) -> Result<Vec<SearchHit>> {
        let query = query.trim();
        if query.is_empty() {
            bail!("search query must not be empty");
        }
        let limit = if filter.limit == 0 { 5 } else { filter.limit.min(50) };
        let fetch_limit = (limit * 4).max(20);

        let effective_mode = match mode {
            SearchMode::Semantic if !self.vectors_enabled() => SearchMode::Keyword,
            SearchMode::Hybrid if !self.vectors_enabled() => SearchMode::Keyword,
            other => other,
        };

        let lexical = if matches!(effective_mode, SearchMode::Hybrid | SearchMode::Keyword) {
            self.tantivy
                .read()
                .await
                .search(query, filter, fetch_limit)?
        } else {
            Vec::new()
        };

        #[cfg(feature = "vectors")]
        let semantic = if matches!(effective_mode, SearchMode::Hybrid | SearchMode::Semantic) {
            if let (Some(embedder), Some(lance_lock)) = (&self.embedder, &self.lance) {
                let embedder_clone = Arc::clone(embedder);
                let q = query.to_string();
                let q_vec = tokio::task::spawn_blocking(move || embedder_clone.embed_query(&q))
                    .await
                    .context("query embedding task panicked")??;
                lance_lock
                    .read()
                    .await
                    .search(&q_vec, filter, fetch_limit)
                    .await?
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        };

        #[cfg(not(feature = "vectors"))]
        let semantic = Vec::new();

        Ok(fuse_rrf(lexical, semantic, limit))
    }

    pub fn list_documents(&self, filter: &SearchFilter) -> Result<Vec<ParsedDocument>> {
        let docs = load_documents(&self.docs_dir)?;
        let filtered = docs
            .into_iter()
            .filter(|doc| {
                let status = doc
                    .meta
                    .status
                    .clone()
                    .unwrap_or_else(|| "draft".to_string());
                let cand = ChunkCandidate {
                    chunk_id: String::new(),
                    doc_path: doc.path.clone(),
                    title: doc.title.clone(),
                    heading_path: String::new(),
                    category: doc.category.clone(),
                    flink_versions: doc.meta.flink_versions.clone(),
                    status,
                    content: String::new(),
                    raw_score: 0.0,
                };
                matches_filters(&cand, filter)
            })
            .collect();
        Ok(filtered)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn tantivy_index_and_search_end_to_end() -> Result<()> {
        let tmp = TempDir::new()?;
        let docs_dir = tmp.path().join("docs");
        std::fs::create_dir_all(docs_dir.join("topics"))?;

        std::fs::write(
            docs_dir.join("topics/forst.md"),
            r#"---
title: ForSt State Backend
category: topic
flink_versions: ["2.4"]
status: verified
tags: [forst, state, async]
---

# ForSt State Backend

`state.backend.forst` decouples remote state storage from local NVMe disks using StateFuture.
"#,
        )?;

        std::fs::write(
            docs_dir.join("topics/watermarks.md"),
            r#"---
title: Watermark Alignment
category: topic
flink_versions: ["1.20"]
status: draft
tags: [watermarks, event-time]
---

# Watermark Alignment

Bounded out-of-orderness watermarks pause fast sources when skew exceeds the drift limit.
"#,
        )?;

        let index = KnowledgeIndex::open(docs_dir, tmp.path().join(".index"), None).await?;
        let stats = index.reindex().await?;
        assert_eq!(stats.documents, 2);
        assert!(stats.chunks >= 2);
        assert!(!stats.vectors_indexed);

        let hits = index
            .search(
                "ForSt StateFuture",
                SearchMode::Hybrid,
                &SearchFilter {
                    limit: 5,
                    ..Default::default()
                },
            )
            .await?;
        assert!(!hits.is_empty());
        assert_eq!(hits[0].doc_path, "topics/forst.md");

        let v120 = index
            .search(
                "watermarks",
                SearchMode::Keyword,
                &SearchFilter {
                    flink_version: Some("1.20".to_string()),
                    limit: 5,
                    ..Default::default()
                },
            )
            .await?;
        assert_eq!(v120.len(), 1);
        assert_eq!(v120[0].doc_path, "topics/watermarks.md");
        Ok(())
    }

    #[tokio::test]
    async fn commits_store_index_and_query_end_to_end() -> Result<()> {
        let tmp = TempDir::new()?;
        let docs_dir = tmp.path().join("docs");
        std::fs::create_dir_all(docs_dir.join("experiments/rocksdb-census"))?;
        std::fs::write(
            docs_dir.join("experiments/rocksdb-census/classified_commits.jsonl"),
            r#"{"repo":"apache/flink","module":"flink-statebackend-rocksdb","sha":"3e3e270c98d","date":"2026-07-07","jira":"FLINK-39923","subject":"Fix Statistics leak","heuristic_bucket":"perf_memory","jira_fetched":true,"jira_type":"Bug","jira_priority":"Critical","is_bug":true,"primary_cluster":"memory_leak_or_oom","labels":["native-memory","jni"],"severity":"critical","root_cause":"Statistics JNI shared_ptr leaks","compare_target":"flink-statebackend-forst","compare_status":"check_needed","evidence_quote":"leaks without explicit close","confidence":"high"}
{"repo":"apache/flink","module":"flink-statebackend-rocksdb","sha":"fb5fd483f91","date":"2024-06-12","jira":"FLINK-35570","subject":"Placeholder handle in file merging","heuristic_bucket":"uncategorized_main","jira_fetched":true,"jira_type":"Bug","jira_priority":"Major","is_bug":true,"primary_cluster":"data_loss_or_unrestorable","labels":["file-merging"],"severity":"high","root_cause":"PlaceholderStreamStateHandle skipped","compare_target":"flink-statebackend-forst","compare_status":"check_needed","evidence_quote":"PlaceholderStreamStateHandle","confidence":"high"}
"#,
        )?;

        let index = KnowledgeIndex::open(docs_dir, tmp.path().join(".index"), None).await?;
        let stats = index.reindex().await?;
        assert_eq!(stats.commits_indexed, 2);
        assert_eq!(stats.lancedb_commits_enabled, cfg!(feature = "lancedb-store"));

        let oom = index
            .search_commits(&CommitSearchFilter {
                repo: Some("apache/flink".to_string()),
                module: Some("flink-statebackend-rocksdb".to_string()),
                cluster: Some("memory_leak_or_oom".to_string()),
                severity: Some("critical".to_string()),
                compare_target: Some("flink-statebackend-forst".to_string()),
                compare_status: Some("check_needed".to_string()),
                is_bug: Some(true),
                ..Default::default()
            })
            .await?;
        assert_eq!(oom.len(), 1);
        assert_eq!(oom[0].jira, "FLINK-39923");

        let by_text = index
            .search_commits(&CommitSearchFilter {
                query: Some("PlaceholderStreamStateHandle".to_string()),
                ..Default::default()
            })
            .await?;
        assert_eq!(by_text.len(), 1);
        assert_eq!(by_text[0].sha, "fb5fd483f91");
        Ok(())
    }

    #[tokio::test]
    async fn tests_store_index_and_query_end_to_end() -> Result<()> {
        let tmp = TempDir::new()?;
        let docs_dir = tmp.path().join("docs");
        std::fs::create_dir_all(docs_dir.join("experiments/rocksdb-tests"))?;
        std::fs::write(
            docs_dir.join("experiments/rocksdb-tests/classified_tests.jsonl"),
            r#"{"test_id":"RocksDBRecoveryTest#testClaimRestore","repo":"apache/flink","module":"flink-statebackend-rocksdb","test_file":"RocksDBRecoveryTest.java","test_class":"RocksDBRecoveryTest","method_name":"testClaimRestore","line_start":10,"line_end":40,"primary_cluster":"data_loss_and_checkpoint_durability","labels":["claim","savepoint"],"portability":"must_have","invariant_tested":"Restoring from native savepoint in CLAIM mode keeps subsequent checkpoints restorable","failure_prevented":"Unrestorable checkpoint due to broken relative SST paths","related_jira":"FLINK-39964","evidence_quote":"RecoveryClaimMode.CLAIM","confidence":"high"}
{"test_id":"RocksDBStateBackendConfigTest#testOptions","repo":"apache/flink","module":"flink-statebackend-rocksdb","test_file":"RocksDBStateBackendConfigTest.java","test_class":"RocksDBStateBackendConfigTest","method_name":"testOptions","line_start":50,"line_end":70,"primary_cluster":"performance_and_config","labels":["options"],"portability":"engine_specific","invariant_tested":"Verifies RocksDB DBOptions parsing","failure_prevented":"Bad config value","related_jira":"-","evidence_quote":"setMaxBackgroundJobs","confidence":"high"}
"#,
        )?;

        let index = KnowledgeIndex::open(docs_dir, tmp.path().join(".index"), None).await?;
        let stats = index.reindex().await?;
        assert_eq!(stats.tests_indexed, 2);

        let must_have = index
            .search_tests(&TestSearchFilter {
                repo: Some("apache/flink".to_string()),
                module: Some("flink-statebackend-rocksdb".to_string()),
                cluster: Some("data_loss_and_checkpoint_durability".to_string()),
                portability: Some("must_have".to_string()),
                ..Default::default()
            })
            .await?;
        assert_eq!(must_have.len(), 1);
        assert_eq!(must_have[0].test_id, "RocksDBRecoveryTest#testClaimRestore");
        Ok(())
    }

    #[cfg(feature = "vectors")]
    #[tokio::test]
    async fn hybrid_index_and_search_end_to_end() -> Result<()> {
        use crate::embedder::HashTestEmbedder;

        let tmp = TempDir::new()?;
        let docs_dir = tmp.path().join("docs");
        std::fs::create_dir_all(docs_dir.join("topics"))?;

        std::fs::write(
            docs_dir.join("topics/forst.md"),
            r#"---
title: ForSt State Backend
category: topic
flink_versions: ["2.0"]
status: verified
tags: [forst, state, async]
---

# ForSt State Backend

`state.backend.forst` decouples remote state storage from local NVMe disks using StateFuture.
"#,
        )?;

        let embedder: Arc<dyn Embedder> = Arc::new(HashTestEmbedder::new(64));
        let index =
            KnowledgeIndex::open(docs_dir, tmp.path().join(".index"), Some(embedder)).await?;
        let stats = index.reindex().await?;
        assert!(stats.vectors_indexed);

        let hits = index
            .search(
                "ForSt remote state StateFuture",
                SearchMode::Hybrid,
                &SearchFilter {
                    limit: 5,
                    ..Default::default()
                },
            )
            .await?;
        assert_eq!(hits[0].doc_path, "topics/forst.md");
        assert!(hits[0].matched_by.contains(&"keyword".to_string()));
        assert!(hits[0].matched_by.contains(&"semantic".to_string()));
        Ok(())
    }
}
