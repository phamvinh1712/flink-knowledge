use std::fs::{self, OpenOptions};
use std::io::Write;
use std::sync::Arc;

use chrono::Utc;
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{Implementation, ServerCapabilities, ServerConfig};
use rmcp::{ErrorData, ServerHandler, tool, tool_handler, tool_router};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::index::{CommitSearchFilter, KnowledgeIndex, SearchFilter, SearchMode, TestSearchFilter};
use crate::parser::resolve_doc_path;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct SearchArgs {
    #[schemars(description = "Natural-language query, Flink config key, FLIP ID, or class name")]
    pub query: String,
    #[schemars(description = "Search mode: 'hybrid' (default), 'keyword', or 'semantic'")]
    pub mode: Option<String>,
    #[schemars(description = "Optional category filter: topic, source, experiment, log, index, tracker")]
    pub category: Option<String>,
    #[schemars(description = "Optional Flink version filter (e.g. '1.20' or '2.0')")]
    pub flink_version: Option<String>,
    #[schemars(description = "Optional status filter: draft, partial, verified")]
    pub status: Option<String>,
    #[schemars(description = "Maximum results to return (default 5, max 50)")]
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct SearchCommitsArgs {
    #[schemars(description = "Optional substring query matched across subject, root_cause, evidence_quote, labels, and jira")]
    pub query: Option<String>,
    #[schemars(description = "Optional repository filter (e.g. 'apache/flink', 'frocksdb', 'slatedb')")]
    pub repo: Option<String>,
    #[schemars(description = "Optional module filter (e.g. 'flink-statebackend-rocksdb')")]
    pub module: Option<String>,
    #[schemars(description = "Optional primary_cluster filter: data_loss_or_unrestorable, silent_corruption_or_wrong_result, crash_or_recovery_failure, memory_leak_or_oom, perf_or_compaction_or_io, config_or_observability_bug, non_bug_feature_or_refactor")]
    pub cluster: Option<String>,
    #[schemars(description = "Optional severity filter: critical, high, medium, low, none")]
    pub severity: Option<String>,
    #[schemars(description = "Optional comparison target module filter (e.g. 'flink-statebackend-forst')")]
    pub compare_target: Option<String>,
    #[schemars(description = "Optional comparison status filter: likely_affected, check_needed, not_applicable")]
    pub compare_status: Option<String>,
    #[schemars(description = "Optional filter for real bugs only (true) or non-bug features/refactors (false)")]
    pub is_bug: Option<bool>,
    #[schemars(description = "Optional exact JIRA ID filter (e.g. 'FLINK-39923')")]
    pub jira: Option<String>,
    #[schemars(description = "Maximum commits to return (default 20, max 200)")]
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct SearchTestsArgs {
    #[schemars(description = "Optional substring query across test_id, invariant_tested, failure_prevented, evidence_quote, labels")]
    pub query: Option<String>,
    #[schemars(description = "Optional repository filter (e.g. 'apache/flink')")]
    pub repo: Option<String>,
    #[schemars(description = "Optional module filter (e.g. 'flink-statebackend-rocksdb')")]
    pub module: Option<String>,
    #[schemars(description = "Optional primary_cluster filter: data_loss_and_checkpoint_durability, state_correctness_and_semantics, rescale_and_recovery, concurrency_cancellation_and_lifecycle, memory_and_resource_management, performance_and_config")]
    pub cluster: Option<String>,
    #[schemars(description = "Optional portability filter: must_have, recommended, engine_specific")]
    pub portability: Option<String>,
    #[schemars(description = "Optional exact test class filter (e.g. 'RocksDBRecoveryTest')")]
    pub test_class: Option<String>,
    #[schemars(description = "Optional JIRA ID substring filter (e.g. 'FLINK-38574')")]
    pub jira: Option<String>,
    #[schemars(description = "Maximum tests to return (default 25, max 300)")]
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetDocumentArgs {
    #[schemars(description = "Document path relative to docs/ (e.g. 'topics/checkpointing-and-state-overview.md')")]
    pub path: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ListDocumentsArgs {
    #[schemars(description = "Optional category filter: topic, source, experiment, log")]
    pub category: Option<String>,
    #[schemars(description = "Optional Flink version filter (e.g. '2.0')")]
    pub flink_version: Option<String>,
    #[schemars(description = "Optional status filter: draft, partial, verified")]
    pub status: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct WriteNoteArgs {
    #[schemars(description = "Target Markdown path relative to docs/ (e.g. 'topics/forst.md')")]
    pub path: String,
    #[schemars(description = "Complete Markdown content including YAML frontmatter")]
    pub content: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct AppendLogArgs {
    #[schemars(description = "Markdown log entry to append to today's research journal under docs/log/YYYY-MM-DD.md")]
    pub entry: String,
}

#[derive(Debug, Serialize)]
struct DocSummary {
    path: String,
    title: String,
    category: String,
    flink_versions: Vec<String>,
    status: String,
    tags: Vec<String>,
}

#[derive(Clone)]
pub struct FlinkKnowledgeServer {
    index: Arc<KnowledgeIndex>,
    allow_write: bool,
    #[expect(dead_code, reason = "accessed by #[tool_handler] macro")]
    tool_router: ToolRouter<Self>,
}

impl FlinkKnowledgeServer {
    pub fn new(index: Arc<KnowledgeIndex>, allow_write: bool) -> Self {
        Self {
            index,
            allow_write,
            tool_router: Self::tool_router(),
        }
    }

    fn require_write(&self) -> Result<(), ErrorData> {
        if !self.allow_write {
            return Err(ErrorData::invalid_request(
                "MCP server is running in read-only mode. Start with --allow-write to enable note edits.",
                None,
            ));
        }
        Ok(())
    }
}

#[tool_router]
impl FlinkKnowledgeServer {
    #[tool(description = "Hybrid (Tantivy BM25 + LanceDB vector RRF) search across Apache Flink research notes, FLIPs, and experiments.")]
    async fn search_knowledge(
        &self,
        Parameters(args): Parameters<SearchArgs>,
    ) -> Result<String, ErrorData> {
        let mode = match args.mode.as_deref().map(|s| s.to_lowercase()).as_deref() {
            None | Some("hybrid") => SearchMode::Hybrid,
            Some("keyword") => SearchMode::Keyword,
            Some("semantic") => SearchMode::Semantic,
            Some(other) => {
                return Err(ErrorData::invalid_params(
                    format!("invalid mode '{other}': expected hybrid, keyword, or semantic"),
                    None,
                ));
            }
        };

        let filter = SearchFilter {
            category: args.category,
            flink_version: args.flink_version,
            status: args.status,
            limit: args.limit.unwrap_or(5),
        };

        let hits = self
            .index
            .search(&args.query, mode, &filter)
            .await
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        serde_json::to_string_pretty(&hits)
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))
    }

    #[tool(description = "Query LLM-classified git-miner commits stored in LanceDB by repo, module, cluster, severity, compare_target/compare_status, JIRA ID, or text.")]
    async fn search_commits(
        &self,
        Parameters(args): Parameters<SearchCommitsArgs>,
    ) -> Result<String, ErrorData> {
        let filter = CommitSearchFilter {
            query: args.query,
            repo: args.repo,
            module: args.module,
            cluster: args.cluster,
            severity: args.severity,
            compare_target: args.compare_target,
            compare_status: args.compare_status,
            is_bug: args.is_bug,
            jira: args.jira,
            limit: args.limit.unwrap_or(20),
        };
        let rows = self
            .index
            .search_commits(&filter)
            .await
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        serde_json::to_string_pretty(&rows)
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))
    }

    #[tool(description = "Query LLM-classified StateBackend test blueprints stored in LanceDB by cluster, portability (must_have/recommended/engine_specific), repo, module, class, or text.")]
    async fn search_tests(
        &self,
        Parameters(args): Parameters<SearchTestsArgs>,
    ) -> Result<String, ErrorData> {
        let filter = TestSearchFilter {
            query: args.query,
            repo: args.repo,
            module: args.module,
            cluster: args.cluster,
            portability: args.portability,
            test_class: args.test_class,
            jira: args.jira,
            limit: args.limit.unwrap_or(25),
        };
        let rows = self
            .index
            .search_tests(&filter)
            .await
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        serde_json::to_string_pretty(&rows)
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))
    }

    #[tool(description = "Read the complete Markdown content of a specific Flink knowledge document by path relative to docs/.")]
    async fn get_document(
        &self,
        Parameters(args): Parameters<GetDocumentArgs>,
    ) -> Result<String, ErrorData> {
        let path = resolve_doc_path(self.index.docs_dir(), &args.path)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;

        fs::read_to_string(&path).map_err(|e| {
            ErrorData::invalid_params(format!("failed to read '{}': {e}", args.path), None)
        })
    }

    #[tool(description = "List curated Flink research documents with their YAML metadata (category, flink_versions, status, tags).")]
    async fn list_documents(
        &self,
        Parameters(args): Parameters<ListDocumentsArgs>,
    ) -> Result<String, ErrorData> {
        let filter = SearchFilter {
            category: args.category,
            flink_version: args.flink_version,
            status: args.status,
            limit: 0,
        };

        let docs = self
            .index
            .list_documents(&filter)
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let summaries: Vec<DocSummary> = docs
            .into_iter()
            .map(|d| DocSummary {
                path: d.path,
                title: d.title,
                category: d.category,
                flink_versions: d.meta.flink_versions,
                status: d.meta.status.unwrap_or_else(|| "draft".to_string()),
                tags: d.meta.tags,
            })
            .collect();

        serde_json::to_string_pretty(&summaries)
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))
    }

    #[tool(description = "Read docs/OPEN_QUESTIONS.md to see active Flink research hypotheses, unknowns, and unresolved contradictions.")]
    async fn get_open_questions(&self) -> Result<String, ErrorData> {
        let path = self.index.docs_dir().join("OPEN_QUESTIONS.md");
        fs::read_to_string(&path)
            .map_err(|e| ErrorData::internal_error(format!("failed to read OPEN_QUESTIONS.md: {e}"), None))
    }

    #[tool(description = "Rebuild the Tantivy and LanceDB search indexes from docs/.")]
    async fn reindex(&self) -> Result<String, ErrorData> {
        let stats = self
            .index
            .reindex()
            .await
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        serde_json::to_string_pretty(&stats)
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))
    }

    #[tool(description = "Create or overwrite a Markdown note under docs/ and reindex (requires --allow-write).")]
    async fn write_note(
        &self,
        Parameters(args): Parameters<WriteNoteArgs>,
    ) -> Result<String, ErrorData> {
        self.require_write()?;
        if !args.path.ends_with(".md") {
            return Err(ErrorData::invalid_params(
                "path must end with .md",
                None,
            ));
        }

        let target = resolve_doc_path(self.index.docs_dir(), &args.path)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        }
        fs::write(&target, &args.content)
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let stats = self
            .index
            .reindex()
            .await
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        Ok(format!(
            "Saved '{}' and reindexed {} documents ({} chunks).",
            args.path, stats.documents, stats.chunks
        ))
    }

    #[tool(description = "Append a timestamped entry to docs/log/YYYY-MM-DD.md and reindex (requires --allow-write).")]
    async fn append_log(
        &self,
        Parameters(args): Parameters<AppendLogArgs>,
    ) -> Result<String, ErrorData> {
        self.require_write()?;
        let today = Utc::now().format("%Y-%m-%d").to_string();
        let rel = format!("log/{today}.md");
        let target = resolve_doc_path(self.index.docs_dir(), &rel)
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        }

        let is_new = !target.exists();
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&target)
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        if is_new {
            writeln!(
                file,
                "---\ntitle: \"{today}: Research Log\"\ncategory: log\nflink_versions: [\"1.20\", \"2.0\"]\nstatus: draft\nlast_verified: {today}\ntags: [log]\n---\n\n# {today}: Research Log\n"
            )
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        }

        let ts = Utc::now().format("%H:%M UTC");
        writeln!(file, "\n## {ts}\n\n{}\n", args.entry.trim())
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let stats = self
            .index
            .reindex()
            .await
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        Ok(format!(
            "Appended entry to '{rel}' and reindexed {} documents ({} chunks).",
            stats.documents, stats.chunks
        ))
    }
}

#[tool_handler]
impl ServerHandler for FlinkKnowledgeServer {
    fn get_info(&self) -> ServerConfig {
        let mode_note = if self.allow_write {
            "Read/write mode enabled (`write_note` and `append_log` are active)."
        } else {
            "Read-only mode active (start with `--allow-write` to permit edits)."
        };

        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(
                Implementation::new("flink-knowledge-mcp", env!("CARGO_PKG_VERSION"))
                    .with_title("Apache Flink Research Knowledge Base MCP"),
            )
            .with_instructions(format!(
                "Search and read curated Apache Flink research notes stored in Git Markdown. Start with `list_documents`, `get_open_questions`, or `search_knowledge` (hybrid BM25 + vector search). {mode_note}"
            ))
    }
}
