mod embedder;
mod index;
mod mcp;
mod parser;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use axum::Router;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::get;
use clap::{Parser, Subcommand, ValueEnum};
use rmcp::ServiceExt;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use tracing_subscriber::EnvFilter;

use crate::embedder::Embedder;
#[cfg(feature = "vectors")]
use crate::embedder::FastEmbedder;
use crate::index::{CommitSearchFilter, KnowledgeIndex, SearchFilter, SearchMode, TestSearchFilter};
use crate::mcp::FlinkKnowledgeServer;

#[derive(Parser, Debug)]
#[command(
    name = "flink-knowledge-mcp",
    version,
    about = "Rust MCP server (rmcp + Tantivy + LanceDB + fastembed) for Apache Flink research"
)]
struct Cli {
    /// Path to Markdown docs directory (auto-detects ./docs or ../docs if omitted)
    #[arg(long, env = "FLINK_DOCS_DIR", global = true)]
    docs_dir: Option<PathBuf>,

    /// Path to generated search index directory
    #[arg(long, env = "FLINK_INDEX_DIR", global = true)]
    index_dir: Option<PathBuf>,

    /// Path to fastembed ONNX model cache directory
    #[arg(long, env = "FASTEMBED_CACHE_DIR", global = true)]
    cache_dir: Option<PathBuf>,

    /// Disable vector embeddings / LanceDB and use Tantivy BM25 lexical search only
    #[arg(long, env = "FLINK_NO_VECTORS", global = true, default_value_t = false)]
    no_vectors: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Copy, Clone, Debug, ValueEnum)]
enum CliSearchMode {
    Hybrid,
    Keyword,
    Semantic,
}

impl From<CliSearchMode> for SearchMode {
    fn from(value: CliSearchMode) -> Self {
        match value {
            CliSearchMode::Hybrid => SearchMode::Hybrid,
            CliSearchMode::Keyword => SearchMode::Keyword,
            CliSearchMode::Semantic => SearchMode::Semantic,
        }
    }
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Build or rebuild Tantivy (+ LanceDB) indexes from docs/
    Index,
    /// Run a search query directly from the CLI
    Search {
        /// Query string
        query: String,
        /// Search mode
        #[arg(long, value_enum, default_value_t = CliSearchMode::Hybrid)]
        mode: CliSearchMode,
        /// Filter by category (topic, source, experiment, log)
        #[arg(long)]
        category: Option<String>,
        /// Filter by Flink version (e.g. 1.20 or 2.0)
        #[arg(long)]
        flink_version: Option<String>,
        /// Filter by status (draft, partial, verified)
        #[arg(long)]
        status: Option<String>,
        /// Maximum number of results
        #[arg(long, default_value_t = 5)]
        limit: usize,
    },
    /// Query LLM-classified git-miner commits stored in LanceDB
    SearchCommits {
        /// Optional substring query
        #[arg(long)]
        query: Option<String>,
        /// Filter by repository (e.g. apache/flink)
        #[arg(long)]
        repo: Option<String>,
        /// Filter by module (e.g. flink-statebackend-rocksdb)
        #[arg(long)]
        module: Option<String>,
        /// Filter by primary_cluster
        #[arg(long)]
        cluster: Option<String>,
        /// Filter by severity (critical, high, medium, low, none)
        #[arg(long)]
        severity: Option<String>,
        /// Filter by compare_target (e.g. flink-statebackend-forst)
        #[arg(long)]
        compare_target: Option<String>,
        /// Filter by compare_status (likely_affected, check_needed, not_applicable)
        #[arg(long)]
        compare_status: Option<String>,
        /// Filter by is_bug (true/false)
        #[arg(long)]
        is_bug: Option<bool>,
        /// Filter by exact JIRA ID (e.g. FLINK-39923)
        #[arg(long)]
        jira: Option<String>,
        /// Maximum number of results
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    /// Query LLM-classified repo-miner test blueprints stored in LanceDB
    SearchTests {
        /// Optional substring query
        #[arg(long)]
        query: Option<String>,
        /// Filter by repository (e.g. apache/flink)
        #[arg(long)]
        repo: Option<String>,
        /// Filter by module (e.g. flink-statebackend-rocksdb)
        #[arg(long)]
        module: Option<String>,
        /// Filter by primary_cluster
        #[arg(long)]
        cluster: Option<String>,
        /// Filter by portability (must_have, recommended, engine_specific)
        #[arg(long)]
        portability: Option<String>,
        /// Filter by exact test_class
        #[arg(long)]
        test_class: Option<String>,
        /// Filter by JIRA substring
        #[arg(long)]
        jira: Option<String>,
        /// Maximum number of results
        #[arg(long, default_value_t = 25)]
        limit: usize,
    },
    /// Start the MCP server (stdio by default, or Streamable HTTP with --http)
    Serve {
        /// Run over stdio (default when --http is not specified)
        #[arg(long, default_value_t = false)]
        stdio: bool,
        /// Bind address for shared Streamable HTTP MCP server (e.g. 0.0.0.0:8080)
        #[arg(long)]
        http: Option<SocketAddr>,
        /// Enable write_note and append_log MCP tools (read-only by default)
        #[arg(long, default_value_t = false)]
        allow_write: bool,
        /// Optional Bearer token required for --http /mcp requests
        #[arg(long, env = "FLINK_MCP_AUTH_TOKEN")]
        auth_token: Option<String>,
    },
}

fn resolve_paths(cli: &Cli) -> (PathBuf, PathBuf, PathBuf) {
    let docs_dir = cli.docs_dir.clone().unwrap_or_else(|| {
        let local = PathBuf::from("docs");
        if local.exists() {
            local
        } else {
            PathBuf::from("../docs")
        }
    });

    let repo_root = docs_dir
        .parent()
        .map(PathBuf::from)
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| PathBuf::from("."));

    let index_dir = cli
        .index_dir
        .clone()
        .unwrap_or_else(|| repo_root.join(".index"));
    let cache_dir = cli
        .cache_dir
        .clone()
        .unwrap_or_else(|| repo_root.join(".fastembed_cache"));

    (docs_dir, index_dir, cache_dir)
}

async fn bearer_auth(
    State(expected): State<Option<Arc<String>>>,
    req: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let Some(token) = expected else {
        return Ok(next.run(req).await);
    };

    let provided = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "));

    if provided == Some(token.as_str()) {
        Ok(next.run(req).await)
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    // Always write logs to stderr so stdio MCP stdout remains clean JSON-RPC.
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    let (docs_dir, index_dir, cache_dir) = resolve_paths(&cli);

    let embedder: Option<Arc<dyn Embedder>> = if cli.no_vectors {
        tracing::info!("Vectors disabled (--no-vectors); running Tantivy BM25 only");
        None
    } else {
        #[cfg(feature = "vectors")]
        {
            let cache = cache_dir.clone();
            let emb = tokio::task::spawn_blocking(move || FastEmbedder::new(Some(cache)))
                .await
                .context("embedder init task panicked")??;
            Some(Arc::new(emb))
        }
        #[cfg(not(feature = "vectors"))]
        {
            let _ = cache_dir;
            tracing::info!("Built without 'vectors' feature; running Tantivy BM25");
            None
        }
    };

    let index = Arc::new(KnowledgeIndex::open(docs_dir, index_dir, embedder).await?);

    match cli.command {
        Command::Index => {
            let stats = index.reindex().await?;
            println!("{}", serde_json::to_string_pretty(&stats)?);
        }
        Command::Search {
            query,
            mode,
            category,
            flink_version,
            status,
            limit,
        } => {
            index.ensure_indexed().await?;
            let filter = SearchFilter {
                category,
                flink_version,
                status,
                limit,
            };
            let hits = index.search(&query, mode.into(), &filter).await?;
            println!("{}", serde_json::to_string_pretty(&hits)?);
        }
        Command::SearchCommits {
            query,
            repo,
            module,
            cluster,
            severity,
            compare_target,
            compare_status,
            is_bug,
            jira,
            limit,
        } => {
            index.ensure_indexed().await?;
            let filter = CommitSearchFilter {
                query,
                repo,
                module,
                cluster,
                severity,
                compare_target,
                compare_status,
                is_bug,
                jira,
                limit,
            };
            let rows = index.search_commits(&filter).await?;
            println!("{}", serde_json::to_string_pretty(&rows)?);
        }
        Command::SearchTests {
            query,
            repo,
            module,
            cluster,
            portability,
            test_class,
            jira,
            limit,
        } => {
            index.ensure_indexed().await?;
            let filter = TestSearchFilter {
                query,
                repo,
                module,
                cluster,
                portability,
                test_class,
                jira,
                limit,
            };
            let rows = index.search_tests(&filter).await?;
            println!("{}", serde_json::to_string_pretty(&rows)?);
        }
        Command::Serve {
            stdio: _,
            http,
            allow_write,
            auth_token,
        } => {
            if let Some(stats) = index.ensure_indexed().await? {
                tracing::info!(
                    documents = stats.documents,
                    chunks = stats.chunks,
                    vectors = stats.vectors_indexed,
                    "Built initial search index"
                );
            }

            if let Some(addr) = http {
                let idx = Arc::clone(&index);
                let mcp_service = StreamableHttpService::new(
                    move || Ok(FlinkKnowledgeServer::new(Arc::clone(&idx), allow_write)),
                    Arc::new(LocalSessionManager::default()),
                    StreamableHttpServerConfig::default(),
                );

                let auth_state = auth_token
                    .map(|t| t.trim().to_string())
                    .filter(|t| !t.is_empty())
                    .map(Arc::new);
                let protected_mcp = Router::new()
                    .nest_service("/mcp", mcp_service)
                    .layer(middleware::from_fn_with_state(auth_state, bearer_auth));

                let app = Router::new()
                    .route("/health", get(|| async { "ok" }))
                    .merge(protected_mcp);

                let listener = tokio::net::TcpListener::bind(addr)
                    .await
                    .with_context(|| format!("failed to bind {addr}"))?;
                tracing::info!("Serving MCP over Streamable HTTP at http://{addr}/mcp");
                axum::serve(listener, app).await?;
            } else {
                tracing::info!("Serving MCP over stdio (allow_write={allow_write})");
                let server = FlinkKnowledgeServer::new(index, allow_write);
                let running = server.serve(rmcp::transport::stdio()).await?;
                running.waiting().await?;
            }
        }
    }

    Ok(())
}
