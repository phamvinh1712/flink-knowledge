# Apache Flink Research Knowledge Base

Shared, open-source, Rust-based long-term memory for Apache Flink research (targeting **Flink 1.20** and **2.0+**):

- **Human source of truth:** Git-versioned Markdown in `docs/` + **`mdBook`** static site (auto-deployed via `.github/workflows/pages.yml`).
- **LLM memory & search:** Single-binary Rust MCP server (`mcp-server/`) using **`rmcp`**, **`Tantivy`** (BM25 lexical search), **`LanceDB`** (embedded vectors), and **`fastembed-rs`** (offline local ONNX embeddings) fused via Reciprocal Rank Fusion (RRF).

## Quickstart

### 1. Build the Rust MCP Server
```bash
cargo build --release --manifest-path mcp-server/Cargo.toml
```

### 2. Index & Test Search from CLI
```bash
# Hybrid index (Tantivy + LanceDB + local fastembed ONNX; downloads ~33 MB model once)
./mcp-server/target/release/flink-knowledge-mcp index

# Instant offline Tantivy-only mode (no model download)
./mcp-server/target/release/flink-knowledge-mcp --no-vectors index

# Query from CLI
./mcp-server/target/release/flink-knowledge-mcp search "ForSt disaggregated state" --flink-version 2.0
```

### 3. Connect an MCP Client (Local `stdio`)
```json
{
  "mcpServers": {
    "flink-knowledge": {
      "command": "/ABSOLUTE/PATH/TO/flink-knowledge/mcp-server/target/release/flink-knowledge-mcp",
      "args": [
        "--docs-dir", "/ABSOLUTE/PATH/TO/flink-knowledge/docs",
        "serve", "--stdio"
      ]
    }
  }
}
```
*(Add `"--no-vectors"` before `"serve"` for keyword-only mode, or `"--allow-write"` after `"serve"` to enable `write_note` and `append_log`.)*

### 4. Share Over HTTP for a Team (Streamable HTTP)
```bash
FLINK_MCP_AUTH_TOKEN="your-shared-secret" \
  ./mcp-server/target/release/flink-knowledge-mcp serve --http 0.0.0.0:8080
```
- MCP endpoint: `http://<host>:8080/mcp` (pass `Authorization: Bearer <token>`)
- Health check: `http://<host>:8080/health`

### 5. Render Human Docs with `mdBook`
```bash
cargo install mdbook   # or: brew install mdbook
mdbook serve --open
```

## MCP Tools Exposed
- `search_knowledge` — Hybrid (Tantivy + LanceDB RRF), keyword, or semantic search with `category`, `flink_version`, and `status` filters.
- `get_document` — Read full Markdown content by relative path.
- `list_documents` — List notes with YAML metadata.
- `get_open_questions` — Read `docs/OPEN_QUESTIONS.md`.
- `reindex` — Rebuild indexes from `docs/`.
- `write_note` / `append_log` — Opt-in write tools (require `--allow-write`).
