# Apache Flink Research Knowledge Base

Shared, open-source, Rust-based long-term memory for Apache Flink research (targeting **Flink 1.20** and **2.0–2.4+**):

- **Human source of truth:** Git-versioned Markdown in `docs/` + **`mdBook`** static site (https://phamvinh1712.github.io/flink-knowledge/).
- **LLM memory & search:** Single-binary Rust MCP server (`mcp-server/`) using **`rmcp`** + **`Tantivy`** BM25 by default (~10 MB RAM, fast builds), with optional **`LanceDB` + `fastembed`** hybrid vectors behind `--features vectors`.

## Run in Docker (Recommended for Sharing)

```bash
# Build and start Streamable HTTP MCP server on http://127.0.0.1:8080/mcp (capped at 256 MB RAM)
docker compose up -d --build

# Health check
curl http://127.0.0.1:8080/health
```

Optional Bearer auth for remote teams:
```bash
FLINK_MCP_AUTH_TOKEN="your-shared-secret" docker compose up -d
```

Connect an MCP client over Streamable HTTP:
```json
{
  "mcpServers": {
    "flink-knowledge": {
      "url": "http://127.0.0.1:8080/mcp"
    }
  }
}
```

## Run Locally (Native Rust Binary)

```bash
# Fast Tantivy-only build (default)
cargo build --release --manifest-path mcp-server/Cargo.toml

# Optional: build with LanceDB + fastembed hybrid vectors
cargo build --release --manifest-path mcp-server/Cargo.toml --features vectors

# Index & search from CLI
./mcp-server/target/release/flink-knowledge-mcp index
./mcp-server/target/release/flink-knowledge-mcp search "ForSt savepoint" --status verified --limit 3
```

Local `stdio` MCP config (`~/.gemini/config/mcp_config.json`):
```json
{
  "mcpServers": {
    "flink-knowledge": {
      "command": "/ABSOLUTE/PATH/TO/flink-knowledge/mcp-server/target/release/flink-knowledge-mcp",
      "args": [
        "--no-vectors",
        "--docs-dir", "/ABSOLUTE/PATH/TO/flink-knowledge/docs",
        "serve", "--stdio"
      ]
    }
  }
}
```

## Render Human Docs Locally (`mdBook`)
```bash
cargo install mdbook   # or: brew install mdbook
mdbook serve --open
```

## MCP Tools Exposed
- `search_knowledge` — BM25 (or hybrid RRF when built with `--features vectors`) search with `category`, `flink_version`, and `status` filters.
- `get_document` — Read full Markdown content by relative path.
- `list_documents` — List notes with YAML metadata.
- `get_open_questions` — Read `docs/OPEN_QUESTIONS.md`.
- `reindex` — Rebuild search index from `docs/`.
- `write_note` / `append_log` — Opt-in write tools (require `--allow-write`).
