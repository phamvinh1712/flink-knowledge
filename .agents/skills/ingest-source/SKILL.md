---
name: ingest-source
description: Ingest a FLIP, paper, blog post, or Flink source code file into docs/sources/, synthesize findings into docs/topics/, flag contradictions, and update INDEX.md and SUMMARY.md.
---

# Ingest Source Workflow

1. **Create an immutable source summary** under `docs/sources/<slug>.md` with YAML frontmatter (`title`, `category: source`, `flink_versions`, `status`, `last_verified`, `sources`, `related`, `tags`).
2. **Check existing topic notes** via `docs/INDEX.md` (or MCP `search_knowledge`).
3. **Merge verified findings** into the relevant `docs/topics/<topic>.md` note (or create a new topic note using `docs/topics/_template.md`).
4. **Flag contradictions explicitly:** If the new source conflicts with existing notes or differs across Flink versions, record it in both the topic note and `docs/OPEN_QUESTIONS.md`.
5. **Update navigation:** Add any new files to `docs/INDEX.md` and `docs/SUMMARY.md`.
6. **Re-index MCP** if the index exists: run `cargo run --release --manifest-path mcp-server/Cargo.toml -- index` (or invoke the MCP `reindex` tool).
