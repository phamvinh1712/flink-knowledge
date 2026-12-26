# Apache Flink Research Memory Rules

This repository is a shared, version-controlled Apache Flink research knowledge base (targeting **Flink 1.20** and **Flink 2.0+**) rendered with `mdBook` and indexed by the Rust MCP server in `mcp-server/`.

## 1. Progressive Disclosure (Read Order)

Before doing new research or answering from memory:
1. Read `docs/INDEX.md` (1-line map of all notes) and `docs/OPEN_QUESTIONS.md`.
2. Open only the 2–4 specific files in `docs/topics/`, `docs/sources/`, or `docs/experiments/` relevant to the question—or query via the `flink-knowledge` MCP server.

## 2. Epistemic Standards (Flink-Specific)

* **Version-stamp everything:** Always specify `flink_versions` in YAML frontmatter (e.g. `["1.20", "2.0"]`). Never blend behaviors across Flink releases without noting the exact release boundary.
* **Cite primary evidence:** Link FLIP numbers, official docs, benchmark configs, or exact Apache Flink Java class/method paths (`org.apache.flink...`).
* **Separate fact from hypothesis:** Mark unverified claims with `status: draft` and record open questions in `docs/OPEN_QUESTIONS.md`. Upgrade to `status: verified` only after checking Flink source code, FLIP specs, or reproducible experiments.
* **Surface contradictions explicitly:** When new evidence conflicts with an existing note, do not silently overwrite it—record the conflict and version difference clearly.

## 3. Repository Structure

* `docs/topics/` — Canonical, evolving concept notes (one subsystem/mechanism per file).
* `docs/sources/` — Immutable summaries of FLIPs, papers, blogs, and source code reads.
* `docs/experiments/` — Reproducible Flink configs, mini-jobs, and benchmark results.
* `docs/log/` — Append-only chronological session journal (`YYYY-MM-DD.md`).
* `docs/SUMMARY.md` — `mdBook` table of contents (keep updated when adding files).
* `docs/INDEX.md` — 1-line LLM navigation index (keep updated when adding/renaming files).

## 4. Maintenance Workflows

Use the workspace skills in `.agents/skills/`:
* `ingest-source` — Capture a FLIP, paper, or code read into `docs/sources/` and merge takeaways into `docs/topics/`.
* `distill-session` — End-of-session distillation into `docs/topics/`, `docs/OPEN_QUESTIONS.md`, and `docs/log/`.
* `lint-knowledge` — Audit notes for stale versions, missing citations, broken links, and contradictions.
