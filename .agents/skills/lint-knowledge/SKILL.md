---
name: lint-knowledge
description: Audit docs/ for missing frontmatter, stale Flink version tags, broken links, SUMMARY.md/INDEX.md drift, and conflicting claims across notes.
---

# Lint Knowledge Base Workflow

1. **Frontmatter audit:** Verify every file in `docs/topics/`, `docs/sources/`, and `docs/experiments/` has `title`, `category`, `flink_versions`, `status`, and `last_verified`.
2. **Navigation sync:** Confirm every Markdown file under `docs/` (except templates if excluded) appears in both `docs/INDEX.md` and `docs/SUMMARY.md`, and no broken relative links exist.
3. **Epistemic audit:** List any `status: draft` notes lacking primary citations (FLIP URL, Flink Java class, or experiment log) and flag conflicting Flink 1.20 vs. 2.0 claims across files.
4. **Report concisely** with exact file links and propose targeted fixes.
