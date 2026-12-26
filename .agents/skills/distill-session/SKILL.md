---
name: distill-session
description: Distill key findings, verified facts, open questions, and rejected dead ends from the current research session into docs/topics/, docs/OPEN_QUESTIONS.md, and docs/log/.
---

# Distill Session Workflow

1. **Extract durable takeaways** from the conversation (ignore ephemeral debugging chatter; keep architecture insights, Flink config behavior, code citations, and dead ends).
2. **Update `docs/topics/`:** Merge durable findings into existing topic notes or create new ones with complete YAML frontmatter (`flink_versions`, `status`, `sources`).
3. **Update `docs/OPEN_QUESTIONS.md`:** Check off resolved questions (link the proof) and add newly uncovered unknowns or version contradictions.
4. **Append to `docs/log/YYYY-MM-DD.md`:** Record a short dated entry summarizing what was investigated, decisions made, and dead ends ruled out.
5. **Sync `docs/INDEX.md` and `docs/SUMMARY.md`** if any files were added or renamed.
6. **Re-index MCP** so future sessions immediately retrieve the updated notes.
