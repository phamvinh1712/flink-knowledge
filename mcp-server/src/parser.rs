use std::fs;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use walkdir::WalkDir;

const MAX_CHUNK_CHARS: usize = 1_600;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DocumentMeta {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub flink_versions: Vec<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub confidence: Option<String>,
    #[serde(default)]
    pub last_verified: Option<String>,
    #[serde(default)]
    pub sources: Vec<String>,
    #[serde(default)]
    pub related: Vec<String>,
    #[serde(default)]
    pub tags: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ParsedDocument {
    pub path: String,
    pub meta: DocumentMeta,
    pub title: String,
    pub category: String,
    pub body: String,
    pub raw: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct Chunk {
    pub id: String,
    pub doc_path: String,
    pub title: String,
    pub heading_path: String,
    pub category: String,
    pub flink_versions: Vec<String>,
    pub status: String,
    pub tags: Vec<String>,
    pub content: String,
}

/// Safely resolve a relative document path under `docs_dir`, rejecting path traversal.
pub fn resolve_doc_path(docs_dir: &Path, rel_path: &str) -> Result<PathBuf> {
    let cleaned = rel_path.trim().trim_start_matches('/');
    if cleaned.is_empty() {
        bail!("document path must not be empty");
    }

    let candidate = Path::new(cleaned);
    for comp in candidate.components() {
        match comp {
            Component::Normal(_) => {}
            _ => bail!("invalid document path '{rel_path}': traversal or root segments not allowed"),
        }
    }

    Ok(docs_dir.join(candidate))
}

/// Split optional YAML frontmatter (`--- ... ---`) from the Markdown body.
pub fn split_frontmatter(raw: &str) -> (DocumentMeta, String) {
    let normalized = raw.replace("\r\n", "\n");
    if let Some(rest) = normalized.strip_prefix("---\n")
        && let Some(end_idx) = rest.find("\n---\n")
    {
        let yaml_str = &rest[..end_idx];
        let body = rest[end_idx + 5..].trim_start_matches('\n').to_string();
        let meta = serde_yaml::from_str::<DocumentMeta>(yaml_str).unwrap_or_default();
        return (meta, body);
    }

    (DocumentMeta::default(), normalized)
}

fn infer_category(rel_path: &str, meta: &DocumentMeta) -> String {
    if let Some(cat) = &meta.category
        && !cat.trim().is_empty()
    {
        return cat.trim().to_lowercase();
    }

    match rel_path.split('/').next().unwrap_or("general") {
        "topics" => "topic".to_string(),
        "sources" => "source".to_string(),
        "experiments" => "experiment".to_string(),
        "log" => "log".to_string(),
        "INDEX.md" => "index".to_string(),
        "OPEN_QUESTIONS.md" => "tracker".to_string(),
        _ => "general".to_string(),
    }
}

fn infer_title(rel_path: &str, meta: &DocumentMeta, body: &str) -> String {
    if let Some(title) = &meta.title
        && !title.trim().is_empty()
    {
        return title.trim().to_string();
    }

    for line in body.lines() {
        if let Some(h1) = line.strip_prefix("# ") {
            let trimmed = h1.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }

    Path::new(rel_path)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(rel_path)
        .to_string()
}

pub fn parse_document(rel_path: &str, raw: String) -> ParsedDocument {
    let (meta, body) = split_frontmatter(&raw);
    let title = infer_title(rel_path, &meta, &body);
    let category = infer_category(rel_path, &meta);

    ParsedDocument {
        path: rel_path.to_string(),
        meta,
        title,
        category,
        body,
        raw,
    }
}

/// Load all Markdown documents under `docs_dir` (skipping `SUMMARY.md` and `_template.md`).
pub fn load_documents(docs_dir: &Path) -> Result<Vec<ParsedDocument>> {
    if !docs_dir.exists() {
        bail!("docs directory does not exist: {}", docs_dir.display());
    }

    let mut docs = Vec::new();
    for entry in WalkDir::new(docs_dir).sort_by_file_name() {
        let entry = entry?;
        if !entry.file_type().is_file() {
            continue;
        }
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("md") {
            continue;
        }
        let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if file_name == "SUMMARY.md" || file_name.starts_with('_') {
            continue;
        }

        let rel = path
            .strip_prefix(docs_dir)
            .with_context(|| format!("failed to relativize {}", path.display()))?;
        let rel_str = rel
            .components()
            .map(|c| c.as_os_str().to_string_lossy().to_string())
            .collect::<Vec<_>>()
            .join("/");

        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        docs.push(parse_document(&rel_str, raw));
    }

    Ok(docs)
}

/// Split a parsed document into heading-aware chunks suitable for both BM25 and embeddings.
pub fn chunk_document(doc: &ParsedDocument) -> Vec<Chunk> {
    let status = doc
        .meta
        .status
        .clone()
        .unwrap_or_else(|| "draft".to_string());

    let mut sections: Vec<(String, String)> = Vec::new();
    let mut heading_stack: Vec<(usize, String)> = Vec::new();
    let mut current_lines: Vec<String> = Vec::new();
    let mut in_code_fence = false;

    let flush_section = |heading_stack: &[(usize, String)],
                         lines: &mut Vec<String>,
                         out: &mut Vec<(String, String)>| {
        let text = lines.join("\n").trim().to_string();
        lines.clear();
        if !text.is_empty() {
            let breadcrumb = if heading_stack.is_empty() {
                doc.title.clone()
            } else {
                heading_stack
                    .iter()
                    .map(|(_, h)| h.as_str())
                    .collect::<Vec<_>>()
                    .join(" > ")
            };
            out.push((breadcrumb, text));
        }
    };

    for line in doc.body.lines() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("```") {
            in_code_fence = !in_code_fence;
            current_lines.push(line.to_string());
            continue;
        }

        if !in_code_fence && let Some((level, heading)) = parse_heading(trimmed) {
            flush_section(&heading_stack, &mut current_lines, &mut sections);
            while heading_stack
                .last()
                .is_some_and(|(prev_level, _)| *prev_level >= level)
            {
                heading_stack.pop();
            }
            heading_stack.push((level, heading.to_string()));
            current_lines.push(line.to_string());
            continue;
        }

        current_lines.push(line.to_string());
    }
    flush_section(&heading_stack, &mut current_lines, &mut sections);

    if sections.is_empty() && !doc.body.trim().is_empty() {
        sections.push((doc.title.clone(), doc.body.trim().to_string()));
    }

    let mut chunks = Vec::new();
    let mut idx = 0usize;
    for (heading_path, text) in sections {
        for piece in split_large_text(&text, MAX_CHUNK_CHARS) {
            chunks.push(Chunk {
                id: format!("{}#{}", doc.path, idx),
                doc_path: doc.path.clone(),
                title: doc.title.clone(),
                heading_path: heading_path.clone(),
                category: doc.category.clone(),
                flink_versions: doc.meta.flink_versions.clone(),
                status: status.clone(),
                tags: doc.meta.tags.clone(),
                content: piece,
            });
            idx += 1;
        }
    }

    chunks
}

fn parse_heading(line: &str) -> Option<(usize, &str)> {
    let hashes = line.bytes().take_while(|&b| b == b'#').count();
    if !(1..=4).contains(&hashes) {
        return None;
    }
    let rest = &line[hashes..];
    if !rest.starts_with(' ') {
        return None;
    }
    let title = rest.trim();
    if title.is_empty() {
        None
    } else {
        Some((hashes, title))
    }
}

fn split_large_text(text: &str, max_chars: usize) -> Vec<String> {
    if text.len() <= max_chars {
        return vec![text.to_string()];
    }

    let mut pieces = Vec::new();
    let mut buf = String::new();

    for paragraph in text.split("\n\n") {
        if !buf.is_empty() && buf.len() + paragraph.len() + 2 > max_chars {
            pieces.push(buf.trim().to_string());
            buf.clear();
        }
        if !buf.is_empty() {
            buf.push_str("\n\n");
        }
        buf.push_str(paragraph);
    }

    if !buf.trim().is_empty() {
        pieces.push(buf.trim().to_string());
    }

    pieces
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_frontmatter_and_chunks_by_headings() {
        let md = r#"---
title: ForSt State Backend
category: topic
flink_versions: ["2.0"]
status: verified
tags: [forst, state]
---

# ForSt State Backend

Intro paragraph.

## Async Execution

Uses StateFuture for non-blocking IO.

### Batching

Groups concurrent requests.
"#;
        let doc = parse_document("topics/forst.md", md.to_string());
        assert_eq!(doc.title, "ForSt State Backend");
        assert_eq!(doc.category, "topic");
        assert_eq!(doc.meta.flink_versions, vec!["2.0"]);

        let chunks = chunk_document(&doc);
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].heading_path, "ForSt State Backend");
        assert_eq!(
            chunks[1].heading_path,
            "ForSt State Backend > Async Execution"
        );
        assert_eq!(
            chunks[2].heading_path,
            "ForSt State Backend > Async Execution > Batching"
        );
    }

    #[test]
    fn rejects_path_traversal() {
        let root = Path::new("/tmp/docs");
        assert!(resolve_doc_path(root, "../secret.md").is_err());
        assert!(resolve_doc_path(root, "topics/../../etc/passwd").is_err());
        assert!(resolve_doc_path(root, "topics/forst.md").is_ok());
    }
}
