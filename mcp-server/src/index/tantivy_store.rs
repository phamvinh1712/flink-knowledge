use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use tantivy::collector::TopDocs;
use tantivy::query::QueryParser;
use tantivy::schema::{Field, STORED, STRING, Schema, TEXT, Value};
use tantivy::{Index, IndexWriter, ReloadPolicy, TantivyDocument};

use crate::index::{ChunkCandidate, SearchFilter, matches_filters};
use crate::parser::Chunk;

struct Fields {
    chunk_id: Field,
    doc_path: Field,
    title: Field,
    heading_path: Field,
    category: Field,
    flink_versions: Field,
    status: Field,
    tags: Field,
    content: Field,
}

pub struct TantivyStore {
    dir: PathBuf,
    schema: Schema,
    fields: Fields,
    index: Option<Index>,
}

impl TantivyStore {
    pub fn open_or_create(dir: PathBuf) -> Result<Self> {
        let mut builder = Schema::builder();
        let fields = Fields {
            chunk_id: builder.add_text_field("chunk_id", STRING | STORED),
            doc_path: builder.add_text_field("doc_path", STRING | STORED),
            title: builder.add_text_field("title", TEXT | STORED),
            heading_path: builder.add_text_field("heading_path", TEXT | STORED),
            category: builder.add_text_field("category", STRING | STORED),
            flink_versions: builder.add_text_field("flink_versions", TEXT | STORED),
            status: builder.add_text_field("status", STRING | STORED),
            tags: builder.add_text_field("tags", TEXT | STORED),
            content: builder.add_text_field("content", TEXT | STORED),
        };
        let schema = builder.build();

        let index = if dir.join("meta.json").exists() {
            Some(
                Index::open_in_dir(&dir)
                    .with_context(|| format!("failed to open Tantivy index at {}", dir.display()))?,
            )
        } else {
            None
        };

        Ok(Self {
            dir,
            schema,
            fields,
            index,
        })
    }

    pub fn is_ready(&self) -> bool {
        self.index.is_some()
    }

    pub fn rebuild(&mut self, chunks: &[Chunk]) -> Result<usize> {
        if self.dir.exists() {
            fs::remove_dir_all(&self.dir)
                .with_context(|| format!("failed to clear {}", self.dir.display()))?;
        }
        fs::create_dir_all(&self.dir)
            .with_context(|| format!("failed to create {}", self.dir.display()))?;

        let index = Index::create_in_dir(&self.dir, self.schema.clone())
            .with_context(|| format!("failed to create Tantivy index at {}", self.dir.display()))?;
        let mut writer: IndexWriter = index.writer(50_000_000)?;

        for chunk in chunks {
            let mut doc = TantivyDocument::default();
            doc.add_text(self.fields.chunk_id, &chunk.id);
            doc.add_text(self.fields.doc_path, &chunk.doc_path);
            doc.add_text(self.fields.title, &chunk.title);
            doc.add_text(self.fields.heading_path, &chunk.heading_path);
            doc.add_text(self.fields.category, &chunk.category);
            doc.add_text(self.fields.flink_versions, chunk.flink_versions.join(", "));
            doc.add_text(self.fields.status, &chunk.status);
            doc.add_text(self.fields.tags, chunk.tags.join(" "));
            doc.add_text(self.fields.content, &chunk.content);
            writer.add_document(doc)?;
        }

        writer.commit()?;
        self.index = Some(index);
        Ok(chunks.len())
    }

    pub fn search(&self, query: &str, filter: &SearchFilter, fetch_limit: usize) -> Result<Vec<ChunkCandidate>> {
        let Some(index) = &self.index else {
            return Ok(Vec::new());
        };

        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::OnCommitWithDelay)
            .try_into()?;
        let searcher = reader.searcher();

        let mut parser = QueryParser::for_index(
            index,
            vec![
                self.fields.title,
                self.fields.heading_path,
                self.fields.tags,
                self.fields.content,
                self.fields.doc_path,
            ],
        );
        parser.set_field_boost(self.fields.title, 3.0);
        parser.set_field_boost(self.fields.heading_path, 2.0);
        parser.set_field_boost(self.fields.tags, 2.0);
        parser.set_field_boost(self.fields.doc_path, 1.5);

        let (parsed_query, _errs) = parser.parse_query_lenient(query);
        let top_docs =
            searcher.search(&parsed_query, &TopDocs::with_limit(fetch_limit).order_by_score())?;

        let mut results = Vec::new();
        for (score, doc_addr) in top_docs {
            let retrieved: TantivyDocument = searcher.doc(doc_addr)?;
            let get_str = |field: Field| -> String {
                retrieved
                    .get_first(field)
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string()
            };

            let flink_versions: Vec<String> = get_str(self.fields.flink_versions)
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();

            let candidate = ChunkCandidate {
                chunk_id: get_str(self.fields.chunk_id),
                doc_path: get_str(self.fields.doc_path),
                title: get_str(self.fields.title),
                heading_path: get_str(self.fields.heading_path),
                category: get_str(self.fields.category),
                flink_versions,
                status: get_str(self.fields.status),
                content: get_str(self.fields.content),
                raw_score: score,
            };

            if matches_filters(&candidate, filter) {
                results.push(candidate);
            }
        }

        Ok(results)
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }
}
