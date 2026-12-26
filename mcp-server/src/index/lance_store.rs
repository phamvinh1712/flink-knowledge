use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use futures::TryStreamExt;
use lancedb::arrow::arrow_array::types::Float32Type;
use lancedb::arrow::arrow_array::{
    Array, FixedSizeListArray, Float32Array, RecordBatch, StringArray,
};
use lancedb::arrow::arrow_schema::{DataType, Field, Schema};
use lancedb::connection::Connection;
use lancedb::query::{ExecutableQuery, QueryBase};

use crate::index::{ChunkCandidate, SearchFilter, matches_filters};
use crate::parser::Chunk;

const TABLE_NAME: &str = "chunks";

pub struct LanceStore {
    dir: PathBuf,
    conn: Connection,
}

impl LanceStore {
    pub async fn open_or_create(dir: PathBuf) -> Result<Self> {
        fs::create_dir_all(&dir)
            .with_context(|| format!("failed to create LanceDB dir {}", dir.display()))?;
        let uri = dir.to_string_lossy().to_string();
        let conn = lancedb::connect(&uri)
            .execute()
            .await
            .with_context(|| format!("failed to connect LanceDB at {uri}"))?;
        Ok(Self { dir, conn })
    }

    pub async fn is_ready(&self) -> bool {
        self.conn
            .table_names()
            .execute()
            .await
            .map(|names| names.iter().any(|n| n == TABLE_NAME))
            .unwrap_or(false)
    }

    pub async fn rebuild(&self, chunks: &[Chunk], vectors: &[Vec<f32>], dim: usize) -> Result<usize> {
        let existing = self.conn.table_names().execute().await?;
        if existing.iter().any(|n| n == TABLE_NAME) {
            self.conn.drop_table(TABLE_NAME, &[]).await?;
        }

        if chunks.is_empty() {
            return Ok(0);
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("chunk_id", DataType::Utf8, false),
            Field::new("doc_path", DataType::Utf8, false),
            Field::new("title", DataType::Utf8, false),
            Field::new("heading_path", DataType::Utf8, false),
            Field::new("category", DataType::Utf8, false),
            Field::new("flink_versions", DataType::Utf8, false),
            Field::new("status", DataType::Utf8, false),
            Field::new("content", DataType::Utf8, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(Field::new("item", DataType::Float32, true)),
                    dim as i32,
                ),
                true,
            ),
        ]));

        let chunk_ids = StringArray::from_iter_values(chunks.iter().map(|c| c.id.as_str()));
        let doc_paths = StringArray::from_iter_values(chunks.iter().map(|c| c.doc_path.as_str()));
        let titles = StringArray::from_iter_values(chunks.iter().map(|c| c.title.as_str()));
        let headings =
            StringArray::from_iter_values(chunks.iter().map(|c| c.heading_path.as_str()));
        let categories = StringArray::from_iter_values(chunks.iter().map(|c| c.category.as_str()));
        let version_strings: Vec<String> = chunks
            .iter()
            .map(|c| c.flink_versions.join(", "))
            .collect();
        let flink_versions =
            StringArray::from_iter_values(version_strings.iter().map(|s| s.as_str()));
        let statuses = StringArray::from_iter_values(chunks.iter().map(|c| c.status.as_str()));
        let contents = StringArray::from_iter_values(chunks.iter().map(|c| c.content.as_str()));

        let vector_array = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            vectors
                .iter()
                .map(|v| Some(v.iter().map(|&x| Some(x)).collect::<Vec<_>>())),
            dim as i32,
        );

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(chunk_ids),
                Arc::new(doc_paths),
                Arc::new(titles),
                Arc::new(headings),
                Arc::new(categories),
                Arc::new(flink_versions),
                Arc::new(statuses),
                Arc::new(contents),
                Arc::new(vector_array),
            ],
        )?;

        self.conn
            .create_table(TABLE_NAME, batch)
            .execute()
            .await
            .context("failed to create LanceDB chunks table")?;

        Ok(chunks.len())
    }

    pub async fn search(
        &self,
        query_vec: &[f32],
        filter: &SearchFilter,
        fetch_limit: usize,
    ) -> Result<Vec<ChunkCandidate>> {
        if !self.is_ready().await {
            return Ok(Vec::new());
        }

        let table = self.conn.open_table(TABLE_NAME).execute().await?;
        let batches: Vec<RecordBatch> = table
            .query()
            .nearest_to(query_vec)?
            .limit(fetch_limit)
            .execute()
            .await?
            .try_collect()
            .await?;

        let mut results = Vec::new();
        for batch in batches {
            let chunk_ids = downcast_str(&batch, "chunk_id")?;
            let doc_paths = downcast_str(&batch, "doc_path")?;
            let titles = downcast_str(&batch, "title")?;
            let headings = downcast_str(&batch, "heading_path")?;
            let categories = downcast_str(&batch, "category")?;
            let versions = downcast_str(&batch, "flink_versions")?;
            let statuses = downcast_str(&batch, "status")?;
            let contents = downcast_str(&batch, "content")?;
            let distances = batch
                .column_by_name("_distance")
                .and_then(|c| c.as_any().downcast_ref::<Float32Array>());

            for row in 0..batch.num_rows() {
                let dist = distances
                    .map(|d| if d.is_null(row) { 1.0 } else { d.value(row) })
                    .unwrap_or(1.0);
                // Convert distance to a monotonic similarity score in (0, 1].
                let score = 1.0 / (1.0 + dist.max(0.0));

                let flink_versions = versions
                    .value(row)
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();

                let candidate = ChunkCandidate {
                    chunk_id: chunk_ids.value(row).to_string(),
                    doc_path: doc_paths.value(row).to_string(),
                    title: titles.value(row).to_string(),
                    heading_path: headings.value(row).to_string(),
                    category: categories.value(row).to_string(),
                    flink_versions,
                    status: statuses.value(row).to_string(),
                    content: contents.value(row).to_string(),
                    raw_score: score,
                };

                if matches_filters(&candidate, filter) {
                    results.push(candidate);
                }
            }
        }

        Ok(results)
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

fn downcast_str<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    batch
        .column_by_name(name)
        .with_context(|| format!("missing LanceDB column '{name}'"))?
        .as_any()
        .downcast_ref::<StringArray>()
        .with_context(|| format!("LanceDB column '{name}' is not Utf8"))
}
