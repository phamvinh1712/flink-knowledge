use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use walkdir::WalkDir;

#[cfg(feature = "lancedb-store")]
use {
    futures::TryStreamExt,
    lancedb::arrow::arrow_array::{RecordBatch, StringArray, UInt32Array},
    lancedb::arrow::arrow_schema::{DataType, Field, Schema},
    lancedb::connection::Connection,
    lancedb::query::{ExecutableQuery, QueryBase},
    std::sync::Arc,
};

#[cfg(feature = "lancedb-store")]
const TESTS_TABLE: &str = "tests";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClassifiedTest {
    pub test_id: String,
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub module: String,
    pub test_file: String,
    pub test_class: String,
    pub method_name: String,
    #[serde(default)]
    pub line_start: usize,
    #[serde(default)]
    pub line_end: usize,
    pub primary_cluster: String,
    #[serde(default)]
    pub labels: Vec<String>,
    pub portability: String,
    pub invariant_tested: String,
    pub failure_prevented: String,
    #[serde(default)]
    pub related_jira: String,
    pub evidence_quote: String,
    pub confidence: String,
    #[serde(default)]
    pub source_file: String,
}

#[derive(Debug, Clone, Default)]
pub struct TestSearchFilter {
    pub query: Option<String>,
    pub repo: Option<String>,
    pub module: Option<String>,
    pub cluster: Option<String>,
    pub portability: Option<String>,
    pub test_class: Option<String>,
    pub jira: Option<String>,
    pub limit: usize,
}

pub fn load_classified_tests(docs_dir: &Path) -> Result<Vec<ClassifiedTest>> {
    let mut paths: Vec<PathBuf> = WalkDir::new(docs_dir)
        .into_iter()
        .filter_map(Result::ok)
        .filter(|e| {
            e.file_type().is_file() && e.file_name().to_str() == Some("classified_tests.jsonl")
        })
        .map(|e| e.into_path())
        .collect();
    paths.sort();

    let mut seen: HashMap<(String, String, String), usize> = HashMap::new();
    let mut tests = Vec::new();
    for path in paths {
        let rel = path
            .strip_prefix(docs_dir)
            .unwrap_or(&path)
            .to_string_lossy()
            .to_string();
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        for (idx, line) in raw.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let mut row: ClassifiedTest = serde_json::from_str(line)
                .with_context(|| format!("invalid JSONL at {}:{}", path.display(), idx + 1))?;
            row.source_file = rel.clone();
            let key = (row.repo.clone(), row.module.clone(), row.test_id.clone());
            if let Some(&pos) = seen.get(&key) {
                tests[pos] = row;
            } else {
                seen.insert(key, tests.len());
                tests.push(row);
            }
        }
    }
    Ok(tests)
}

fn matches_test_filter(t: &ClassifiedTest, filter: &TestSearchFilter) -> bool {
    if let Some(repo) = &filter.repo
        && !t.repo.eq_ignore_ascii_case(repo.trim())
    {
        return false;
    }
    if let Some(module) = &filter.module
        && !t.module.eq_ignore_ascii_case(module.trim())
    {
        return false;
    }
    if let Some(cl) = &filter.cluster
        && !t.primary_cluster.eq_ignore_ascii_case(cl.trim())
    {
        return false;
    }
    if let Some(port) = &filter.portability
        && !t.portability.eq_ignore_ascii_case(port.trim())
    {
        return false;
    }
    if let Some(cls) = &filter.test_class
        && !t.test_class.eq_ignore_ascii_case(cls.trim())
    {
        return false;
    }
    if let Some(jira) = &filter.jira
        && !t
            .related_jira
            .to_ascii_lowercase()
            .contains(&jira.trim().to_ascii_lowercase())
    {
        return false;
    }
    if let Some(q) = &filter.query {
        let needle = q.trim().to_lowercase();
        if !needle.is_empty() {
            let hay = format!(
                "{} {} {} {} {} {} {}",
                t.test_id,
                t.test_class,
                t.method_name,
                t.invariant_tested,
                t.failure_prevented,
                t.evidence_quote,
                t.labels.join(" ")
            )
            .to_lowercase();
            if !hay.contains(&needle) {
                return false;
            }
        }
    }
    true
}

#[cfg(feature = "lancedb-store")]
fn sql_escape(val: &str) -> String {
    val.trim().replace('\'', "''")
}

#[cfg(feature = "lancedb-store")]
fn build_sql_predicate(filter: &TestSearchFilter) -> Option<String> {
    let mut clauses = Vec::new();
    if let Some(repo) = &filter.repo
        && !repo.trim().is_empty()
    {
        clauses.push(format!("repo = '{}'", sql_escape(repo)));
    }
    if let Some(module) = &filter.module
        && !module.trim().is_empty()
    {
        clauses.push(format!("module = '{}'", sql_escape(module)));
    }
    if let Some(cl) = &filter.cluster
        && !cl.trim().is_empty()
    {
        clauses.push(format!("primary_cluster = '{}'", sql_escape(cl)));
    }
    if let Some(port) = &filter.portability
        && !port.trim().is_empty()
    {
        clauses.push(format!("portability = '{}'", sql_escape(port)));
    }
    if let Some(cls) = &filter.test_class
        && !cls.trim().is_empty()
    {
        clauses.push(format!("test_class = '{}'", sql_escape(cls)));
    }
    if clauses.is_empty() {
        None
    } else {
        Some(clauses.join(" AND "))
    }
}

pub struct TestsStore {
    docs_dir: PathBuf,
    #[cfg(feature = "lancedb-store")]
    conn: Connection,
}

impl TestsStore {
    pub async fn open_or_create(docs_dir: PathBuf, index_dir: &Path) -> Result<Self> {
        #[cfg(feature = "lancedb-store")]
        {
            let dir = index_dir.join("lancedb");
            fs::create_dir_all(&dir)
                .with_context(|| format!("failed to create LanceDB dir {}", dir.display()))?;
            let uri = dir.to_string_lossy().to_string();
            let conn = lancedb::connect(&uri)
                .execute()
                .await
                .with_context(|| format!("failed to connect LanceDB at {uri}"))?;
            Ok(Self { docs_dir, conn })
        }
        #[cfg(not(feature = "lancedb-store"))]
        {
            let _ = index_dir;
            Ok(Self { docs_dir })
        }
    }

    pub async fn is_ready(&self) -> bool {
        #[cfg(feature = "lancedb-store")]
        {
            self.conn
                .table_names()
                .execute()
                .await
                .map(|names| names.iter().any(|n| n == TESTS_TABLE))
                .unwrap_or(false)
        }
        #[cfg(not(feature = "lancedb-store"))]
        {
            true
        }
    }

    pub async fn rebuild(&self) -> Result<usize> {
        let tests = load_classified_tests(&self.docs_dir)?;
        #[cfg(feature = "lancedb-store")]
        {
            let existing = self.conn.table_names().execute().await?;
            if existing.iter().any(|n| n == TESTS_TABLE) {
                self.conn.drop_table(TESTS_TABLE, &[]).await?;
            }
            if tests.is_empty() {
                return Ok(0);
            }

            let schema = Arc::new(Schema::new(vec![
                Field::new("test_id", DataType::Utf8, false),
                Field::new("repo", DataType::Utf8, false),
                Field::new("module", DataType::Utf8, false),
                Field::new("test_file", DataType::Utf8, false),
                Field::new("test_class", DataType::Utf8, false),
                Field::new("method_name", DataType::Utf8, false),
                Field::new("line_start", DataType::UInt32, false),
                Field::new("line_end", DataType::UInt32, false),
                Field::new("primary_cluster", DataType::Utf8, false),
                Field::new("labels_csv", DataType::Utf8, false),
                Field::new("portability", DataType::Utf8, false),
                Field::new("invariant_tested", DataType::Utf8, false),
                Field::new("failure_prevented", DataType::Utf8, false),
                Field::new("related_jira", DataType::Utf8, false),
                Field::new("evidence_quote", DataType::Utf8, false),
                Field::new("confidence", DataType::Utf8, false),
                Field::new("source_file", DataType::Utf8, false),
            ]));

            let labels_joined: Vec<String> = tests.iter().map(|t| t.labels.join(", ")).collect();

            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from_iter_values(tests.iter().map(|t| t.test_id.as_str()))),
                    Arc::new(StringArray::from_iter_values(tests.iter().map(|t| t.repo.as_str()))),
                    Arc::new(StringArray::from_iter_values(tests.iter().map(|t| t.module.as_str()))),
                    Arc::new(StringArray::from_iter_values(tests.iter().map(|t| t.test_file.as_str()))),
                    Arc::new(StringArray::from_iter_values(tests.iter().map(|t| t.test_class.as_str()))),
                    Arc::new(StringArray::from_iter_values(tests.iter().map(|t| t.method_name.as_str()))),
                    Arc::new(UInt32Array::from_iter_values(tests.iter().map(|t| t.line_start as u32))),
                    Arc::new(UInt32Array::from_iter_values(tests.iter().map(|t| t.line_end as u32))),
                    Arc::new(StringArray::from_iter_values(tests.iter().map(|t| t.primary_cluster.as_str()))),
                    Arc::new(StringArray::from_iter_values(labels_joined.iter().map(|s| s.as_str()))),
                    Arc::new(StringArray::from_iter_values(tests.iter().map(|t| t.portability.as_str()))),
                    Arc::new(StringArray::from_iter_values(tests.iter().map(|t| t.invariant_tested.as_str()))),
                    Arc::new(StringArray::from_iter_values(tests.iter().map(|t| t.failure_prevented.as_str()))),
                    Arc::new(StringArray::from_iter_values(tests.iter().map(|t| t.related_jira.as_str()))),
                    Arc::new(StringArray::from_iter_values(tests.iter().map(|t| t.evidence_quote.as_str()))),
                    Arc::new(StringArray::from_iter_values(tests.iter().map(|t| t.confidence.as_str()))),
                    Arc::new(StringArray::from_iter_values(tests.iter().map(|t| t.source_file.as_str()))),
                ],
            )?;

            self.conn
                .create_table(TESTS_TABLE, batch)
                .execute()
                .await
                .context("failed to create LanceDB tests table")?;
        }
        Ok(tests.len())
    }

    pub async fn search(&self, filter: &TestSearchFilter) -> Result<Vec<ClassifiedTest>> {
        let limit = if filter.limit == 0 {
            25
        } else {
            filter.limit.min(300)
        };

        #[cfg(feature = "lancedb-store")]
        {
            if !self.is_ready().await {
                return Ok(Vec::new());
            }
            let table = self.conn.open_table(TESTS_TABLE).execute().await?;
            let mut q = table.query();
            if let Some(pred) = build_sql_predicate(filter) {
                q = q.only_if(pred);
            }
            let batches: Vec<RecordBatch> = q.execute().await?.try_collect().await?;
            let mut out = Vec::new();
            for batch in batches {
                let ids = downcast_str(&batch, "test_id")?;
                let repos = downcast_str(&batch, "repo")?;
                let modules = downcast_str(&batch, "module")?;
                let files = downcast_str(&batch, "test_file")?;
                let classes = downcast_str(&batch, "test_class")?;
                let methods = downcast_str(&batch, "method_name")?;
                let starts = downcast_u32(&batch, "line_start")?;
                let ends = downcast_u32(&batch, "line_end")?;
                let clusters = downcast_str(&batch, "primary_cluster")?;
                let labels_col = downcast_str(&batch, "labels_csv")?;
                let ports = downcast_str(&batch, "portability")?;
                let invs = downcast_str(&batch, "invariant_tested")?;
                let fails = downcast_str(&batch, "failure_prevented")?;
                let jiras = downcast_str(&batch, "related_jira")?;
                let quotes = downcast_str(&batch, "evidence_quote")?;
                let confs = downcast_str(&batch, "confidence")?;
                let sources = downcast_str(&batch, "source_file")?;

                for row in 0..batch.num_rows() {
                    let labels: Vec<String> = labels_col
                        .value(row)
                        .split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect();
                    let rec = ClassifiedTest {
                        test_id: ids.value(row).to_string(),
                        repo: repos.value(row).to_string(),
                        module: modules.value(row).to_string(),
                        test_file: files.value(row).to_string(),
                        test_class: classes.value(row).to_string(),
                        method_name: methods.value(row).to_string(),
                        line_start: starts.value(row) as usize,
                        line_end: ends.value(row) as usize,
                        primary_cluster: clusters.value(row).to_string(),
                        labels,
                        portability: ports.value(row).to_string(),
                        invariant_tested: invs.value(row).to_string(),
                        failure_prevented: fails.value(row).to_string(),
                        related_jira: jiras.value(row).to_string(),
                        evidence_quote: quotes.value(row).to_string(),
                        confidence: confs.value(row).to_string(),
                        source_file: sources.value(row).to_string(),
                    };
                    if matches_test_filter(&rec, filter) {
                        out.push(rec);
                        if out.len() >= limit {
                            return Ok(out);
                        }
                    }
                }
            }
            Ok(out)
        }

        #[cfg(not(feature = "lancedb-store"))]
        {
            let tests = load_classified_tests(&self.docs_dir)?;
            Ok(tests
                .into_iter()
                .filter(|t| matches_test_filter(t, filter))
                .take(limit)
                .collect())
        }
    }
}

#[cfg(feature = "lancedb-store")]
fn downcast_str<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    batch
        .column_by_name(name)
        .with_context(|| format!("missing LanceDB column '{name}'"))?
        .as_any()
        .downcast_ref::<StringArray>()
        .with_context(|| format!("LanceDB column '{name}' is not Utf8"))
}

#[cfg(feature = "lancedb-store")]
fn downcast_u32<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a UInt32Array> {
    batch
        .column_by_name(name)
        .with_context(|| format!("missing LanceDB column '{name}'"))?
        .as_any()
        .downcast_ref::<UInt32Array>()
        .with_context(|| format!("LanceDB column '{name}' is not UInt32"))
}
