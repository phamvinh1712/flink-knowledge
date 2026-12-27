use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use walkdir::WalkDir;

#[cfg(feature = "lancedb-store")]
use {
    futures::TryStreamExt,
    lancedb::arrow::arrow_array::{BooleanArray, RecordBatch, StringArray},
    lancedb::arrow::arrow_schema::{DataType, Field, Schema},
    lancedb::connection::Connection,
    lancedb::query::{ExecutableQuery, QueryBase},
    std::sync::Arc,
};

#[cfg(feature = "lancedb-store")]
const COMMITS_TABLE: &str = "commits";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClassifiedCommit {
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub module: String,
    pub sha: String,
    pub date: String,
    pub jira: String,
    pub subject: String,
    #[serde(default)]
    pub heuristic_bucket: String,
    #[serde(default)]
    pub jira_fetched: bool,
    #[serde(default)]
    pub jira_type: String,
    #[serde(default)]
    pub jira_priority: String,
    pub is_bug: bool,
    pub primary_cluster: String,
    #[serde(default)]
    pub labels: Vec<String>,
    pub severity: String,
    pub root_cause: String,
    #[serde(default)]
    pub compare_target: String,
    #[serde(default, alias = "forst_relevance")]
    pub compare_status: String,
    pub evidence_quote: String,
    pub confidence: String,
    #[serde(default)]
    pub source_file: String,
}

#[derive(Debug, Clone, Default)]
pub struct CommitSearchFilter {
    pub query: Option<String>,
    pub repo: Option<String>,
    pub module: Option<String>,
    pub cluster: Option<String>,
    pub severity: Option<String>,
    pub compare_target: Option<String>,
    pub compare_status: Option<String>,
    pub is_bug: Option<bool>,
    pub jira: Option<String>,
    pub limit: usize,
}

pub fn load_classified_commits(docs_dir: &Path) -> Result<Vec<ClassifiedCommit>> {
    let mut paths: Vec<PathBuf> = WalkDir::new(docs_dir)
        .into_iter()
        .filter_map(Result::ok)
        .filter(|e| e.file_type().is_file() && e.file_name().to_str() == Some("classified_commits.jsonl"))
        .map(|e| e.into_path())
        .collect();
    paths.sort();

    let mut seen: std::collections::HashMap<(String, String), usize> = std::collections::HashMap::new();
    let mut commits: Vec<ClassifiedCommit> = Vec::new();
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
            let mut row: ClassifiedCommit = serde_json::from_str(line)
                .with_context(|| format!("invalid JSONL at {}:{}", path.display(), idx + 1))?;
            row.source_file = rel.clone();
            let key = (row.repo.clone(), row.sha.clone());
            if let Some(&pos) = seen.get(&key) {
                commits[pos] = row;
            } else {
                seen.insert(key, commits.len());
                commits.push(row);
            }
        }
    }
    Ok(commits)
}

fn matches_commit_filter(c: &ClassifiedCommit, filter: &CommitSearchFilter) -> bool {
    if let Some(repo) = &filter.repo
        && !c.repo.eq_ignore_ascii_case(repo.trim())
    {
        return false;
    }
    if let Some(module) = &filter.module
        && !c.module.eq_ignore_ascii_case(module.trim())
    {
        return false;
    }
    if let Some(cl) = &filter.cluster
        && !c.primary_cluster.eq_ignore_ascii_case(cl.trim())
    {
        return false;
    }
    if let Some(sev) = &filter.severity
        && !c.severity.eq_ignore_ascii_case(sev.trim())
    {
        return false;
    }
    if let Some(ct) = &filter.compare_target
        && !c.compare_target.eq_ignore_ascii_case(ct.trim())
    {
        return false;
    }
    if let Some(cs) = &filter.compare_status
        && !c.compare_status.eq_ignore_ascii_case(cs.trim())
    {
        return false;
    }
    if let Some(bug) = filter.is_bug
        && c.is_bug != bug
    {
        return false;
    }
    if let Some(jira) = &filter.jira
        && !c.jira.eq_ignore_ascii_case(jira.trim())
    {
        return false;
    }
    if let Some(q) = &filter.query {
        let needle = q.trim().to_lowercase();
        if !needle.is_empty() {
            let haystack = format!(
                "{} {} {} {} {} {}",
                c.sha,
                c.jira,
                c.subject,
                c.root_cause,
                c.evidence_quote,
                c.labels.join(" ")
            )
            .to_lowercase();
            if !haystack.contains(&needle) {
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
fn build_sql_predicate(filter: &CommitSearchFilter) -> Option<String> {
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
    if let Some(sev) = &filter.severity
        && !sev.trim().is_empty()
    {
        clauses.push(format!("severity = '{}'", sql_escape(sev)));
    }
    if let Some(ct) = &filter.compare_target
        && !ct.trim().is_empty()
    {
        clauses.push(format!("compare_target = '{}'", sql_escape(ct)));
    }
    if let Some(cs) = &filter.compare_status
        && !cs.trim().is_empty()
    {
        clauses.push(format!("compare_status = '{}'", sql_escape(cs)));
    }
    if let Some(bug) = filter.is_bug {
        clauses.push(format!("is_bug = {}", if bug { "true" } else { "false" }));
    }
    if let Some(jira) = &filter.jira
        && !jira.trim().is_empty()
    {
        clauses.push(format!("jira = '{}'", sql_escape(jira)));
    }
    if clauses.is_empty() {
        None
    } else {
        Some(clauses.join(" AND "))
    }
}

pub struct CommitsStore {
    docs_dir: PathBuf,
    #[cfg(feature = "lancedb-store")]
    dir: PathBuf,
    #[cfg(feature = "lancedb-store")]
    conn: Connection,
}

impl CommitsStore {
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
            Ok(Self {
                docs_dir,
                dir,
                conn,
            })
        }
        #[cfg(not(feature = "lancedb-store"))]
        {
            let _ = index_dir;
            Ok(Self { docs_dir })
        }
    }

    pub fn lancedb_enabled(&self) -> bool {
        cfg!(feature = "lancedb-store")
    }

    pub fn lancedb_dir(&self) -> Option<String> {
        #[cfg(feature = "lancedb-store")]
        {
            Some(self.dir.display().to_string())
        }
        #[cfg(not(feature = "lancedb-store"))]
        {
            None
        }
    }

    pub async fn is_ready(&self) -> bool {
        #[cfg(feature = "lancedb-store")]
        {
            self.conn
                .table_names()
                .execute()
                .await
                .map(|names| names.iter().any(|n| n == COMMITS_TABLE))
                .unwrap_or(false)
        }
        #[cfg(not(feature = "lancedb-store"))]
        {
            true
        }
    }

    pub async fn rebuild(&self) -> Result<usize> {
        let commits = load_classified_commits(&self.docs_dir)?;
        #[cfg(feature = "lancedb-store")]
        {
            let existing = self.conn.table_names().execute().await?;
            if existing.iter().any(|n| n == COMMITS_TABLE) {
                self.conn.drop_table(COMMITS_TABLE, &[]).await?;
            }
            if commits.is_empty() {
                return Ok(0);
            }

            let schema = Arc::new(Schema::new(vec![
                Field::new("repo", DataType::Utf8, false),
                Field::new("module", DataType::Utf8, false),
                Field::new("sha", DataType::Utf8, false),
                Field::new("date", DataType::Utf8, false),
                Field::new("jira", DataType::Utf8, false),
                Field::new("subject", DataType::Utf8, false),
                Field::new("heuristic_bucket", DataType::Utf8, false),
                Field::new("jira_fetched", DataType::Boolean, false),
                Field::new("jira_type", DataType::Utf8, false),
                Field::new("jira_priority", DataType::Utf8, false),
                Field::new("is_bug", DataType::Boolean, false),
                Field::new("primary_cluster", DataType::Utf8, false),
                Field::new("labels_csv", DataType::Utf8, false),
                Field::new("severity", DataType::Utf8, false),
                Field::new("root_cause", DataType::Utf8, false),
                Field::new("compare_target", DataType::Utf8, false),
                Field::new("compare_status", DataType::Utf8, false),
                Field::new("evidence_quote", DataType::Utf8, false),
                Field::new("confidence", DataType::Utf8, false),
                Field::new("source_file", DataType::Utf8, false),
            ]));

            let labels_joined: Vec<String> = commits.iter().map(|c| c.labels.join(", ")).collect();

            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.repo.as_str()))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.module.as_str()))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.sha.as_str()))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.date.as_str()))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.jira.as_str()))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.subject.as_str()))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.heuristic_bucket.as_str()))),
                    Arc::new(BooleanArray::from_iter(commits.iter().map(|c| Some(c.jira_fetched)))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.jira_type.as_str()))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.jira_priority.as_str()))),
                    Arc::new(BooleanArray::from_iter(commits.iter().map(|c| Some(c.is_bug)))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.primary_cluster.as_str()))),
                    Arc::new(StringArray::from_iter_values(labels_joined.iter().map(|s| s.as_str()))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.severity.as_str()))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.root_cause.as_str()))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.compare_target.as_str()))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.compare_status.as_str()))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.evidence_quote.as_str()))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.confidence.as_str()))),
                    Arc::new(StringArray::from_iter_values(commits.iter().map(|c| c.source_file.as_str()))),
                ],
            )?;

            self.conn
                .create_table(COMMITS_TABLE, batch)
                .execute()
                .await
                .context("failed to create LanceDB commits table")?;
        }
        Ok(commits.len())
    }

    pub async fn search(&self, filter: &CommitSearchFilter) -> Result<Vec<ClassifiedCommit>> {
        let limit = if filter.limit == 0 {
            20
        } else {
            filter.limit.min(200)
        };

        #[cfg(feature = "lancedb-store")]
        {
            if !self.is_ready().await {
                return Ok(Vec::new());
            }
            let table = self.conn.open_table(COMMITS_TABLE).execute().await?;
            let mut q = table.query();
            if let Some(pred) = build_sql_predicate(filter) {
                q = q.only_if(pred);
            }
            let batches: Vec<RecordBatch> = q.execute().await?.try_collect().await?;
            let mut out = Vec::new();
            for batch in batches {
                let repos = downcast_str(&batch, "repo")?;
                let modules = downcast_str(&batch, "module")?;
                let shas = downcast_str(&batch, "sha")?;
                let dates = downcast_str(&batch, "date")?;
                let jiras = downcast_str(&batch, "jira")?;
                let subjects = downcast_str(&batch, "subject")?;
                let heuristics = downcast_str(&batch, "heuristic_bucket")?;
                let jira_fetcheds = downcast_bool(&batch, "jira_fetched")?;
                let jira_types = downcast_str(&batch, "jira_type")?;
                let jira_priorities = downcast_str(&batch, "jira_priority")?;
                let is_bugs = downcast_bool(&batch, "is_bug")?;
                let clusters = downcast_str(&batch, "primary_cluster")?;
                let labels_col = downcast_str(&batch, "labels_csv")?;
                let severities = downcast_str(&batch, "severity")?;
                let root_causes = downcast_str(&batch, "root_cause")?;
                let compare_targets = downcast_str(&batch, "compare_target")?;
                let compare_statuses = downcast_str(&batch, "compare_status")?;
                let quotes = downcast_str(&batch, "evidence_quote")?;
                let confidences = downcast_str(&batch, "confidence")?;
                let sources = downcast_str(&batch, "source_file")?;

                for row in 0..batch.num_rows() {
                    let labels: Vec<String> = labels_col
                        .value(row)
                        .split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect();
                    let rec = ClassifiedCommit {
                        repo: repos.value(row).to_string(),
                        module: modules.value(row).to_string(),
                        sha: shas.value(row).to_string(),
                        date: dates.value(row).to_string(),
                        jira: jiras.value(row).to_string(),
                        subject: subjects.value(row).to_string(),
                        heuristic_bucket: heuristics.value(row).to_string(),
                        jira_fetched: jira_fetcheds.value(row),
                        jira_type: jira_types.value(row).to_string(),
                        jira_priority: jira_priorities.value(row).to_string(),
                        is_bug: is_bugs.value(row),
                        primary_cluster: clusters.value(row).to_string(),
                        labels,
                        severity: severities.value(row).to_string(),
                        root_cause: root_causes.value(row).to_string(),
                        compare_target: compare_targets.value(row).to_string(),
                        compare_status: compare_statuses.value(row).to_string(),
                        evidence_quote: quotes.value(row).to_string(),
                        confidence: confidences.value(row).to_string(),
                        source_file: sources.value(row).to_string(),
                    };
                    if matches_commit_filter(&rec, filter) {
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
            let commits = load_classified_commits(&self.docs_dir)?;
            Ok(commits
                .into_iter()
                .filter(|c| matches_commit_filter(c, filter))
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
fn downcast_bool<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a BooleanArray> {
    batch
        .column_by_name(name)
        .with_context(|| format!("missing LanceDB column '{name}'"))?
        .as_any()
        .downcast_ref::<BooleanArray>()
        .with_context(|| format!("LanceDB column '{name}' is not Boolean"))
}
