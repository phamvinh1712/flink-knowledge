use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::Duration;

use crate::tests_miner::truncate_utf8;

pub const CLUSTER_ORDER: &[&str] = &[
    "data_loss_or_unrestorable",
    "silent_corruption_or_wrong_result",
    "crash_or_recovery_failure",
    "memory_leak_or_oom",
    "perf_or_compaction_or_io",
    "config_or_observability_bug",
    "non_bug_feature_or_refactor",
];

#[derive(Debug, Clone)]
pub struct HarvestConfig {
    pub repo: PathBuf,
    pub paths: Vec<String>,
    pub compare_path: Option<String>,
    pub compare_since: Option<String>,
    pub out_dir: PathBuf,
    pub export_jsonl: Option<String>,
    pub max_diff_bytes: usize,
    pub fetch_jira: bool,
    pub jira_cache: PathBuf,
    pub max_desc_chars: usize,
    pub split_batches: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct AggregateConfig {
    pub input_jsonl: PathBuf,
    pub verdicts_dir: PathBuf,
    pub out_dir: PathBuf,
    pub model_name: String,
    pub repo_name: String,
    pub module_name: String,
    pub compare_target: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Bucket {
    ExcludedNonMain,
    ExcludedNoise,
    DataLossCorrectness,
    PerfMemory,
    UncategorizedMain,
}

impl Bucket {
    pub fn label(&self) -> &'static str {
        match self {
            Bucket::ExcludedNonMain => "excluded_non_main",
            Bucket::ExcludedNoise => "excluded_noise",
            Bucket::DataLossCorrectness => "data_loss_correctness",
            Bucket::PerfMemory => "perf_memory",
            Bucket::UncategorizedMain => "uncategorized_main",
        }
    }
}

#[derive(Debug, Clone)]
pub struct CommitRecord {
    pub short_hash: String,
    pub date: String,
    pub subject: String,
    pub jira: String,
    pub files: Vec<String>,
    pub touches_target_main: bool,
    pub touches_compare: bool,
    pub bucket: Bucket,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct JiraInfo {
    pub jira_fetched: bool,
    #[serde(default)]
    pub jira_type: String,
    #[serde(default)]
    pub jira_priority: String,
    #[serde(default)]
    pub jira_status: String,
    #[serde(default)]
    pub jira_summary: String,
    #[serde(default)]
    pub jira_description: String,
    #[serde(default)]
    pub jira_labels: Vec<String>,
    #[serde(default)]
    pub jira_components: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExportedCommit {
    pub sha: String,
    pub date: String,
    pub jira: String,
    pub heuristic_bucket: String,
    pub touches_compare: bool,
    pub subject: String,
    pub body: String,
    pub main_files: Vec<String>,
    pub diff: String,
    #[serde(flatten)]
    pub jira_info: JiraInfo,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerdictBatch {
    pub items: Vec<CommitVerdict>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitVerdict {
    pub sha: String,
    pub jira: String,
    pub is_bug: bool,
    pub primary_cluster: String,
    #[serde(default)]
    pub labels: Vec<String>,
    pub severity: String,
    pub root_cause: String,
    #[serde(default, alias = "forst_relevance")]
    pub compare_status: String,
    pub evidence_quote: String,
    pub confidence: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergedVerdict {
    pub repo: String,
    pub module: String,
    pub sha: String,
    pub date: String,
    pub jira: String,
    pub subject: String,
    pub heuristic_bucket: String,
    pub jira_fetched: bool,
    pub jira_type: String,
    pub jira_priority: String,
    pub is_bug: bool,
    pub primary_cluster: String,
    pub labels: Vec<String>,
    pub severity: String,
    pub root_cause: String,
    pub compare_target: String,
    pub compare_status: String,
    pub evidence_quote: String,
    pub confidence: String,
}

fn normalize_compare_status(raw: &str) -> String {
    match raw.trim() {
        "rocksdb_only_or_na" | "not_applicable" | "na" => "not_applicable".to_string(),
        other => other.to_string(),
    }
}

fn run_git(repo: &Path, args: &[&str]) -> Result<String, String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .output()
        .map_err(|e| format!("Failed to spawn git: {e}"))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!("git {:?} failed: {}", args, stderr.trim()));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

pub fn extract_jira(subject: &str) -> String {
    let bytes = subject.as_bytes();
    let upper = subject.to_ascii_uppercase();
    if let Some(pos) = upper.find("FLINK-") {
        let rest = &bytes[pos + 6..];
        let digits: String = rest
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .map(|&b| b as char)
            .collect();
        if !digits.is_empty() {
            return format!("FLINK-{digits}");
        }
    }
    // Fall back to GitHub PR / issue reference like "(#28472)" or "#28472"
    if let Some(pos) = subject.rfind('#') {
        let rest = &bytes[pos + 1..];
        let digits: String = rest
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .map(|&b| b as char)
            .collect();
        if !digits.is_empty() {
            return format!("#{digits}");
        }
    }
    "-".to_string()
}

fn is_prod_main_file(file: &str, target_paths: &[String]) -> bool {
    let matches_target = target_paths
        .iter()
        .any(|p| file == p || file.starts_with(&format!("{p}/")));
    if !matches_target {
        return false;
    }
    if file.contains("/src/test/")
        || file.contains("/tests/")
        || file.contains("/benches/")
        || file.ends_with("_test.rs")
        || file.ends_with("_tests.rs")
        || file.starts_with("docs/")
        || file.ends_with(".md")
    {
        return false;
    }
    if file.contains("/src/main/") {
        return file.ends_with(".java")
            || file.ends_with(".scala")
            || file.ends_with(".rs")
            || file.ends_with(".cc")
            || file.ends_with(".cpp")
            || file.ends_with(".h");
    }
    if (file.starts_with("src/") || file.contains("/src/")) && file.ends_with(".rs") {
        return true;
    }
    false
}

fn is_non_feature_candidate(c: &CommitRecord) -> bool {
    if !c.touches_target_main {
        return false;
    }
    if is_fix_or_bug_candidate(c) {
        return true;
    }
    let lower = c.subject.to_ascii_lowercase();
    const OBVIOUS_NON_BUG_PREFIXES: &[&str] = &[
        "feat(",
        "feat:",
        "perf(",
        "perf:",
        "chore(",
        "chore:",
        "refactor(",
        "refactor:",
        "doc(",
        "docs(",
        "doc:",
        "docs:",
        "test(",
        "test:",
        "tests:",
        "ci(",
        "ci:",
        "build(",
        "build:",
        "style(",
        "style:",
        "rfc",
        "[rfc",
        "bump ",
        "upgrade ",
        "add ",
        "implement ",
        "introduce ",
        "support ",
        "enable ",
        "expose ",
        "move ",
        "rename ",
        "remove unused",
        "cleanup",
        "clean up",
        "format",
        "clippy",
    ];
    !OBVIOUS_NON_BUG_PREFIXES
        .iter()
        .any(|p| lower.starts_with(p))
}

fn is_fix_or_bug_candidate(c: &CommitRecord) -> bool {
    if !c.touches_target_main {
        return false;
    }
    let lower = c.subject.to_ascii_lowercase();
    if lower.starts_with("fix(")
        || lower.starts_with("fix:")
        || lower.starts_with("fix ")
        || lower.starts_with("revert")
        || lower.contains("bug")
        || lower.contains("corrupt")
        || lower.contains("loss")
        || lower.contains("wrong")
        || lower.contains("incorrect")
        || lower.contains("leak")
        || lower.contains("race")
        || lower.contains("stale")
        || lower.contains("missing")
        || lower.contains("orphan")
        || lower.contains("panic")
        || lower.contains("deadlock")
        || lower.contains("oom")
        || lower.contains("crash")
        || lower.contains("invalid")
        || lower.contains("truncat")
        || lower.contains("duplicate")
        || lower.contains("unrestor")
    {
        return true;
    }
    c.bucket == Bucket::DataLossCorrectness
}

fn matches_any(lower: &str, keywords: &[&str]) -> bool {
    keywords.iter().any(|kw| lower.contains(kw))
}

pub fn classify_commit(subject: &str, touches_target_main: bool) -> Bucket {
    if !touches_target_main {
        return Bucket::ExcludedNonMain;
    }
    let lower = subject.to_ascii_lowercase();

    const DATA_LOSS_KWS: &[&str] = &[
        "data loss",
        "data-loss",
        "state loss",
        "lost state",
        "corrupt",
        "unrestorable",
        "filenotfound",
        "nosuchfile",
        "discard",
        "sharedstate",
        "shared state",
        "physicalstatehandle",
        "claim",
        "re-upload",
        "reupload",
        "reusing",
        "reuse",
        "collision",
        "duplicate",
        "overwrite",
        "truncate",
        "wrong",
        "incorrect",
        "missing",
        "invalid",
        "isvalid",
        "iterator",
        "seek",
        "total order",
        "totalorder",
        "serializer",
        "migrate",
        "migration",
        "deletefilesinrange",
        "auto compaction",
        "outofbounds",
        "race",
        "synchroniz",
        "concurrent",
        "swallow",
        "revert",
    ];

    const PERF_MEM_KWS: &[&str] = &[
        "perf",
        "speed",
        "fast",
        "slow",
        "improv",
        "optimi",
        "memory",
        "oom",
        "leak",
        "native",
        "unmanaged",
        "arena",
        "bloom",
        "cache",
        "partitioned index",
        "compact",
        "tombstone",
        "bound",
        "prefix",
        "writebatch",
        "write batch",
        "batch",
        "wal",
        "flush",
        "stall",
        "parallel",
        "ingest",
        "deleterange",
        "clip",
        "s5cmd",
        "download",
        "upload",
        "timer",
        "priorityqueue",
        "priority queue",
        "buffer",
        "log",
        "ttl",
        "statistics",
        "getdescriptor",
        "close",
        "dispose",
        "resource",
        "cancel",
        "avoid",
    ];

    const NOISE_KWS: &[&str] = &[
        "typo",
        "javadoc",
        "doc comment",
        "comment",
        "checkstyle",
        "spotless",
        "import order",
        "unused import",
        "junit5",
        "junit 5",
        "assertj",
        "raw type",
        "rawtype",
        "suppresswarning",
        "flink-shaded",
        "[docs]",
        "[doc]",
        "[test]",
        "[tests]",
        "[ci]",
        "[build]",
        "[logging]",
        "log-level",
        "log level",
        "log message",
        "exception message",
        "rename ",
        "move rocksdb",
    ];

    if matches_any(&lower, DATA_LOSS_KWS) {
        return Bucket::DataLossCorrectness;
    }
    if matches_any(&lower, PERF_MEM_KWS) {
        return Bucket::PerfMemory;
    }
    if matches_any(&lower, NOISE_KWS) {
        return Bucket::ExcludedNoise;
    }
    Bucket::UncategorizedMain
}

pub fn parse_git_log(
    raw: &str,
    target_paths: &[String],
    compare_path: Option<&str>,
) -> Vec<CommitRecord> {
    let mut records = Vec::new();
    let mut current: Option<CommitRecord> = None;

    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix("COMMIT_START\x1f") {
            if let Some(mut rec) = current.take() {
                finalize_record(&mut rec, target_paths, compare_path);
                records.push(rec);
            }
            let parts: Vec<&str> = rest.splitn(3, '\x1f').collect();
            if parts.len() == 3 {
                let subject = parts[2].to_string();
                let jira = extract_jira(&subject);
                current = Some(CommitRecord {
                    short_hash: parts[0].to_string(),
                    date: parts[1].to_string(),
                    subject,
                    jira,
                    files: Vec::new(),
                    touches_target_main: false,
                    touches_compare: false,
                    bucket: Bucket::UncategorizedMain,
                });
            }
        } else if !line.trim().is_empty() {
            if let Some(rec) = current.as_mut() {
                rec.files.push(line.trim().to_string());
            }
        }
    }

    if let Some(mut rec) = current.take() {
        finalize_record(&mut rec, target_paths, compare_path);
        records.push(rec);
    }
    records
}

fn finalize_record(rec: &mut CommitRecord, target_paths: &[String], compare_path: Option<&str>) {
    rec.touches_target_main = rec
        .files
        .iter()
        .any(|f| is_prod_main_file(f, target_paths));
    if let Some(cp) = compare_path {
        let prefix = format!("{cp}/");
        rec.touches_compare = rec.files.iter().any(|f| f == cp || f.starts_with(&prefix));
    }
    rec.bucket = classify_commit(&rec.subject, rec.touches_target_main);
}

fn fetch_or_load_jira(jira: &str, cache_dir: &Path, max_desc_chars: usize) -> JiraInfo {
    if jira.is_empty() || jira == "-" {
        return JiraInfo::default();
    }
    let cache_file = cache_dir.join(format!("{jira}.json"));
    if let Ok(raw) = fs::read_to_string(&cache_file) {
        if let Ok(info) = serde_json::from_str::<JiraInfo>(&raw) {
            return info;
        }
    }

    let url = format!(
        "https://issues.apache.org/jira/rest/api/2/issue/{jira}?fields=summary,description,issuetype,priority,status,labels,components"
    );
    let output = Command::new("curl")
        .args([
            "-fsSL",
            "--max-time",
            "15",
            "-H",
            "Accept: application/json",
            "-A",
            "flink-knowledge-repo-miner/0.3",
            &url,
        ])
        .output();

    let Ok(out) = output else {
        return JiraInfo::default();
    };
    if !out.status.success() {
        return JiraInfo::default();
    }

    let Ok(val) = serde_json::from_slice::<serde_json::Value>(&out.stdout) else {
        return JiraInfo::default();
    };
    let fields = &val["fields"];
    let desc_raw = fields["description"].as_str().unwrap_or("");
    let info = JiraInfo {
        jira_fetched: true,
        jira_type: fields["issuetype"]["name"].as_str().unwrap_or("").to_string(),
        jira_priority: fields["priority"]["name"].as_str().unwrap_or("").to_string(),
        jira_status: fields["status"]["name"].as_str().unwrap_or("").to_string(),
        jira_summary: fields["summary"].as_str().unwrap_or("").to_string(),
        jira_description: truncate_utf8(desc_raw, max_desc_chars),
        jira_labels: fields["labels"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default(),
        jira_components: fields["components"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v["name"].as_str().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default(),
    };

    let _ = fs::create_dir_all(cache_dir);
    if let Ok(pretty) = serde_json::to_string_pretty(&info) {
        let _ = fs::write(&cache_file, pretty);
    }
    thread::sleep(Duration::from_millis(120));
    info
}

fn write_tsv(path: &Path, commits: &[&CommitRecord]) -> Result<(), String> {
    let mut file =
        fs::File::create(path).map_err(|e| format!("Cannot create {}: {e}", path.display()))?;
    writeln!(
        file,
        "hash\tdate\tjira\tbucket\ttouches_compare\tfile_count\tsubject"
    )
    .map_err(|e| e.to_string())?;
    for c in commits {
        let clean_subject = c.subject.replace('\t', " ").replace('\n', " ");
        writeln!(
            file,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}",
            c.short_hash,
            c.date,
            c.jira,
            c.bucket.label(),
            c.touches_compare,
            c.files.len(),
            clean_subject
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(())
}

pub fn run_harvest(cfg: &HarvestConfig) -> Result<(), String> {
    let head_sha = run_git(&cfg.repo, &["rev-parse", "--short=11", "HEAD"])?
        .trim()
        .to_string();

    let mut git_args: Vec<&str> = vec![
        "log",
        "--no-merges",
        "--full-diff",
        "--date=short",
        "--name-only",
        "--pretty=format:COMMIT_START%x1f%h%x1f%ad%x1f%s",
        "--",
    ];
    for p in &cfg.paths {
        git_args.push(p.as_str());
    }

    let raw = run_git(&cfg.repo, &git_args)?;
    let commits = parse_git_log(&raw, &cfg.paths, cfg.compare_path.as_deref());

    let mut counts: BTreeMap<&'static str, usize> = BTreeMap::new();
    for b in [
        Bucket::DataLossCorrectness,
        Bucket::PerfMemory,
        Bucket::UncategorizedMain,
        Bucket::ExcludedNoise,
        Bucket::ExcludedNonMain,
    ] {
        counts.insert(b.label(), 0);
    }
    for c in &commits {
        *counts.entry(c.bucket.label()).or_insert(0) += 1;
    }
    let accounted_sum: usize = counts.values().sum();
    assert_eq!(accounted_sum, commits.len(), "Bucket sum mismatch");

    fs::create_dir_all(&cfg.out_dir)
        .map_err(|e| format!("Cannot create {}: {e}", cfg.out_dir.display()))?;

    let by_bucket = |target: Bucket| -> Vec<&CommitRecord> {
        commits.iter().filter(|c| c.bucket == target).collect()
    };

    let data_loss = by_bucket(Bucket::DataLossCorrectness);
    let perf_mem = by_bucket(Bucket::PerfMemory);
    let uncat_main = by_bucket(Bucket::UncategorizedMain);
    let excl_noise = by_bucket(Bucket::ExcludedNoise);
    let all_main: Vec<&CommitRecord> = commits.iter().filter(|c| c.touches_target_main).collect();

    write_tsv(&cfg.out_dir.join("all_main_commits.tsv"), &all_main)?;
    write_tsv(&cfg.out_dir.join("data_loss_correctness.tsv"), &data_loss)?;
    write_tsv(&cfg.out_dir.join("perf_memory.tsv"), &perf_mem)?;
    write_tsv(&cfg.out_dir.join("uncategorized_main.tsv"), &uncat_main)?;
    write_tsv(&cfg.out_dir.join("excluded_noise.tsv"), &excl_noise)?;

    let unported: Vec<&CommitRecord> = if cfg.compare_path.is_some() {
        let since = cfg.compare_since.as_deref().unwrap_or("0000-00-00");
        commits
            .iter()
            .filter(|c| {
                c.touches_target_main
                    && c.bucket != Bucket::ExcludedNoise
                    && !c.touches_compare
                    && c.date.as_str() >= since
            })
            .collect()
    } else {
        Vec::new()
    };

    if cfg.compare_path.is_some() {
        write_tsv(&cfg.out_dir.join("unported_gaps.tsv"), &unported)?;
    }

    if let Some(mode) = &cfg.export_jsonl {
        let fix_and_bug: Vec<&CommitRecord> = commits
            .iter()
            .filter(|c| is_fix_or_bug_candidate(c))
            .collect();
        let non_feature: Vec<&CommitRecord> = commits
            .iter()
            .filter(|c| is_non_feature_candidate(c))
            .collect();
        let selected: &[&CommitRecord] = if mode == "unported" {
            &unported
        } else if mode == "fix-and-bug" {
            &fix_and_bug
        } else if mode == "non-feature" {
            &non_feature
        } else {
            &all_main
        };
        let mut jira_memo: HashMap<String, JiraInfo> = HashMap::new();
        let mut exported: Vec<ExportedCommit> = Vec::with_capacity(selected.len());
        let mut jira_ok = 0usize;

        for c in selected {
            let body = run_git(&cfg.repo, &["show", "-s", "--format=%B", &c.short_hash])?;
            let main_files: Vec<String> = c
                .files
                .iter()
                .filter(|f| is_prod_main_file(f, &cfg.paths))
                .cloned()
                .collect();

            let mut diff_args: Vec<&str> =
                vec!["show", "--format=", "--unified=2", &c.short_hash, "--"];
            for f in &main_files {
                diff_args.push(f.as_str());
            }
            let raw_diff = if main_files.is_empty() {
                String::new()
            } else {
                run_git(&cfg.repo, &diff_args)?
            };
            let diff = truncate_utf8(&raw_diff, cfg.max_diff_bytes);

            let jira_info = if cfg.fetch_jira {
                jira_memo
                    .entry(c.jira.clone())
                    .or_insert_with(|| {
                        let info =
                            fetch_or_load_jira(&c.jira, &cfg.jira_cache, cfg.max_desc_chars);
                        if info.jira_fetched {
                            jira_ok += 1;
                        }
                        info
                    })
                    .clone()
            } else {
                JiraInfo::default()
            };

            exported.push(ExportedCommit {
                sha: c.short_hash.clone(),
                date: c.date.clone(),
                jira: c.jira.clone(),
                heuristic_bucket: c.bucket.label().to_string(),
                touches_compare: c.touches_compare,
                subject: c.subject.clone(),
                body: body.trim().to_string(),
                main_files,
                diff,
                jira_info,
            });
        }

        let jsonl_path = cfg.out_dir.join("commits_enriched.jsonl");
        let mut f = fs::File::create(&jsonl_path)
            .map_err(|e| format!("Cannot create {}: {e}", jsonl_path.display()))?;
        for row in &exported {
            let line = serde_json::to_string(row).map_err(|e| e.to_string())?;
            writeln!(f, "{line}").map_err(|e| e.to_string())?;
        }

        if let Some(batch_size) = cfg.split_batches {
            let batch_dir = cfg.out_dir.join("batches");
            fs::create_dir_all(&batch_dir).map_err(|e| e.to_string())?;
            for (idx, chunk) in exported.chunks(batch_size).enumerate() {
                let bp = batch_dir.join(format!("batch_{}.jsonl", idx + 1));
                let mut bf = fs::File::create(&bp).map_err(|e| e.to_string())?;
                for row in chunk {
                    let line = serde_json::to_string(row).map_err(|e| e.to_string())?;
                    writeln!(bf, "{line}").map_err(|e| e.to_string())?;
                }
            }
            println!(
                "Exported {} commits (mode={}, jira_ok={}) + {} batches -> {}",
                exported.len(),
                mode,
                jira_ok,
                exported.chunks(batch_size).count(),
                batch_dir.display()
            );
        } else {
            println!(
                "Exported {} commits (mode={}, jira_ok={}) -> {}",
                exported.len(),
                mode,
                jira_ok,
                jsonl_path.display()
            );
        }
    }

    let receipt_path = cfg.out_dir.join("RECEIPT.md");
    let mut r = fs::File::create(&receipt_path)
        .map_err(|e| format!("Cannot create {}: {e}", receipt_path.display()))?;
    let total = commits.len();
    let pct = |n: usize| -> f64 {
        if total == 0 {
            0.0
        } else {
            (n as f64) * 100.0 / (total as f64)
        }
    };
    let non_main_count = *counts.get(Bucket::ExcludedNonMain.label()).unwrap_or(&0);

    writeln!(
        r,
        "---\ntitle: \"Git Commit Census Receipt ({})\"\ncategory: experiment\nflink_versions: [\"2.5-SNAPSHOT\"]\nstatus: verified\nlast_verified: 2026-12-27\ntags: [experiment, git-census, repo-miner]\n---\n",
        head_sha
    )
    .map_err(|e| e.to_string())?;
    writeln!(r, "# Git Commit Census Receipt\n").map_err(|e| e.to_string())?;
    writeln!(r, "- **Repository:** `{}`", cfg.repo.display()).map_err(|e| e.to_string())?;
    writeln!(r, "- **HEAD SHA:** `{}`", head_sha).map_err(|e| e.to_string())?;
    writeln!(r, "- **Paths scanned:** `{}`", cfg.paths.join(", ")).map_err(|e| e.to_string())?;
    if let Some(cp) = &cfg.compare_path {
        writeln!(
            r,
            "- **Compare path:** `{}` (since `{}`)",
            cp,
            cfg.compare_since.as_deref().unwrap_or("beginning")
        )
        .map_err(|e| e.to_string())?;
    }
    writeln!(
        r,
        "- **Total non-merge commits accounted for:** **{} / {} (100.0%)**\n",
        accounted_sum, total
    )
    .map_err(|e| e.to_string())?;

    writeln!(r, "## Subtractive Bucket Accounting\n").map_err(|e| e.to_string())?;
    writeln!(r, "| Bucket | Commits | Share | Output File |").map_err(|e| e.to_string())?;
    writeln!(r, "|---|---:|---:|---|").map_err(|e| e.to_string())?;
    writeln!(
        r,
        "| `data_loss_correctness` | {} | {:.1}% | `data_loss_correctness.tsv` |",
        data_loss.len(),
        pct(data_loss.len())
    )
    .map_err(|e| e.to_string())?;
    writeln!(
        r,
        "| `perf_memory` | {} | {:.1}% | `perf_memory.tsv` |",
        perf_mem.len(),
        pct(perf_mem.len())
    )
    .map_err(|e| e.to_string())?;
    writeln!(
        r,
        "| `uncategorized_main` (MUST review — neutral titles) | {} | {:.1}% | `uncategorized_main.tsv` |",
        uncat_main.len(),
        pct(uncat_main.len())
    )
    .map_err(|e| e.to_string())?;
    writeln!(
        r,
        "| `excluded_noise` (spot-checkable mechanical commits) | {} | {:.1}% | `excluded_noise.tsv` |",
        excl_noise.len(),
        pct(excl_noise.len())
    )
    .map_err(|e| e.to_string())?;
    writeln!(
        r,
        "| `excluded_non_main` (zero `src/main` changes) | {} | {:.1}% | *(omitted — test/doc/build only)* |",
        non_main_count,
        pct(non_main_count)
    )
    .map_err(|e| e.to_string())?;
    writeln!(
        r,
        "| **TOTAL** | **{}** | **100.0%** | `all_main_commits.tsv` ({} `src/main`) |",
        total,
        all_main.len()
    )
    .map_err(|e| e.to_string())?;

    if cfg.compare_path.is_some() {
        writeln!(
            r,
            "\n## Unported Main Commits (`!touches_compare`, since `{}`): **{}**\n",
            cfg.compare_since.as_deref().unwrap_or("beginning"),
            unported.len()
        )
        .map_err(|e| e.to_string())?;
        writeln!(r, "| Hash | Date | JIRA | Bucket | Subject |").map_err(|e| e.to_string())?;
        writeln!(r, "|---|---|---|---|---|").map_err(|e| e.to_string())?;
        for c in &unported {
            let clean = c.subject.replace('|', "\\|");
            writeln!(
                r,
                "| `{}` | {} | {} | `{}` | {} |",
                c.short_hash,
                c.date,
                c.jira,
                c.bucket.label(),
                clean
            )
            .map_err(|e| e.to_string())?;
        }
    }

    println!(
        "Census complete (HEAD {}): total={}, src/main={}, unported={}",
        head_sha,
        total,
        all_main.len(),
        unported.len()
    );
    Ok(())
}

pub fn run_aggregate(cfg: &AggregateConfig) -> Result<(), String> {
    let raw_in = fs::read_to_string(&cfg.input_jsonl)
        .map_err(|e| format!("Cannot read {}: {e}", cfg.input_jsonl.display()))?;
    let mut harvested: Vec<ExportedCommit> = Vec::new();
    for line in raw_in.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let row: ExportedCommit = serde_json::from_str(line)
            .map_err(|e| format!("Invalid JSONL in {}: {e}", cfg.input_jsonl.display()))?;
        harvested.push(row);
    }

    let mut verdicts: HashMap<String, CommitVerdict> = HashMap::new();
    let entries = fs::read_dir(&cfg.verdicts_dir)
        .map_err(|e| format!("Cannot read {}: {e}", cfg.verdicts_dir.display()))?;
    for entry in entries {
        let path = entry.map_err(|e| e.to_string())?.path();
        if path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let text = fs::read_to_string(&path)
            .map_err(|e| format!("Cannot read {}: {e}", path.display()))?;
        let batch: VerdictBatch = serde_json::from_str(&text)
            .map_err(|e| format!("Invalid verdict JSON in {}: {e}", path.display()))?;
        for item in batch.items {
            if item.evidence_quote.trim().is_empty() {
                return Err(format!(
                    "Empty evidence_quote for SHA {} in {}",
                    item.sha,
                    path.display()
                ));
            }
            if !CLUSTER_ORDER.contains(&item.primary_cluster.as_str()) {
                return Err(format!(
                    "Unknown cluster '{}' for SHA {}",
                    item.primary_cluster, item.sha
                ));
            }
            verdicts.insert(item.sha.clone(), item);
        }
    }

    let missing: Vec<&str> = harvested
        .iter()
        .filter(|h| !verdicts.contains_key(&h.sha))
        .map(|h| h.sha.as_str())
        .collect();
    if !missing.is_empty() {
        return Err(format!(
            "Accounting failure: missing {} commits in verdicts: {:?}",
            missing.len(),
            missing
        ));
    }

    let mut merged: Vec<MergedVerdict> = Vec::with_capacity(harvested.len());
    for h in &harvested {
        let v = &verdicts[&h.sha];
        merged.push(MergedVerdict {
            repo: cfg.repo_name.clone(),
            module: cfg.module_name.clone(),
            sha: h.sha.clone(),
            date: h.date.clone(),
            jira: h.jira.clone(),
            subject: h.subject.clone(),
            heuristic_bucket: h.heuristic_bucket.clone(),
            jira_fetched: h.jira_info.jira_fetched,
            jira_type: h.jira_info.jira_type.clone(),
            jira_priority: h.jira_info.jira_priority.clone(),
            is_bug: v.is_bug,
            primary_cluster: v.primary_cluster.clone(),
            labels: v.labels.clone(),
            severity: v.severity.clone(),
            root_cause: v.root_cause.clone(),
            compare_target: cfg.compare_target.clone(),
            compare_status: normalize_compare_status(&v.compare_status),
            evidence_quote: v.evidence_quote.clone(),
            confidence: v.confidence.clone(),
        });
    }

    fs::create_dir_all(&cfg.out_dir).map_err(|e| e.to_string())?;
    let jsonl_out = cfg.out_dir.join("classified_commits.jsonl");
    let mut jf = fs::File::create(&jsonl_out).map_err(|e| e.to_string())?;
    for m in &merged {
        let line = serde_json::to_string(m).map_err(|e| e.to_string())?;
        writeln!(jf, "{line}").map_err(|e| e.to_string())?;
    }

    let mut by_cluster: BTreeMap<&str, Vec<&MergedVerdict>> = BTreeMap::new();
    for cl in CLUSTER_ORDER {
        by_cluster.insert(cl, Vec::new());
    }
    for m in &merged {
        if let Some(v) = by_cluster.get_mut(m.primary_cluster.as_str()) {
            v.push(m);
        }
    }

    let mut disagreements: Vec<(&str, &MergedVerdict)> = Vec::new();
    for m in &merged {
        let hb = m.heuristic_bucket.as_str();
        let pc = m.primary_cluster.as_str();
        if hb == "data_loss_correctness" && pc == "non_bug_feature_or_refactor" {
            disagreements.push(("regex_false_positive", m));
        } else if hb == "uncategorized_main" && m.is_bug {
            disagreements.push(("regex_false_negative_caught", m));
        } else if hb == "perf_memory"
            && matches!(
                pc,
                "data_loss_or_unrestorable"
                    | "silent_corruption_or_wrong_result"
                    | "crash_or_recovery_failure"
            )
        {
            disagreements.push(("upgraded_from_perf_to_reliability", m));
        }
    }

    let bugs_total = merged.iter().filter(|m| m.is_bug).count();
    let non_bugs_total = merged.len() - bugs_total;
    let jira_total = merged.iter().filter(|m| m.jira_fetched).count();
    let likely_compare_total = merged
        .iter()
        .filter(|m| m.compare_status == "likely_affected")
        .count();
    let compare_col = if cfg.compare_target.is_empty() {
        "compare_target".to_string()
    } else {
        cfg.compare_target.clone()
    };

    let report_path = cfg.out_dir.join("CLUSTER_REPORT.md");
    let mut r = fs::File::create(&report_path).map_err(|e| e.to_string())?;

    writeln!(
        r,
        "---\ntitle: \"LLM-Classified Commit Cluster Report ({})\"\ncategory: experiment\nflink_versions: [\"2.5-SNAPSHOT\"]\nstatus: verified\nlast_verified: 2026-12-27\ntags: [experiment, llm-classification, lancedb, repo-miner]\n---\n",
        if cfg.module_name.is_empty() {
            "commits"
        } else {
            cfg.module_name.as_str()
        }
    )
    .map_err(|e| e.to_string())?;
    writeln!(r, "# LLM-Classified Cluster Report (100% Rust Pipeline)\n")
        .map_err(|e| e.to_string())?;
    if !cfg.repo_name.is_empty() || !cfg.module_name.is_empty() {
        writeln!(
            r,
            "- **Scope:** repo=`{}`, module=`{}`{}",
            cfg.repo_name,
            cfg.module_name,
            if cfg.compare_target.is_empty() {
                String::new()
            } else {
                format!(", compare_target=`{}`", cfg.compare_target)
            }
        )
        .map_err(|e| e.to_string())?;
    }
    writeln!(
        r,
        "- **Commits classified:** **{} / {} (100.0% accounted)**",
        merged.len(),
        harvested.len()
    )
    .map_err(|e| e.to_string())?;
    writeln!(
        r,
        "- **Jira metadata enriched:** **{} / {}**",
        jira_total,
        merged.len()
    )
    .map_err(|e| e.to_string())?;
    writeln!(
        r,
        "- **Real bugs vs. non-bugs:** **{} bugs**, **{} features/refactors**",
        bugs_total, non_bugs_total
    )
    .map_err(|e| e.to_string())?;
    writeln!(r, "- **Classifier model:** `{}`\n", cfg.model_name).map_err(|e| e.to_string())?;

    writeln!(r, "## Cluster Summary\n").map_err(|e| e.to_string())?;
    writeln!(
        r,
        "| Cluster | Count | Real Bugs | `likely_affected` in `{compare_col}` |"
    )
    .map_err(|e| e.to_string())?;
    writeln!(r, "|---|---:|---:|---:|").map_err(|e| e.to_string())?;
    for cl in CLUSTER_ORDER {
        let items = &by_cluster[cl];
        let b = items.iter().filter(|x| x.is_bug).count();
        let f = items
            .iter()
            .filter(|x| x.compare_status == "likely_affected")
            .count();
        writeln!(r, "| `{cl}` | {} | {b} | {f} |", items.len()).map_err(|e| e.to_string())?;
    }
    writeln!(
        r,
        "| **TOTAL** | **{}** | **{}** | **{}** |\n",
        merged.len(),
        bugs_total,
        likely_compare_total
    )
    .map_err(|e| e.to_string())?;

    writeln!(
        r,
        "## Regex vs. LLM Disagreements ({} caught by diff + Jira reading)\n",
        disagreements.len()
    )
    .map_err(|e| e.to_string())?;
    if disagreements.is_empty() {
        writeln!(r, "_No major disagreements._\n").map_err(|e| e.to_string())?;
    } else {
        writeln!(
            r,
            "| Delta Type | SHA | JIRA | Regex Bucket | LLM Cluster | Root Cause |"
        )
        .map_err(|e| e.to_string())?;
        writeln!(r, "|---|---|---|---|---|---|").map_err(|e| e.to_string())?;
        for (kind, m) in &disagreements {
            let rc = m.root_cause.replace('|', "\\|");
            writeln!(
                r,
                "| `{kind}` | `{}` | {} | `{}` | `{}` | {rc} |",
                m.sha, m.jira, m.heuristic_bucket, m.primary_cluster
            )
            .map_err(|e| e.to_string())?;
        }
        writeln!(r).map_err(|e| e.to_string())?;
    }

    for cl in CLUSTER_ORDER {
        let items = &by_cluster[cl];
        if items.is_empty() {
            continue;
        }
        writeln!(r, "## Cluster: `{cl}` ({})\n", items.len()).map_err(|e| e.to_string())?;
        writeln!(
            r,
            "| SHA | Date | JIRA | Sev | Compare Status | Root Cause | Evidence Quote |"
        )
        .map_err(|e| e.to_string())?;
        writeln!(r, "|---|---|---|---|---|---|---|").map_err(|e| e.to_string())?;
        for m in items {
            let rc = m.root_cause.replace('|', "\\|");
            let eq = m.evidence_quote.replace('|', "\\|").replace('\n', " ");
            writeln!(
                r,
                "| `{}` | {} | {} | `{}` | `{}` | {rc} | `{eq}` |",
                m.sha, m.date, m.jira, m.severity, m.compare_status
            )
            .map_err(|e| e.to_string())?;
        }
        writeln!(r).map_err(|e| e.to_string())?;
    }

    println!(
        "Aggregated {}/{} commits (bugs={}, non_bugs={}, disagreements={}) -> {}",
        merged.len(),
        harvested.len(),
        bugs_total,
        non_bugs_total,
        disagreements.len(),
        report_path.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_jira_case_insensitively() {
        assert_eq!(extract_jira("[FLINK-38574][checkpoint] Fix bug"), "FLINK-38574");
        assert_eq!(extract_jira("[Flink-11314] Use wrapper"), "FLINK-11314");
        assert_eq!(extract_jira("[hotfix] Cleanup"), "-");
    }

    #[test]
    fn classifies_subtractive_buckets_with_full_accounting() {
        let sample = "\
COMMIT_START\x1faaaa111\x1f2025-10-31\x1f[FLINK-38574] Avoid reusing re-uploaded sst files
flink-state-backends/flink-statebackend-rocksdb/src/main/java/A.java
flink-state-backends/flink-statebackend-forst/src/main/java/B.java

COMMIT_START\x1fbbbb222\x1f2025-09-26\x1f[FLINK-38415] Disable auto compaction to prevent Index OutOfBounds
flink-state-backends/flink-statebackend-rocksdb/src/main/java/RestoredDBInstance.java

COMMIT_START\x1fcccc333\x1f2024-05-01\x1f[FLINK-99999] Handle empty buffer in snapshot
flink-state-backends/flink-statebackend-rocksdb/src/main/java/Snap.java

COMMIT_START\x1fdddd444\x1f2024-06-01\x1f[FLINK-29775][tests] JUnit5 migration
flink-state-backends/flink-statebackend-rocksdb/src/test/java/FooTest.java
";
        let targets = vec!["flink-state-backends/flink-statebackend-rocksdb".to_string()];
        let recs = parse_git_log(
            sample,
            &targets,
            Some("flink-state-backends/flink-statebackend-forst"),
        );
        assert_eq!(recs.len(), 4);
        assert_eq!(recs[0].bucket, Bucket::DataLossCorrectness);
        assert!(recs[0].touches_compare);
        assert_eq!(recs[1].bucket, Bucket::DataLossCorrectness);
        assert!(!recs[1].touches_compare);
        assert_eq!(recs[2].bucket, Bucket::PerfMemory);
        assert_eq!(recs[3].bucket, Bucket::ExcludedNonMain);
    }

    #[test]
    fn neutral_title_goes_to_uncategorized_main_never_dropped() {
        let b = classify_commit("[FLINK-12345][state] Handle state handle edge case", true);
        assert_eq!(b, Bucket::UncategorizedMain);
    }
}
