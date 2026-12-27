use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

#[derive(Debug, Clone)]
struct Config {
    repo: PathBuf,
    paths: Vec<String>,
    compare_path: Option<String>,
    compare_since: Option<String>,
    out_dir: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Bucket {
    ExcludedNonMain,
    ExcludedNoise,
    DataLossCorrectness,
    PerfMemory,
    UncategorizedMain,
}

impl Bucket {
    fn label(&self) -> &'static str {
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
struct CommitRecord {
    short_hash: String,
    date: String,
    subject: String,
    jira: String,
    files: Vec<String>,
    touches_target_main: bool,
    touches_compare: bool,
    bucket: Bucket,
}

fn usage() -> &'static str {
    "Usage: git-miner --repo <PATH> --paths <P1,P2,...> --out <DIR> [--compare-path <P>] [--compare-since <YYYY-MM-DD>]"
}

fn parse_args(args: &[String]) -> Result<Config, String> {
    let mut repo: Option<PathBuf> = None;
    let mut paths: Vec<String> = Vec::new();
    let mut compare_path: Option<String> = None;
    let mut compare_since: Option<String> = None;
    let mut out_dir: Option<PathBuf> = None;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--repo" => {
                i += 1;
                repo = Some(PathBuf::from(args.get(i).ok_or("--repo requires a value")?));
            }
            "--paths" => {
                i += 1;
                let raw = args.get(i).ok_or("--paths requires a value")?;
                paths = raw
                    .split(',')
                    .map(|s| s.trim().trim_end_matches('/').to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
            }
            "--compare-path" => {
                i += 1;
                compare_path = Some(
                    args.get(i)
                        .ok_or("--compare-path requires a value")?
                        .trim_end_matches('/')
                        .to_string(),
                );
            }
            "--compare-since" => {
                i += 1;
                compare_since = Some(args.get(i).ok_or("--compare-since requires a value")?.clone());
            }
            "--out" => {
                i += 1;
                out_dir = Some(PathBuf::from(args.get(i).ok_or("--out requires a value")?));
            }
            "-h" | "--help" => return Err(usage().to_string()),
            other => return Err(format!("Unknown argument: {other}\n{}", usage())),
        }
        i += 1;
    }

    if paths.is_empty() {
        return Err(format!("--paths must be non-empty\n{}", usage()));
    }

    Ok(Config {
        repo: repo.ok_or_else(|| format!("--repo is required\n{}", usage()))?,
        paths,
        compare_path,
        compare_since,
        out_dir: out_dir.ok_or_else(|| format!("--out is required\n{}", usage()))?,
    })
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

fn extract_jira(subject: &str) -> String {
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
    "-".to_string()
}

fn is_prod_main_file(file: &str, target_paths: &[String]) -> bool {
    let matches_target = target_paths
        .iter()
        .any(|p| file == p || file.starts_with(&format!("{p}/")));
    if !matches_target {
        return false;
    }
    // Java/Scala/Rust/C++ production paths: must live in src/main/ or be non-test C++/Rust source
    if file.contains("/src/test/") || file.starts_with("docs/") || file.ends_with(".md") {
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
    false
}

fn matches_any(lower: &str, keywords: &[&str]) -> bool {
    keywords.iter().any(|kw| lower.contains(kw))
}

fn classify_commit(subject: &str, touches_target_main: bool) -> Bucket {
    if !touches_target_main {
        return Bucket::ExcludedNonMain;
    }

    let lower = subject.to_ascii_lowercase();

    // High-signal data-loss / correctness / unrestorable / corruption bucket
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

    // High-signal performance / memory / leak / compaction / rescale bucket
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

    // Provably mechanical / non-bug noise (only when NOT matching data-loss or perf/mem signals)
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

fn parse_git_log(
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

fn run(cfg: &Config) -> Result<(), String> {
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

    // Exact 100% bucket accounting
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
    assert_eq!(
        accounted_sum,
        commits.len(),
        "Invariant violation: bucket sum must equal total commit count"
    );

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

    // Optional unported gap check against --compare-path since --compare-since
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

    // Write RECEIPT.md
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
    let non_main_count = *counts.get(Bucket::ExcludedNonMain.label()).unwrap_or(&0);
    writeln!(
        r,
        "| `excluded_non_main` (zero `src/main` changes) | {} | {:.1}% | *(omitted — test/doc/build only)* |",
        non_main_count,
        pct(non_main_count)
    )
    .map_err(|e| e.to_string())?;
    writeln!(r, "| **TOTAL** | **{}** | **100.0%** | `all_main_commits.tsv` ({} `src/main`) |", total, all_main.len())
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
        "Census complete (HEAD {}): total={}, src/main={}, data_loss={}, perf_mem={}, uncategorized={}, noise={}, non_main={}, unported={}",
        head_sha,
        total,
        all_main.len(),
        data_loss.len(),
        perf_mem.len(),
        uncat_main.len(),
        excl_noise.len(),
        non_main_count,
        unported.len()
    );
    println!("Receipt written to: {}", receipt_path.display());
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    let cfg = match parse_args(&args) {
        Ok(c) => c,
        Err(msg) => {
            eprintln!("{msg}");
            return ExitCode::FAILURE;
        }
    };
    match run(&cfg) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("Error: {err}");
            ExitCode::FAILURE
        }
    }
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
