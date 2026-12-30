mod commits;
mod tests_miner;

use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

use commits::{AggregateConfig, HarvestConfig, run_aggregate, run_harvest};
use tests_miner::{AggregateTestsConfig, MineTestsConfig, run_aggregate_tests, run_mine_tests};

fn usage() -> &'static str {
    "repo-miner v0.3.0 — Pure-Rust Commit & Test-Case Census Miner

Usage:
  repo-miner commits --repo <PATH> --paths <P1,P2> --out <DIR>
                     [--compare-path <P>] [--compare-since <YYYY-MM-DD>]
                     [--export-jsonl <unported|all-main|fix-and-bug|non-feature>] [--fetch-jira]
                     [--jira-cache <DIR>] [--split-batches <N>]
                     [--max-diff-bytes <N>] [--max-desc-chars <N>]

  repo-miner aggregate-commits --input <commits_enriched.jsonl> --verdicts-dir <DIR> --out <DIR>
                               [--repo-name <NAME>] [--module <NAME>]
                               [--compare-target <NAME>] [--model <NAME>]

  repo-miner tests --repo <PATH> --paths <P1,P2> --out <DIR>
                   [--repo-name <NAME>] [--module <NAME>]
                   [--split-batches <N>] [--max-body-bytes <N>]

  repo-miner aggregate-tests --input <tests_extracted.jsonl> --verdicts-dir <DIR> --out <DIR>
                             [--model <NAME>]"
}

fn parse_commits(args: &[String]) -> Result<HarvestConfig, String> {
    let mut repo: Option<PathBuf> = None;
    let mut paths: Vec<String> = Vec::new();
    let mut compare_path: Option<String> = None;
    let mut compare_since: Option<String> = None;
    let mut out_dir: Option<PathBuf> = None;
    let mut export_jsonl: Option<String> = None;
    let mut max_diff_bytes: usize = 3500;
    let mut fetch_jira = false;
    let mut jira_cache = PathBuf::from(".jira_cache");
    let mut max_desc_chars: usize = 1600;
    let mut split_batches: Option<usize> = None;

    let mut i = 0;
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
            "--export-jsonl" => {
                i += 1;
                let mode = args
                    .get(i)
                    .ok_or("--export-jsonl requires unported, all-main, fix-and-bug, or non-feature")?
                    .clone();
                if mode != "unported"
                    && mode != "all-main"
                    && mode != "fix-and-bug"
                    && mode != "non-feature"
                {
                    return Err(
                        "--export-jsonl must be 'unported', 'all-main', 'fix-and-bug', or 'non-feature'"
                            .to_string(),
                    );
                }
                export_jsonl = Some(mode);
            }
            "--max-diff-bytes" => {
                i += 1;
                max_diff_bytes = args
                    .get(i)
                    .ok_or("--max-diff-bytes requires a number")?
                    .parse::<usize>()
                    .map_err(|e| format!("Invalid --max-diff-bytes: {e}"))?;
            }
            "--fetch-jira" => fetch_jira = true,
            "--jira-cache" => {
                i += 1;
                jira_cache = PathBuf::from(args.get(i).ok_or("--jira-cache requires a value")?);
            }
            "--max-desc-chars" => {
                i += 1;
                max_desc_chars = args
                    .get(i)
                    .ok_or("--max-desc-chars requires a number")?
                    .parse::<usize>()
                    .map_err(|e| format!("Invalid --max-desc-chars: {e}"))?;
            }
            "--split-batches" => {
                i += 1;
                let n = args
                    .get(i)
                    .ok_or("--split-batches requires a positive integer")?
                    .parse::<usize>()
                    .map_err(|e| format!("Invalid --split-batches: {e}"))?;
                if n == 0 {
                    return Err("--split-batches must be > 0".to_string());
                }
                split_batches = Some(n);
            }
            "-h" | "--help" => return Err(usage().to_string()),
            other => return Err(format!("Unknown argument: {other}\n\n{}", usage())),
        }
        i += 1;
    }

    if paths.is_empty() {
        return Err(format!("--paths must be non-empty\n\n{}", usage()));
    }

    Ok(HarvestConfig {
        repo: repo.ok_or_else(|| format!("--repo is required\n\n{}", usage()))?,
        paths,
        compare_path,
        compare_since,
        out_dir: out_dir.ok_or_else(|| format!("--out is required\n\n{}", usage()))?,
        export_jsonl,
        max_diff_bytes,
        fetch_jira,
        jira_cache,
        max_desc_chars,
        split_batches,
    })
}

fn parse_aggregate_commits(args: &[String]) -> Result<AggregateConfig, String> {
    let mut input_jsonl: Option<PathBuf> = None;
    let mut verdicts_dir: Option<PathBuf> = None;
    let mut out_dir: Option<PathBuf> = None;
    let mut model_name = "flash".to_string();
    let mut repo_name = String::new();
    let mut module_name = String::new();
    let mut compare_target = String::new();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--input" => {
                i += 1;
                input_jsonl = Some(PathBuf::from(args.get(i).ok_or("--input requires a value")?));
            }
            "--verdicts-dir" => {
                i += 1;
                verdicts_dir = Some(PathBuf::from(
                    args.get(i).ok_or("--verdicts-dir requires a value")?,
                ));
            }
            "--out" => {
                i += 1;
                out_dir = Some(PathBuf::from(args.get(i).ok_or("--out requires a value")?));
            }
            "--model" => {
                i += 1;
                model_name = args.get(i).ok_or("--model requires a value")?.clone();
            }
            "--repo-name" => {
                i += 1;
                repo_name = args.get(i).ok_or("--repo-name requires a value")?.clone();
            }
            "--module" => {
                i += 1;
                module_name = args.get(i).ok_or("--module requires a value")?.clone();
            }
            "--compare-target" => {
                i += 1;
                compare_target = args
                    .get(i)
                    .ok_or("--compare-target requires a value")?
                    .clone();
            }
            "-h" | "--help" => return Err(usage().to_string()),
            other => return Err(format!("Unknown argument: {other}\n\n{}", usage())),
        }
        i += 1;
    }

    Ok(AggregateConfig {
        input_jsonl: input_jsonl.ok_or_else(|| format!("--input is required\n\n{}", usage()))?,
        verdicts_dir: verdicts_dir
            .ok_or_else(|| format!("--verdicts-dir is required\n\n{}", usage()))?,
        out_dir: out_dir.ok_or_else(|| format!("--out is required\n\n{}", usage()))?,
        model_name,
        repo_name,
        module_name,
        compare_target,
    })
}

fn parse_mine_tests(args: &[String]) -> Result<MineTestsConfig, String> {
    let mut repo: Option<PathBuf> = None;
    let mut paths: Vec<String> = Vec::new();
    let mut out_dir: Option<PathBuf> = None;
    let mut repo_name = String::new();
    let mut module_name = String::new();
    let mut max_body_bytes: usize = 1600;
    let mut split_batches: Option<usize> = None;

    let mut i = 0;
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
            "--out" => {
                i += 1;
                out_dir = Some(PathBuf::from(args.get(i).ok_or("--out requires a value")?));
            }
            "--repo-name" => {
                i += 1;
                repo_name = args.get(i).ok_or("--repo-name requires a value")?.clone();
            }
            "--module" => {
                i += 1;
                module_name = args.get(i).ok_or("--module requires a value")?.clone();
            }
            "--max-body-bytes" => {
                i += 1;
                max_body_bytes = args
                    .get(i)
                    .ok_or("--max-body-bytes requires a number")?
                    .parse::<usize>()
                    .map_err(|e| format!("Invalid --max-body-bytes: {e}"))?;
            }
            "--split-batches" => {
                i += 1;
                let n = args
                    .get(i)
                    .ok_or("--split-batches requires a positive integer")?
                    .parse::<usize>()
                    .map_err(|e| format!("Invalid --split-batches: {e}"))?;
                if n == 0 {
                    return Err("--split-batches must be > 0".to_string());
                }
                split_batches = Some(n);
            }
            "-h" | "--help" => return Err(usage().to_string()),
            other => return Err(format!("Unknown argument: {other}\n\n{}", usage())),
        }
        i += 1;
    }

    if paths.is_empty() {
        return Err(format!("--paths must be non-empty\n\n{}", usage()));
    }
    let repo_path = repo.ok_or_else(|| format!("--repo is required\n\n{}", usage()))?;
    if repo_name.is_empty() {
        repo_name = repo_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("repo")
            .to_string();
    }
    if module_name.is_empty() {
        module_name = paths[0].clone();
    }

    Ok(MineTestsConfig {
        repo: repo_path,
        paths,
        out_dir: out_dir.ok_or_else(|| format!("--out is required\n\n{}", usage()))?,
        repo_name,
        module_name,
        max_body_bytes,
        split_batches,
    })
}

fn parse_aggregate_tests(args: &[String]) -> Result<AggregateTestsConfig, String> {
    let mut input_jsonl: Option<PathBuf> = None;
    let mut verdicts_dir: Option<PathBuf> = None;
    let mut out_dir: Option<PathBuf> = None;
    let mut model_name = "flash".to_string();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--input" => {
                i += 1;
                input_jsonl = Some(PathBuf::from(args.get(i).ok_or("--input requires a value")?));
            }
            "--verdicts-dir" => {
                i += 1;
                verdicts_dir = Some(PathBuf::from(
                    args.get(i).ok_or("--verdicts-dir requires a value")?,
                ));
            }
            "--out" => {
                i += 1;
                out_dir = Some(PathBuf::from(args.get(i).ok_or("--out requires a value")?));
            }
            "--model" => {
                i += 1;
                model_name = args.get(i).ok_or("--model requires a value")?.clone();
            }
            "-h" | "--help" => return Err(usage().to_string()),
            other => return Err(format!("Unknown argument: {other}\n\n{}", usage())),
        }
        i += 1;
    }

    Ok(AggregateTestsConfig {
        input_jsonl: input_jsonl.ok_or_else(|| format!("--input is required\n\n{}", usage()))?,
        verdicts_dir: verdicts_dir
            .ok_or_else(|| format!("--verdicts-dir is required\n\n{}", usage()))?,
        out_dir: out_dir.ok_or_else(|| format!("--out is required\n\n{}", usage()))?,
        model_name,
    })
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 || args[1] == "-h" || args[1] == "--help" {
        eprintln!("{}", usage());
        return ExitCode::FAILURE;
    }

    let sub = args[1].as_str();
    let rest = &args[2..];

    let result = match sub {
        "commits" => parse_commits(rest).and_then(|c| run_harvest(&c)),
        "aggregate-commits" => parse_aggregate_commits(rest).and_then(|c| run_aggregate(&c)),
        "tests" => parse_mine_tests(rest).and_then(|c| run_mine_tests(&c)),
        "aggregate-tests" => parse_aggregate_tests(rest).and_then(|c| run_aggregate_tests(&c)),
        other => Err(format!("Unknown subcommand '{other}'\n\n{}", usage())),
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("{err}");
            ExitCode::FAILURE
        }
    }
}
