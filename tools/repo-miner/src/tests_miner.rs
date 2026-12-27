use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

pub const TEST_CLUSTER_ORDER: &[&str] = &[
    "data_loss_and_checkpoint_durability",
    "state_correctness_and_semantics",
    "rescale_and_recovery",
    "concurrency_cancellation_and_lifecycle",
    "memory_and_resource_management",
    "performance_and_config",
];

pub const PORTABILITY_VALUES: &[&str] = &["must_have", "recommended", "engine_specific"];

#[derive(Debug, Clone)]
pub struct MineTestsConfig {
    pub repo: PathBuf,
    pub paths: Vec<String>,
    pub out_dir: PathBuf,
    pub repo_name: String,
    pub module_name: String,
    pub max_body_bytes: usize,
    pub split_batches: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct AggregateTestsConfig {
    pub input_jsonl: PathBuf,
    pub verdicts_dir: PathBuf,
    pub out_dir: PathBuf,
    pub model_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractedTest {
    pub test_id: String,
    pub repo: String,
    pub module: String,
    pub test_file: String,
    pub test_class: String,
    pub method_name: String,
    pub line_start: usize,
    pub line_end: usize,
    pub annotations: Vec<String>,
    pub jira_refs: Vec<String>,
    pub javadoc: String,
    pub body: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TestVerdictBatch {
    pub items: Vec<TestVerdict>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TestVerdict {
    pub test_id: String,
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergedTestVerdict {
    pub test_id: String,
    pub repo: String,
    pub module: String,
    pub test_file: String,
    pub test_class: String,
    pub method_name: String,
    pub line_start: usize,
    pub line_end: usize,
    pub primary_cluster: String,
    pub labels: Vec<String>,
    pub portability: String,
    pub invariant_tested: String,
    pub failure_prevented: String,
    pub related_jira: String,
    pub evidence_quote: String,
    pub confidence: String,
}

pub fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}\n... [truncated at {} bytes]", &s[..end], end)
}

pub fn extract_all_jiras(text: &str) -> Vec<String> {
    let upper = text.to_ascii_uppercase();
    let bytes = upper.as_bytes();
    let mut found = BTreeSet::new();
    let mut pos = 0;
    while let Some(rel) = upper[pos..].find("FLINK-") {
        let start = pos + rel + 6;
        let digits: String = bytes[start..]
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .map(|&b| b as char)
            .collect();
        if !digits.is_empty() {
            found.insert(format!("FLINK-{digits}"));
            pos = start + digits.len();
        } else {
            pos = start;
        }
    }
    found.into_iter().collect()
}

fn is_test_annotation(trimmed: &str) -> bool {
    let t = trimmed.trim();
    t == "@Test"
        || t.starts_with("@Test(")
        || t.starts_with("@Test ")
        || t == "@ParameterizedTest"
        || t.starts_with("@ParameterizedTest(")
        || t == "@TestTemplate"
        || t.starts_with("@TestTemplate(")
        || t == "@RepeatedTest"
        || t.starts_with("@RepeatedTest(")
        || t == "@org.junit.Test"
        || t.starts_with("@org.junit.Test(")
        || t == "@org.junit.jupiter.api.Test"
}

fn extract_method_name(sig: &str) -> Option<String> {
    let paren_idx = sig.find('(')?;
    let before = sig[..paren_idx].trim();
    let name = before.split_whitespace().last()?;
    let clean = name.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '$');
    if clean.is_empty() {
        None
    } else {
        Some(clean.to_string())
    }
}

/// Counts net brace depth change in a Java line, ignoring strings, char literals, and comments.
fn brace_delta(line: &str, in_block_comment: &mut bool) -> (i32, bool) {
    let bytes = line.as_bytes();
    let mut i = 0;
    let mut delta = 0i32;
    let mut saw_open = false;
    let mut in_str = false;
    let mut in_char = false;

    while i < bytes.len() {
        if *in_block_comment {
            if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                *in_block_comment = false;
                i += 2;
                continue;
            }
            i += 1;
            continue;
        }
        if in_str {
            if bytes[i] == b'\\' {
                i += 2;
                continue;
            }
            if bytes[i] == b'"' {
                in_str = false;
            }
            i += 1;
            continue;
        }
        if in_char {
            if bytes[i] == b'\\' {
                i += 2;
                continue;
            }
            if bytes[i] == b'\'' {
                in_char = false;
            }
            i += 1;
            continue;
        }

        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'/' {
            break;
        }
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            *in_block_comment = true;
            i += 2;
            continue;
        }
        match bytes[i] {
            b'"' => in_str = true,
            b'\'' => in_char = true,
            b'{' => {
                delta += 1;
                saw_open = true;
            }
            b'}' => delta -= 1,
            _ => {}
        }
        i += 1;
    }
    (delta, saw_open)
}

fn collect_preceding_javadoc(lines: &[&str], ann_line_idx: usize) -> String {
    if ann_line_idx == 0 {
        return String::new();
    }
    let mut j = ann_line_idx;
    while j > 0 {
        let prev = lines[j - 1].trim();
        if prev.is_empty() || prev.starts_with('@') {
            j -= 1;
            continue;
        }
        if prev.ends_with("*/") || prev.starts_with("//") {
            break;
        }
        return String::new();
    }
    if j == 0 {
        return String::new();
    }
    let end = j;
    let mut start = end;
    if lines[end - 1].trim().starts_with("//") {
        while start > 0 && lines[start - 1].trim().starts_with("//") {
            start -= 1;
        }
    } else if lines[end - 1].trim().ends_with("*/") {
        while start > 0 {
            start -= 1;
            if lines[start].trim().starts_with("/*") {
                break;
            }
        }
    } else {
        return String::new();
    }
    lines[start..end]
        .iter()
        .map(|l| l.trim())
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn extract_java_tests(
    source: &str,
    rel_file: &str,
    repo: &str,
    module: &str,
    max_body_bytes: usize,
) -> Vec<ExtractedTest> {
    let lines: Vec<&str> = source.lines().collect();
    let test_class = Path::new(rel_file)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("UnknownTest")
        .to_string();

    let mut out = Vec::new();
    let mut seen_methods: HashMap<String, usize> = HashMap::new();
    let mut i = 0;

    while i < lines.len() {
        let trimmed = lines[i].trim();
        if !is_test_annotation(trimmed) {
            i += 1;
            continue;
        }

        let ann_start = i;
        let javadoc = collect_preceding_javadoc(&lines, ann_start);
        let mut annotations = Vec::new();

        // Collect all stacked annotations before method signature
        let mut sig_start = i;
        while sig_start < lines.len() {
            let t = lines[sig_start].trim();
            if t.starts_with('@') {
                annotations.push(t.to_string());
                // Handle multi-line annotation arguments e.g. @Test(expected = ...)
                let mut open_p = t.matches('(').count() as i32 - t.matches(')').count() as i32;
                sig_start += 1;
                while open_p > 0 && sig_start < lines.len() {
                    let cont = lines[sig_start].trim();
                    annotations.push(cont.to_string());
                    open_p += cont.matches('(').count() as i32 - cont.matches(')').count() as i32;
                    sig_start += 1;
                }
            } else if t.is_empty() || t.starts_with("//") || t.starts_with("/*") || t.starts_with('*') {
                sig_start += 1;
            } else {
                break;
            }
        }

        if sig_start >= lines.len() {
            break;
        }

        // Accumulate signature until opening '{' (or ';' for abstract methods)
        let mut sig_buf = String::new();
        let mut brace_line = sig_start;
        let mut found_open_brace = false;
        let mut depth = 0i32;
        let mut in_block_comment = false;

        while brace_line < lines.len() {
            let l = lines[brace_line];
            sig_buf.push(' ');
            sig_buf.push_str(l.trim());
            let (d, saw_open) = brace_delta(l, &mut in_block_comment);
            depth += d;
            if saw_open {
                found_open_brace = true;
                break;
            }
            if l.trim().ends_with(';') {
                break;
            }
            brace_line += 1;
        }

        let Some(method_name) = extract_method_name(&sig_buf) else {
            i = sig_start + 1;
            continue;
        };

        let mut end_line = brace_line;
        if found_open_brace {
            while depth > 0 && end_line + 1 < lines.len() {
                end_line += 1;
                let (d, _) = brace_delta(lines[end_line], &mut in_block_comment);
                depth += d;
            }
        }

        let raw_body = lines[ann_start..=end_line].join("\n");
        let mut jira_source = String::new();
        jira_source.push_str(&javadoc);
        jira_source.push('\n');
        jira_source.push_str(&raw_body);
        let jira_refs = extract_all_jiras(&jira_source);

        let count = seen_methods.entry(method_name.clone()).or_insert(0);
        *count += 1;
        let test_id = if *count == 1 {
            format!("{test_class}#{method_name}")
        } else {
            format!("{test_class}#{method_name}_{}", *count)
        };

        out.push(ExtractedTest {
            test_id,
            repo: repo.to_string(),
            module: module.to_string(),
            test_file: rel_file.to_string(),
            test_class: test_class.clone(),
            method_name,
            line_start: ann_start + 1,
            line_end: end_line + 1,
            annotations,
            jira_refs,
            javadoc: truncate_utf8(&javadoc, 400),
            body: truncate_utf8(&raw_body, max_body_bytes),
        });

        i = end_line + 1;
    }

    out
}

fn collect_java_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    if !dir.exists() {
        return Ok(());
    }
    if dir.is_file() {
        if dir.extension().and_then(|s| s.to_str()) == Some("java") {
            out.push(dir.to_path_buf());
        }
        return Ok(());
    }
    let entries = fs::read_dir(dir)
        .map_err(|e| format!("Cannot read directory {}: {e}", dir.display()))?;
    for entry in entries {
        let path = entry.map_err(|e| e.to_string())?.path();
        if path.is_dir() {
            collect_java_files(&path, out)?;
        } else if path.extension().and_then(|s| s.to_str()) == Some("java") {
            out.push(path);
        }
    }
    Ok(())
}

pub fn run_mine_tests(cfg: &MineTestsConfig) -> Result<(), String> {
    let mut java_files = Vec::new();
    for p in &cfg.paths {
        let full = cfg.repo.join(p);
        collect_java_files(&full, &mut java_files)?;
    }
    java_files.sort();

    let mut extracted = Vec::new();
    let mut files_with_tests = 0usize;
    let mut class_counts: BTreeMap<String, usize> = BTreeMap::new();

    for path in &java_files {
        let rel = path
            .strip_prefix(&cfg.repo)
            .unwrap_or(path)
            .to_string_lossy()
            .to_string();
        let src = fs::read_to_string(path)
            .map_err(|e| format!("Cannot read {}: {e}", path.display()))?;
        let found = extract_java_tests(
            &src,
            &rel,
            &cfg.repo_name,
            &cfg.module_name,
            cfg.max_body_bytes,
        );
        if !found.is_empty() {
            files_with_tests += 1;
            let cls = found[0].test_class.clone();
            *class_counts.entry(cls).or_insert(0) += found.len();
            extracted.extend(found);
        }
    }

    fs::create_dir_all(&cfg.out_dir)
        .map_err(|e| format!("Cannot create {}: {e}", cfg.out_dir.display()))?;

    let jsonl_path = cfg.out_dir.join("tests_extracted.jsonl");
    let mut jf = fs::File::create(&jsonl_path).map_err(|e| e.to_string())?;
    for t in &extracted {
        let line = serde_json::to_string(t).map_err(|e| e.to_string())?;
        writeln!(jf, "{line}").map_err(|e| e.to_string())?;
    }

    let tsv_path = cfg.out_dir.join("tests_census.tsv");
    let mut tf = fs::File::create(&tsv_path).map_err(|e| e.to_string())?;
    writeln!(
        tf,
        "test_id\ttest_class\tmethod_name\tline_start\tline_end\tjira_refs\ttest_file"
    )
    .map_err(|e| e.to_string())?;
    for t in &extracted {
        writeln!(
            tf,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}",
            t.test_id,
            t.test_class,
            t.method_name,
            t.line_start,
            t.line_end,
            if t.jira_refs.is_empty() {
                "-".to_string()
            } else {
                t.jira_refs.join(",")
            },
            t.test_file
        )
        .map_err(|e| e.to_string())?;
    }

    let mut batch_count = 0usize;
    if let Some(batch_size) = cfg.split_batches {
        let batch_dir = cfg.out_dir.join("test_batches");
        fs::create_dir_all(&batch_dir).map_err(|e| e.to_string())?;
        for (idx, chunk) in extracted.chunks(batch_size).enumerate() {
            let bp = batch_dir.join(format!("batch_{}.jsonl", idx + 1));
            let mut bf = fs::File::create(&bp).map_err(|e| e.to_string())?;
            for t in chunk {
                let line = serde_json::to_string(t).map_err(|e| e.to_string())?;
                writeln!(bf, "{line}").map_err(|e| e.to_string())?;
            }
            batch_count += 1;
        }
    }

    let with_jira = extracted.iter().filter(|t| !t.jira_refs.is_empty()).count();
    let receipt_path = cfg.out_dir.join("TEST_RECEIPT.md");
    let mut r = fs::File::create(&receipt_path).map_err(|e| e.to_string())?;
    writeln!(
        r,
        "---\ntitle: \"Test Case Census Receipt ({})\"\ncategory: experiment\nflink_versions: [\"2.5-SNAPSHOT\"]\nstatus: verified\nlast_verified: 2026-12-27\ntags: [experiment, test-census, repo-miner]\n---\n",
        cfg.module_name
    )
    .map_err(|e| e.to_string())?;
    writeln!(r, "# Test Case Census Receipt (100% Pure Rust)\n").map_err(|e| e.to_string())?;
    writeln!(
        r,
        "- **Scope:** repo=`{}`, module=`{}`",
        cfg.repo_name, cfg.module_name
    )
    .map_err(|e| e.to_string())?;
    writeln!(r, "- **Paths scanned:** `{}`", cfg.paths.join(", ")).map_err(|e| e.to_string())?;
    writeln!(
        r,
        "- **Java files scanned:** **{}** (**{}** contain `@Test` methods)",
        java_files.len(),
        files_with_tests
    )
    .map_err(|e| e.to_string())?;
    writeln!(
        r,
        "- **Total `@Test` / `@ParameterizedTest` methods extracted:** **{}** (**{}** reference `FLINK-*` JIRAs)",
        extracted.len(),
        with_jira
    )
    .map_err(|e| e.to_string())?;
    if batch_count > 0 {
        writeln!(r, "- **Batches written:** **{}** (`test_batches/batch_*.jsonl`)", batch_count)
            .map_err(|e| e.to_string())?;
    }
    writeln!(r, "\n## Test Methods by Class\n").map_err(|e| e.to_string())?;
    writeln!(r, "| Test Class | Methods |").map_err(|e| e.to_string())?;
    writeln!(r, "|---|---:|").map_err(|e| e.to_string())?;
    let mut sorted_classes: Vec<(&String, &usize)> = class_counts.iter().collect();
    sorted_classes.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
    for (cls, cnt) in sorted_classes {
        writeln!(r, "| `{cls}` | {cnt} |").map_err(|e| e.to_string())?;
    }

    println!(
        "Test census complete: java_files={}, files_with_tests={}, total_tests={}, with_jira={}, batches={} -> {}",
        java_files.len(),
        files_with_tests,
        extracted.len(),
        with_jira,
        batch_count,
        receipt_path.display()
    );
    Ok(())
}

pub fn run_aggregate_tests(cfg: &AggregateTestsConfig) -> Result<(), String> {
    let raw = fs::read_to_string(&cfg.input_jsonl)
        .map_err(|e| format!("Cannot read {}: {e}", cfg.input_jsonl.display()))?;
    let mut harvested: Vec<ExtractedTest> = Vec::new();
    for line in raw.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let t: ExtractedTest = serde_json::from_str(line)
            .map_err(|e| format!("Invalid JSONL in {}: {e}", cfg.input_jsonl.display()))?;
        harvested.push(t);
    }

    let mut verdicts: HashMap<String, TestVerdict> = HashMap::new();
    for entry in fs::read_dir(&cfg.verdicts_dir)
        .map_err(|e| format!("Cannot read {}: {e}", cfg.verdicts_dir.display()))?
    {
        let path = entry.map_err(|e| e.to_string())?.path();
        if path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let text = fs::read_to_string(&path).map_err(|e| e.to_string())?;
        let batch: TestVerdictBatch = serde_json::from_str(&text)
            .map_err(|e| format!("Invalid test verdict JSON in {}: {e}", path.display()))?;
        for item in batch.items {
            if item.evidence_quote.trim().is_empty() {
                return Err(format!(
                    "Empty evidence_quote for test {} in {}",
                    item.test_id,
                    path.display()
                ));
            }
            if !TEST_CLUSTER_ORDER.contains(&item.primary_cluster.as_str()) {
                return Err(format!(
                    "Unknown test cluster '{}' for {}",
                    item.primary_cluster, item.test_id
                ));
            }
            if !PORTABILITY_VALUES.contains(&item.portability.as_str()) {
                return Err(format!(
                    "Unknown portability '{}' for {}",
                    item.portability, item.test_id
                ));
            }
            verdicts.insert(item.test_id.clone(), item);
        }
    }

    let missing: Vec<&str> = harvested
        .iter()
        .filter(|h| !verdicts.contains_key(&h.test_id))
        .map(|h| h.test_id.as_str())
        .collect();
    if !missing.is_empty() {
        return Err(format!(
            "Test accounting failure: missing {} tests in verdicts (first 10): {:?}",
            missing.len(),
            &missing[..missing.len().min(10)]
        ));
    }

    let mut merged: Vec<MergedTestVerdict> = Vec::with_capacity(harvested.len());
    for h in &harvested {
        let v = &verdicts[&h.test_id];
        let jira = if !v.related_jira.trim().is_empty() && v.related_jira != "-" {
            v.related_jira.clone()
        } else if !h.jira_refs.is_empty() {
            h.jira_refs.join(",")
        } else {
            "-".to_string()
        };
        merged.push(MergedTestVerdict {
            test_id: h.test_id.clone(),
            repo: h.repo.clone(),
            module: h.module.clone(),
            test_file: h.test_file.clone(),
            test_class: h.test_class.clone(),
            method_name: h.method_name.clone(),
            line_start: h.line_start,
            line_end: h.line_end,
            primary_cluster: v.primary_cluster.clone(),
            labels: v.labels.clone(),
            portability: v.portability.clone(),
            invariant_tested: v.invariant_tested.clone(),
            failure_prevented: v.failure_prevented.clone(),
            related_jira: jira,
            evidence_quote: v.evidence_quote.clone(),
            confidence: v.confidence.clone(),
        });
    }

    fs::create_dir_all(&cfg.out_dir).map_err(|e| e.to_string())?;
    let jsonl_out = cfg.out_dir.join("classified_tests.jsonl");
    let mut jf = fs::File::create(&jsonl_out).map_err(|e| e.to_string())?;
    for m in &merged {
        let line = serde_json::to_string(m).map_err(|e| e.to_string())?;
        writeln!(jf, "{line}").map_err(|e| e.to_string())?;
    }

    let mut by_cluster: BTreeMap<&str, Vec<&MergedTestVerdict>> = BTreeMap::new();
    for cl in TEST_CLUSTER_ORDER {
        by_cluster.insert(cl, Vec::new());
    }
    for m in &merged {
        if let Some(v) = by_cluster.get_mut(m.primary_cluster.as_str()) {
            v.push(m);
        }
    }

    let must_have_total = merged.iter().filter(|m| m.portability == "must_have").count();
    let rec_total = merged
        .iter()
        .filter(|m| m.portability == "recommended")
        .count();
    let eng_total = merged
        .iter()
        .filter(|m| m.portability == "engine_specific")
        .count();

    let report_path = cfg.out_dir.join("TEST_BLUEPRINT.md");
    let mut r = fs::File::create(&report_path).map_err(|e| e.to_string())?;
    writeln!(
        r,
        "---\ntitle: \"StateBackend Conformance & Regression Test Blueprint ({} Tests)\"\ncategory: experiment\nflink_versions: [\"2.5-SNAPSHOT\"]\nstatus: verified\nlast_verified: 2026-12-27\ntags: [experiment, test-blueprint, lancedb, repo-miner]\n---\n",
        merged.len()
    )
    .map_err(|e| e.to_string())?;
    writeln!(r, "# StateBackend Conformance & Regression Test Blueprint\n")
        .map_err(|e| e.to_string())?;
    writeln!(
        r,
        "- **Tests classified:** **{} / {} (100.0% accounted)**",
        merged.len(),
        harvested.len()
    )
    .map_err(|e| e.to_string())?;
    writeln!(
        r,
        "- **Portability to new StateBackends:** **{} `must_have`**, **{} `recommended`**, **{} `engine_specific`**",
        must_have_total, rec_total, eng_total
    )
    .map_err(|e| e.to_string())?;
    writeln!(r, "- **Classifier model:** `{}`\n", cfg.model_name).map_err(|e| e.to_string())?;

    writeln!(r, "## Cluster Summary\n").map_err(|e| e.to_string())?;
    writeln!(r, "| Cluster | Total | `must_have` | `recommended` | `engine_specific` |")
        .map_err(|e| e.to_string())?;
    writeln!(r, "|---|---:|---:|---:|---:|").map_err(|e| e.to_string())?;
    for cl in TEST_CLUSTER_ORDER {
        let items = &by_cluster[cl];
        let mh = items.iter().filter(|x| x.portability == "must_have").count();
        let rec = items
            .iter()
            .filter(|x| x.portability == "recommended")
            .count();
        let eng = items
            .iter()
            .filter(|x| x.portability == "engine_specific")
            .count();
        writeln!(r, "| `{cl}` | {} | {mh} | {rec} | {eng} |", items.len())
            .map_err(|e| e.to_string())?;
    }
    writeln!(
        r,
        "| **TOTAL** | **{}** | **{}** | **{}** | **{}** |\n",
        merged.len(),
        must_have_total,
        rec_total,
        eng_total
    )
    .map_err(|e| e.to_string())?;

    for cl in TEST_CLUSTER_ORDER {
        let items = &by_cluster[cl];
        if items.is_empty() {
            continue;
        }
        writeln!(r, "## Cluster: `{cl}` ({})\n", items.len()).map_err(|e| e.to_string())?;
        writeln!(
            r,
            "| Test ID | Portability | JIRA | Invariant Tested | Failure Prevented | Evidence |"
        )
        .map_err(|e| e.to_string())?;
        writeln!(r, "|---|---|---|---|---|---|").map_err(|e| e.to_string())?;
        for m in items {
            let inv = m.invariant_tested.replace('|', "\\|");
            let fp = m.failure_prevented.replace('|', "\\|");
            let eq = m.evidence_quote.replace('|', "\\|").replace('\n', " ");
            writeln!(
                r,
                "| `{}` | `{}` | {} | {inv} | {fp} | `{eq}` |",
                m.test_id, m.portability, m.related_jira
            )
            .map_err(|e| e.to_string())?;
        }
        writeln!(r).map_err(|e| e.to_string())?;
    }

    println!(
        "Aggregated {}/{} tests (must_have={}, recommended={}, engine_specific={}) -> {}",
        merged.len(),
        harvested.len(),
        must_have_total,
        rec_total,
        eng_total,
        report_path.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_junit4_and_junit5_test_methods_with_braces_in_strings() {
        let java = r#"
package org.apache.flink.state.rocksdb;

class SampleRocksDBTest {
    /** Regression test for FLINK-38574 delayed checkpoint notification. */
    @Test
    void testDelayedConfirmationDoesNotReuseDeletedSst() throws Exception {
        String s = "fake { brace } inside string";
        if (s.length() > 0) {
            assertTrue(true);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testRescaleIngest(boolean useDelete) {
        // See FLINK-38415
        runTest(useDelete);
    }
}
"#;
        let tests = extract_java_tests(
            java,
            "src/test/java/SampleRocksDBTest.java",
            "apache/flink",
            "flink-statebackend-rocksdb",
            2000,
        );
        assert_eq!(tests.len(), 2);
        assert_eq!(
            tests[0].test_id,
            "SampleRocksDBTest#testDelayedConfirmationDoesNotReuseDeletedSst"
        );
        assert_eq!(tests[0].jira_refs, vec!["FLINK-38574"]);
        assert!(tests[0].body.contains("assertTrue(true)"));
        assert_eq!(tests[1].test_id, "SampleRocksDBTest#testRescaleIngest");
        assert_eq!(tests[1].jira_refs, vec!["FLINK-38415"]);
        assert!(tests[1].body.contains("runTest(useDelete)"));
    }
}
