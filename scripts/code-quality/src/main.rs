mod complexity;

use std::collections::BTreeMap;
use std::env;
use std::ffi::OsStr;
use std::fmt;
use std::fs;
use std::path::Path;
use std::process::{Command, ExitCode};

const MAX_LINES: usize = 500;
const MAX_COMPLEXITY: usize = 15;
const BASELINE_PATH: &str = "scripts/code-quality/baseline.tsv";
const BASELINE: &str = include_str!("../baseline.tsv");
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Clone, Debug, Ord, PartialOrd, Eq, PartialEq)]
enum Limit {
    Lines,
    Complexity,
}

impl Limit {
    fn default_max(&self) -> usize {
        match self {
            Self::Lines => MAX_LINES,
            Self::Complexity => MAX_COMPLEXITY,
        }
    }
}

impl fmt::Display for Limit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Lines => "lines",
            Self::Complexity => "complexity",
        })
    }
}

#[derive(Clone, Debug, Ord, PartialOrd, Eq, PartialEq)]
struct Entry {
    limit: Limit,
    path: String,
    item: String,
}

type Baseline = BTreeMap<Entry, usize>;

struct Measurement {
    value: usize,
    line: usize,
}

fn main() -> ExitCode {
    match run() {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(err) => {
            eprintln!("Code quality check failed: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<bool> {
    let flags: Vec<_> = env::args().skip(1).collect();
    let files_only = flags == ["--files-only"];
    let print_baseline = flags == ["--print-baseline"];
    if !flags.is_empty() && !files_only && !print_baseline {
        return Err("expected --files-only or --print-baseline".into());
    }
    let (measured, files) = measure(files_only)?;
    if print_baseline {
        print_baseline_entries(&measured);
        return Ok(true);
    }
    let baseline = parse_baseline(BASELINE)?;
    let mut passed = check_limits(&measured, &baseline, files_only);
    if let Some(reference) =
        env::var_os("STRATA_QUALITY_BASE_REF").filter(|value| !value.is_empty())
    {
        passed &= check_baseline_changes(&baseline, &reference)?;
    }
    if passed {
        println!("Quality gate passed ({files} source files, {MAX_LINES} lines per file).");
        if !files_only {
            println!("Rust cyclomatic complexity ceiling: {MAX_COMPLEXITY}.");
        }
    }
    Ok(passed)
}

fn measure(files_only: bool) -> Result<(BTreeMap<Entry, Measurement>, usize)> {
    let listed = output(Command::new("git").args([
        "ls-files",
        "-z",
        "--deduplicate",
        "--cached",
        "--others",
        "--exclude-standard",
    ]))?;
    let listed = String::from_utf8(listed)?;
    let mut measured = BTreeMap::new();
    let mut files = 0;
    for path in listed.split_terminator('\0').filter(|path| is_source(path)) {
        let source = match fs::read_to_string(path) {
            Ok(source) => source,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(format!("{path}: {err}").into()),
        };
        files += 1;
        let lines = source.lines().count();
        if lines > MAX_LINES {
            measured.insert(
                Entry {
                    limit: Limit::Lines,
                    path: path.to_owned(),
                    item: String::new(),
                },
                Measurement {
                    value: lines,
                    line: 1,
                },
            );
        }
        if !files_only
            && Path::new(path)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("rs"))
        {
            measure_rust(path, &source, &mut measured)?;
        }
    }
    Ok((measured, files))
}

fn is_source(path: &str) -> bool {
    matches!(
        Path::new(path)
            .extension()
            .and_then(OsStr::to_str)
            .map(str::to_ascii_lowercase)
            .as_deref(),
        Some(
            "rs" | "py"
                | "sh"
                | "proto"
                | "html"
                | "css"
                | "js"
                | "mjs"
                | "cjs"
                | "jsx"
                | "ts"
                | "tsx"
                | "go"
                | "java"
                | "kt"
                | "cs"
        )
    )
}

fn measure_rust(
    path: &str,
    source: &str,
    measured: &mut BTreeMap<Entry, Measurement>,
) -> Result<()> {
    let functions = complexity::functions(source)
        .map_err(|err| format!("{path}:{}: {err}", err.span().start().line))?;
    let mut occurrences = BTreeMap::new();
    for function in functions {
        let occurrence = occurrences.entry(function.name.clone()).or_insert(0);
        *occurrence += 1;
        if function.score > MAX_COMPLEXITY {
            let item = if *occurrence == 1 {
                function.name
            } else {
                format!("{}#{occurrence}", function.name)
            };
            measured.insert(
                Entry {
                    limit: Limit::Complexity,
                    path: path.to_owned(),
                    item,
                },
                Measurement {
                    value: function.score,
                    line: function.line,
                },
            );
        }
    }
    Ok(())
}

fn parse_baseline(source: &str) -> Result<Baseline> {
    let mut entries = BTreeMap::new();
    for (index, line) in source.lines().enumerate() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let invalid = || format!("{BASELINE_PATH}:{}: malformed baseline entry", index + 1);
        let mut fields = line.split('\t');
        let limit = match fields.next() {
            Some("lines") => Limit::Lines,
            Some("complexity") => Limit::Complexity,
            _ => return Err(invalid().into()),
        };
        let path = fields
            .next()
            .filter(|path| !path.is_empty())
            .ok_or_else(invalid)?;
        let item = fields.next().ok_or_else(invalid)?;
        let max = fields
            .next()
            .and_then(|value| value.parse::<usize>().ok())
            .ok_or_else(invalid)?;
        if fields.next().is_some()
            || max <= limit.default_max()
            || (limit == Limit::Lines) != item.is_empty()
        {
            return Err(invalid().into());
        }
        let entry = Entry {
            limit,
            path: path.to_owned(),
            item: item.to_owned(),
        };
        if entries.insert(entry, max).is_some() {
            return Err(invalid().into());
        }
    }
    Ok(entries)
}

fn check_limits(
    measured: &BTreeMap<Entry, Measurement>,
    baseline: &Baseline,
    files_only: bool,
) -> bool {
    let mut passed = true;
    for (entry, found) in measured {
        let ceiling = baseline
            .get(entry)
            .copied()
            .unwrap_or_else(|| entry.limit.default_max());
        if found.value > ceiling {
            eprintln!(
                "{}:{}: {} {} {} exceeds {}",
                entry.path, found.line, entry.item, entry.limit, found.value, ceiling
            );
            passed = false;
        }
    }
    for (entry, previous) in baseline {
        if files_only && entry.limit == Limit::Complexity {
            continue;
        }
        match measured.get(entry) {
            Some(found) if found.value >= *previous => {}
            Some(found) => {
                eprintln!(
                    "{}: lower the {} baseline for {} from {} to {}",
                    entry.path, entry.limit, entry.item, previous, found.value
                );
                passed = false;
            }
            None => {
                eprintln!(
                    "{}: remove the {} baseline for {}",
                    entry.path, entry.limit, entry.item
                );
                passed = false;
            }
        }
    }
    passed
}

fn print_baseline_entries(measured: &BTreeMap<Entry, Measurement>) {
    println!("# Existing exceptions. Lower or remove entries as the code improves.");
    println!("# Metric, repository-relative source path, qualified function (if any), ceiling.");
    for (entry, found) in measured {
        println!(
            "{}\t{}\t{}\t{}",
            entry.limit, entry.path, entry.item, found.value
        );
    }
}

fn check_baseline_changes(baseline: &Baseline, reference: &OsStr) -> Result<bool> {
    let commit = output(
        Command::new("git")
            .args(["rev-parse", "--verify", "--end-of-options"])
            .arg(reference),
    )?;
    let commit = String::from_utf8(commit)?;
    let commit = commit.trim();
    let old_path =
        output(Command::new("git").args(["ls-tree", "--name-only", commit, "--", BASELINE_PATH]))?;
    if old_path.is_empty() {
        // The branch that introduces the baseline has no baseline file in its parent.
        return Ok(true);
    }
    let old_object = format!("{commit}:{BASELINE_PATH}");
    let old = output(Command::new("git").args(["show", &old_object]))?;
    let parent = parse_baseline(std::str::from_utf8(&old)?)?;
    Ok(check_ratchet(baseline, &parent))
}

fn check_ratchet(current: &Baseline, parent: &Baseline) -> bool {
    let mut passed = true;
    for (entry, ceiling) in current {
        if !matches!(parent.get(entry), Some(previous) if ceiling <= previous) {
            eprintln!(
                "{}: new or increased {} baseline for {}",
                entry.path, entry.limit, entry.item
            );
            passed = false;
        }
    }
    passed
}

fn output(command: &mut Command) -> Result<Vec<u8>> {
    let result = command.output()?;
    if !result.status.success() {
        return Err(String::from_utf8_lossy(&result.stderr).into_owned().into());
    }
    Ok(result.stdout)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn baseline_only_allows_reducing_or_removing_existing_exceptions() {
        let previous = parse_baseline("lines\ta.rs\t\t530\ncomplexity\ta.rs\tcomplex\t22").unwrap();
        let lowered = parse_baseline("lines\ta.rs\t\t520").unwrap();
        let raised = parse_baseline("lines\ta.rs\t\t540").unwrap();
        let added = parse_baseline("lines\tb.rs\t\t520").unwrap();
        assert!(check_ratchet(&lowered, &previous));
        assert!(!check_ratchet(&raised, &previous));
        assert!(!check_ratchet(&added, &previous));
    }

    #[test]
    fn baseline_must_match_the_current_overage() {
        let baseline = parse_baseline("lines\ta.rs\t\t510").unwrap();
        let entry = baseline.keys().next().unwrap().clone();
        for (value, passes) in [(509, false), (510, true), (511, false)] {
            let measured = BTreeMap::from([(entry.clone(), Measurement { value, line: 0 })]);
            assert_eq!(check_limits(&measured, &baseline, false), passes);
        }
        assert!(!check_limits(&BTreeMap::new(), &baseline, false));
    }

    #[test]
    fn rejects_over_limit_test_branches_inside_tokio_join_arguments() {
        for prefix in ["tokio::join!(", "::tokio::try_join!(biased;"] {
            for branches in [14, 15] {
                let source = format!(
                    "#[tokio::test] async fn run() {{ {prefix}async {{ {} }}, other(),); }}",
                    "if condition() {} ".repeat(branches),
                );
                let mut measured = BTreeMap::new();
                measure_rust("tests/task.rs", &source, &mut measured).unwrap();
                assert_eq!(
                    check_limits(&measured, &Baseline::new(), false),
                    branches == 14
                );
            }
        }
    }
}
