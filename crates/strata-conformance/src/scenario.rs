//! Zero-dependency YAML scenario loader for `conformance/scenarios/<area>/*.yaml`.
//!
//! Parses standard YAML documents formatted with top-level `id`, `area`, `title`,
//! optional `description`, and a `steps:` sequence where each step defines `op`,
//! optional `args` (JSON flow mapping), and optional `expect` (JSON flow mapping).

use std::fs;
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Expected assertions for one conformance step.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ScenarioExpect {
    pub ok: Option<bool>,
    pub error_kind: Option<String>,
    pub hex: Option<String>,
    pub translated: Option<String>,
    pub doc_field: Option<String>,
    pub doc_value: Option<Value>,
    pub min_count: Option<usize>,
    pub exact_count: Option<usize>,
    pub min_attempts: Option<u32>,
}

/// One executable step inside a conformance [`Scenario`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScenarioStep {
    pub op: String,
    #[serde(default)]
    pub args: Value,
    #[serde(default)]
    pub expect: ScenarioExpect,
}

/// Declarative cross-language conformance scenario loaded from YAML.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Scenario {
    pub id: String,
    pub area: String,
    pub title: String,
    pub description: String,
    pub steps: Vec<ScenarioStep>,
}

/// Loads and parses all `.yaml` scenario files recursively under `dir`, sorted by path and ID.
pub fn load_scenarios_from_dir(dir: &Path) -> Result<Vec<Scenario>> {
    let mut paths = Vec::new();
    collect_yaml_files(dir, &mut paths)?;
    paths.sort();

    let mut scenarios = Vec::new();
    for path in paths {
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("read scenario file {}", path.display()))?;
        let parsed = parse_scenarios_yaml(&raw)
            .with_context(|| format!("parse scenario file {}", path.display()))?;
        scenarios.extend(parsed);
    }
    Ok(scenarios)
}

fn collect_yaml_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) -> Result<()> {
    if !dir.exists() {
        bail!("scenario directory does not exist: {}", dir.display());
    }
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            collect_yaml_files(&path, out)?;
        } else if path.extension().and_then(|e| e.to_str()) == Some("yaml") {
            out.push(path);
        }
    }
    Ok(())
}

/// Parses one or more `---`-separated YAML scenario documents.
pub fn parse_scenarios_yaml(input: &str) -> Result<Vec<Scenario>> {
    let mut scenarios = Vec::new();
    let mut chunk = String::new();
    for line in input.lines() {
        if line.trim() == "---" {
            if !chunk.trim().is_empty() {
                scenarios.push(parse_single_scenario(&chunk)?);
                chunk.clear();
            }
            continue;
        }
        chunk.push_str(line);
        chunk.push('\n');
    }
    if !chunk.trim().is_empty() {
        scenarios.push(parse_single_scenario(&chunk)?);
    }
    Ok(scenarios)
}

fn parse_single_scenario(doc: &str) -> Result<Scenario> {
    let mut id = String::new();
    let mut area = String::new();
    let mut title = String::new();
    let mut description = String::new();
    let mut steps: Vec<ScenarioStep> = Vec::new();
    let mut in_steps = false;

    for raw_line in doc.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if !raw_line.starts_with(' ') && !raw_line.starts_with('\t') {
            in_steps =
                parse_top_level_field(trimmed, &mut id, &mut area, &mut title, &mut description)?;
            continue;
        }
        if in_steps {
            parse_step_line(trimmed, &mut steps)?;
        }
    }
    if id.is_empty() || area.is_empty() {
        bail!("scenario missing required 'id' or 'area' field");
    }
    Ok(Scenario {
        id,
        area,
        title,
        description,
        steps,
    })
}

fn parse_top_level_field(
    trimmed: &str,
    id: &mut String,
    area: &mut String,
    title: &mut String,
    description: &mut String,
) -> Result<bool> {
    if trimmed == "steps:" {
        return Ok(true);
    }
    let Some((key, val)) = trimmed.split_once(':') else {
        bail!("invalid top-level YAML line: {trimmed}");
    };
    let clean_val = strip_quotes(val.trim());
    match key.trim() {
        "id" => *id = clean_val,
        "area" => *area = clean_val,
        "title" => *title = clean_val,
        "description" => *description = clean_val,
        other => bail!("unknown scenario top-level field '{other}'"),
    }
    Ok(false)
}

fn parse_step_line(trimmed: &str, steps: &mut Vec<ScenarioStep>) -> Result<()> {
    if let Some(rest) = trimmed.strip_prefix("- op:") {
        steps.push(ScenarioStep {
            op: strip_quotes(rest.trim()),
            args: Value::Object(serde_json::Map::new()),
            expect: ScenarioExpect::default(),
        });
        return Ok(());
    }
    let current = steps
        .last_mut()
        .context("step property appeared before '- op:'")?;
    if let Some(rest) = trimmed.strip_prefix("args:") {
        current.args = serde_json::from_str(rest.trim())
            .with_context(|| format!("parse JSON args for op '{}'", current.op))?;
    } else if let Some(rest) = trimmed.strip_prefix("expect:") {
        current.expect = serde_json::from_str(rest.trim())
            .with_context(|| format!("parse JSON expect for op '{}'", current.op))?;
    } else {
        bail!("unknown step field: {trimmed}");
    }
    Ok(())
}

fn strip_quotes(s: &str) -> String {
    if s.len() >= 2
        && ((s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')))
    {
        return s[1..s.len() - 1].to_owned();
    }
    s.to_owned()
}
