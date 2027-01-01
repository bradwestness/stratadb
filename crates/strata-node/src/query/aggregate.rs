//! Deterministic, bounded server-side aggregate pushdown (`COUNT`, `SUM`, `MIN`, `MAX`, `AVG`
//! with optional `GROUP BY` over key levels or JSON document paths).

use std::collections::BTreeMap;

use serde_json::Value;
use strata_keys::{KeyElement, KeyTuple};
use thiserror::Error;

/// Maximum distinct `GROUP BY` buckets allowed per aggregate query to bound server memory.
pub const MAX_AGGREGATE_GROUPS: usize = 10_000;
/// Maximum `GROUP BY` dimensions per query.
pub const MAX_GROUP_BY_FIELDS: usize = 8;
/// Maximum metric specs per query.
pub const MAX_AGGREGATE_METRICS: usize = 16;
/// Maximum byte length of a single scalar `GROUP BY` dimension value (`1 KiB`).
pub const MAX_GROUP_KEY_FIELD_BYTES: usize = 1024;
/// Maximum cumulative byte budget for all stored `GROUP BY` keys across buckets (`16 MiB`).
pub const MAX_GROUP_KEYS_TOTAL_BYTES: usize = 16 * 1024 * 1024;

/// Supported aggregate pushdown functions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggregateOp {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

/// One validated metric specification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AggregateMetricSpec {
    pub alias: String,
    pub op: AggregateOp,
    pub field_path: String,
}

/// Scalar value produced by one aggregate metric.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum AggregateValue {
    Int(i64),
    Float(f64),
    Null,
}

/// Finalized grouped aggregate bucket.
#[derive(Clone, Debug, PartialEq)]
pub struct AggregateBucket {
    pub group_values: Vec<String>,
    pub values: BTreeMap<String, AggregateValue>,
    pub sample_counts: BTreeMap<String, u64>,
    pub matched_docs: u64,
}

/// Validation or resource-limit error during aggregate execution.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum AggregateError {
    #[error("aggregate query requires between 1 and {MAX_AGGREGATE_METRICS} metrics (got {0})")]
    InvalidMetricCount(usize),
    #[error("aggregate query supports at most {MAX_GROUP_BY_FIELDS} group_by fields (got {0})")]
    TooManyGroupBy(usize),
    #[error("aggregate metric {0:?} has an empty or duplicate alias")]
    InvalidAlias(String),
    #[error("aggregate metric {alias:?} requires a non-empty field_path")]
    MissingFieldPath { alias: String },
    #[error("invalid group_by expression {0:?}")]
    InvalidGroupBy(String),
    #[error("aggregate query exceeded {MAX_AGGREGATE_GROUPS} distinct groups limit")]
    TooManyGroups,
    #[error("aggregate group_by key exceeds size limit")]
    GroupKeyTooLarge,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum GroupExtractor {
    KeyIndex(usize),
    DocPointer(String),
}

#[derive(Clone, Debug)]
enum MetricAccum {
    Count(u64),
    Sum {
        count: u64,
        int_sum: Option<i128>,
        float_sum: f64,
    },
    Min {
        int_min: Option<i64>,
        float_min: Option<f64>,
        saw_float: bool,
    },
    Max {
        int_max: Option<i64>,
        float_max: Option<f64>,
        saw_float: bool,
    },
    Avg {
        count: u64,
        sum: f64,
    },
}

impl MetricAccum {
    fn new(op: AggregateOp) -> Self {
        match op {
            AggregateOp::Count => Self::Count(0),
            AggregateOp::Sum => Self::Sum {
                count: 0,
                int_sum: Some(0),
                float_sum: 0.0,
            },
            AggregateOp::Min => Self::Min {
                int_min: None,
                float_min: None,
                saw_float: false,
            },
            AggregateOp::Max => Self::Max {
                int_max: None,
                float_max: None,
                saw_float: false,
            },
            AggregateOp::Avg => Self::Avg { count: 0, sum: 0.0 },
        }
    }

    fn observe_count(&mut self) {
        if let Self::Count(c) = self {
            *c = c.saturating_add(1);
        }
    }

    fn observe_number(&mut self, val: &Value) {
        match self {
            Self::Count(c) => *c = c.saturating_add(1),
            Self::Sum {
                count,
                int_sum,
                float_sum,
            } => observe_sum(val, count, int_sum, float_sum),
            Self::Min {
                int_min,
                float_min,
                saw_float,
            } => observe_extremum(val, int_min, float_min, saw_float, true),
            Self::Max {
                int_max,
                float_max,
                saw_float,
            } => observe_extremum(val, int_max, float_max, saw_float, false),
            Self::Avg { count, sum } => {
                if let Some(f) = val.as_f64().filter(|f| f.is_finite()) {
                    *count = count.saturating_add(1);
                    *sum += f;
                }
            }
        }
    }

    #[allow(clippy::cast_precision_loss)]
    fn finalize(&self) -> AggregateValue {
        match self {
            Self::Count(c) => AggregateValue::Int(i64::try_from(*c).unwrap_or(i64::MAX)),
            Self::Sum {
                count,
                int_sum,
                float_sum,
            } => finalize_sum(*count, *int_sum, *float_sum),
            Self::Min {
                int_min,
                float_min,
                saw_float,
            }
            | Self::Max {
                int_max: int_min,
                float_max: float_min,
                saw_float,
            } => finalize_extremum(*int_min, *float_min, *saw_float),
            Self::Avg { count, sum } => {
                if *count == 0 {
                    AggregateValue::Null
                } else {
                    AggregateValue::Float(*sum / (*count as f64))
                }
            }
        }
    }

    const fn sample_count(&self) -> u64 {
        match self {
            Self::Count(c) | Self::Sum { count: c, .. } | Self::Avg { count: c, .. } => *c,
            Self::Min {
                int_min, float_min, ..
            }
            | Self::Max {
                int_max: int_min,
                float_max: float_min,
                ..
            } => {
                if int_min.is_some() || float_min.is_some() {
                    1
                } else {
                    0
                }
            }
        }
    }
}

#[allow(clippy::cast_precision_loss)]
fn observe_sum(val: &Value, count: &mut u64, int_sum: &mut Option<i128>, float_sum: &mut f64) {
    if let Some(i) = val.as_i64() {
        *count = count.saturating_add(1);
        *float_sum += i as f64;
        if let Some(acc) = int_sum {
            *int_sum = acc.checked_add(i128::from(i));
        }
    } else if let Some(f) = val.as_f64().filter(|f| f.is_finite()) {
        *count = count.saturating_add(1);
        *int_sum = None;
        *float_sum += f;
    }
}

#[allow(clippy::cast_precision_loss)]
fn observe_extremum(
    val: &Value,
    int_ext: &mut Option<i64>,
    float_ext: &mut Option<f64>,
    saw_float: &mut bool,
    is_min: bool,
) {
    if let Some(i) = val.as_i64() {
        *int_ext = Some(match *int_ext {
            Some(cur) if is_min => cur.min(i),
            Some(cur) => cur.max(i),
            None => i,
        });
        let f = i as f64;
        *float_ext = Some(match *float_ext {
            Some(cur) if is_min => cur.min(f),
            Some(cur) => cur.max(f),
            None => f,
        });
    } else if let Some(f) = val.as_f64().filter(|f| f.is_finite()) {
        *saw_float = true;
        *float_ext = Some(match *float_ext {
            Some(cur) if is_min => cur.min(f),
            Some(cur) => cur.max(f),
            None => f,
        });
    }
}

fn finalize_sum(count: u64, int_sum: Option<i128>, float_sum: f64) -> AggregateValue {
    if count == 0 {
        return AggregateValue::Null;
    }
    if let Some(sum) = int_sum
        && let Ok(exact) = i64::try_from(sum)
    {
        return AggregateValue::Int(exact);
    }
    AggregateValue::Float(float_sum)
}

fn finalize_extremum(
    int_ext: Option<i64>,
    float_ext: Option<f64>,
    saw_float: bool,
) -> AggregateValue {
    if !saw_float && let Some(i) = int_ext {
        return AggregateValue::Int(i);
    }
    float_ext.map_or(AggregateValue::Null, AggregateValue::Float)
}

struct GroupState {
    matched_docs: u64,
    accumulators: Vec<MetricAccum>,
}

/// Streaming deterministic aggregate evaluator.
pub struct AggregateAccumulator {
    group_extractors: Vec<GroupExtractor>,
    metrics: Vec<(AggregateMetricSpec, Option<String>)>,
    groups: BTreeMap<Vec<String>, GroupState>,
    group_key_bytes: usize,
    total_matched_docs: u64,
}

impl AggregateAccumulator {
    /// Validates `group_by` and `metrics` and constructs an empty streaming accumulator.
    pub fn new(
        group_by: &[String],
        metrics: Vec<AggregateMetricSpec>,
    ) -> Result<Self, AggregateError> {
        if metrics.is_empty() || metrics.len() > MAX_AGGREGATE_METRICS {
            return Err(AggregateError::InvalidMetricCount(metrics.len()));
        }
        if group_by.len() > MAX_GROUP_BY_FIELDS {
            return Err(AggregateError::TooManyGroupBy(group_by.len()));
        }
        let mut seen_groups = std::collections::BTreeSet::new();
        let mut group_extractors = Vec::with_capacity(group_by.len());
        for raw in group_by {
            let ext = parse_group_extractor(raw)?;
            if !seen_groups.insert(ext.clone()) {
                return Err(AggregateError::InvalidGroupBy(format!(
                    "duplicate group_by field {raw:?}"
                )));
            }
            group_extractors.push(ext);
        }

        let mut seen_aliases = std::collections::BTreeSet::new();
        let mut parsed_metrics = Vec::with_capacity(metrics.len());
        for spec in metrics {
            if spec.alias.trim().is_empty() || !seen_aliases.insert(spec.alias.clone()) {
                return Err(AggregateError::InvalidAlias(spec.alias));
            }
            let pointer = if spec.op == AggregateOp::Count && spec.field_path.trim().is_empty() {
                None
            } else if spec.field_path.trim().is_empty() {
                return Err(AggregateError::MissingFieldPath { alias: spec.alias });
            } else {
                Some(normalize_json_pointer(&spec.field_path))
            };
            parsed_metrics.push((spec, pointer));
        }

        Ok(Self {
            group_extractors,
            metrics: parsed_metrics,
            groups: BTreeMap::new(),
            group_key_bytes: 0,
            total_matched_docs: 0,
        })
    }

    /// Feeds one matched `(key, doc_json)` document into the accumulator.
    pub fn observe(&mut self, key: &KeyTuple, doc_json: &[u8]) -> Result<(), AggregateError> {
        let doc: Value = serde_json::from_slice(doc_json).unwrap_or(Value::Null);
        let group_key: Vec<String> = self
            .group_extractors
            .iter()
            .map(|ext| extract_group_value(ext, key, &doc))
            .collect::<Result<Vec<_>, _>>()?;

        if !self.groups.contains_key(&group_key) {
            if self.groups.len() >= MAX_AGGREGATE_GROUPS {
                return Err(AggregateError::TooManyGroups);
            }
            let key_bytes: usize = group_key.iter().map(String::len).sum();
            let next_bytes = self.group_key_bytes.saturating_add(key_bytes);
            if next_bytes > MAX_GROUP_KEYS_TOTAL_BYTES {
                return Err(AggregateError::GroupKeyTooLarge);
            }
            self.group_key_bytes = next_bytes;
        }

        let state = self.groups.entry(group_key).or_insert_with(|| GroupState {
            matched_docs: 0,
            accumulators: self
                .metrics
                .iter()
                .map(|(spec, _)| MetricAccum::new(spec.op))
                .collect(),
        });
        state.matched_docs = state.matched_docs.saturating_add(1);
        self.total_matched_docs = self.total_matched_docs.saturating_add(1);

        for (idx, (spec, pointer)) in self.metrics.iter().enumerate() {
            let acc = &mut state.accumulators[idx];
            match pointer {
                None => acc.observe_count(),
                Some(ptr) => {
                    if let Some(val) = doc.pointer(ptr) {
                        if spec.op == AggregateOp::Count {
                            if !val.is_null() {
                                acc.observe_count();
                            }
                        } else {
                            acc.observe_number(val);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Consumes the accumulator and returns deterministically ordered buckets and total doc count.
    #[must_use]
    pub fn finish(self) -> (Vec<AggregateBucket>, u64) {
        let mut buckets = Vec::with_capacity(self.groups.len());
        for (group_values, state) in self.groups {
            let mut values = BTreeMap::new();
            let mut sample_counts = BTreeMap::new();
            for ((spec, _), acc) in self.metrics.iter().zip(state.accumulators.iter()) {
                values.insert(spec.alias.clone(), acc.finalize());
                sample_counts.insert(spec.alias.clone(), acc.sample_count());
            }
            buckets.push(AggregateBucket {
                group_values,
                values,
                sample_counts,
                matched_docs: state.matched_docs,
            });
        }
        (buckets, self.total_matched_docs)
    }
}

fn parse_group_extractor(raw: &str) -> Result<GroupExtractor, AggregateError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AggregateError::InvalidGroupBy(raw.to_owned()));
    }
    if let Some(rest) = trimmed
        .strip_prefix("key[")
        .and_then(|s| s.strip_suffix(']'))
    {
        let idx = rest
            .parse::<usize>()
            .map_err(|_| AggregateError::InvalidGroupBy(raw.to_owned()))?;
        return Ok(GroupExtractor::KeyIndex(idx));
    }
    Ok(GroupExtractor::DocPointer(normalize_json_pointer(trimmed)))
}

fn normalize_json_pointer(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with('/') {
        return trimmed.to_owned();
    }
    let without_doc = trimmed.strip_prefix("doc.").unwrap_or(trimmed);
    let mut out = String::with_capacity(without_doc.len() + 1);
    for seg in without_doc.split('.') {
        out.push('/');
        out.push_str(&seg.replace('~', "~0").replace('/', "~1"));
    }
    out
}

fn extract_group_value(
    ext: &GroupExtractor,
    key: &KeyTuple,
    doc: &Value,
) -> Result<String, AggregateError> {
    let val = match ext {
        GroupExtractor::KeyIndex(idx) => key
            .0
            .get(*idx)
            .map_or_else(|| "null".to_owned(), format_key_element),
        GroupExtractor::DocPointer(ptr) => match doc.pointer(ptr) {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Null) | None => "null".to_owned(),
            Some(Value::Bool(b)) => b.to_string(),
            Some(Value::Number(n)) => n.to_string(),
            Some(Value::Object(_) | Value::Array(_)) => {
                return Err(AggregateError::InvalidGroupBy(format!(
                    "group_by field {ptr:?} must evaluate to a JSON scalar"
                )));
            }
        },
    };
    if val.len() > MAX_GROUP_KEY_FIELD_BYTES {
        return Err(AggregateError::GroupKeyTooLarge);
    }
    Ok(val)
}

fn format_key_element(el: &KeyElement) -> String {
    match el {
        KeyElement::Null => "null".to_owned(),
        KeyElement::String(s) => s.clone(),
        KeyElement::Int64(i) => i.to_string(),
        KeyElement::Uint64(u) => u.to_string(),
        KeyElement::Float64(f) => f.to_string(),
        KeyElement::Bool(b) => b.to_string(),
        KeyElement::Uuid(u) => format!("{u:02x?}"),
        KeyElement::Timestamp(ts) => ts.to_string(),
        KeyElement::Bytes(b) => {
            use std::fmt::Write as _;
            let mut s = String::with_capacity(2 + b.len() * 2);
            s.push_str("0x");
            for byte in b {
                let _ = write!(s, "{byte:02x}");
            }
            s
        }
    }
}

#[cfg(test)]
#[path = "aggregate_tests.rs"]
mod tests;
