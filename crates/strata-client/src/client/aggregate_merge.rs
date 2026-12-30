//! Deterministic client-side merging of per-partition `AggregateResponse` buckets for
//! multi-partition scatter-merge (`COUNT`, `SUM`, `MIN`, `MAX`, `AVG`).

use std::collections::BTreeMap;

use strata_proto::v1;

use crate::error::ClientError;
use crate::types::QueryMetricsSummary;

use super::query_ext::{AggregateBucket, AggregateOp, AggregateResult, AggregateScalar};

/// Maximum distinct `GROUP BY` buckets allowed across merged partition responses.
pub(super) const MAX_AGGREGATE_GROUPS: usize = 10_000;

enum MergedMetric {
    Count(i64),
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
        mean: f64,
    },
}

impl MergedMetric {
    const fn new(op: AggregateOp) -> Self {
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
            AggregateOp::Avg => Self::Avg {
                count: 0,
                sum: 0.0,
                mean: 0.0,
            },
        }
    }

    fn merge(&mut self, raw: &v1::AggregateValue, bucket_matched_docs: u64) {
        let Some(ref val) = raw.value else {
            return;
        };
        match self {
            Self::Count(acc) => merge_count(acc, val),
            Self::Sum {
                count,
                int_sum,
                float_sum,
            } => merge_sum(val, count, int_sum, float_sum),
            Self::Min {
                int_min,
                float_min,
                saw_float,
            } => merge_extremum(val, int_min, float_min, saw_float, true),
            Self::Max {
                int_max,
                float_max,
                saw_float,
            } => merge_extremum(val, int_max, float_max, saw_float, false),
            Self::Avg { count, sum, mean } => {
                let sample_n = if raw.sample_count > 0 {
                    raw.sample_count
                } else {
                    bucket_matched_docs
                };
                merge_avg(val, sample_n, count, sum, mean);
            }
        }
    }

    #[allow(clippy::cast_precision_loss)]
    fn finalize(&self) -> AggregateScalar {
        match self {
            Self::Count(c) => AggregateScalar::Int(*c),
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
            Self::Avg { count, sum, mean } => {
                if *count == 0 {
                    AggregateScalar::Null
                } else if sum.is_finite() {
                    AggregateScalar::Float(*sum / (*count as f64))
                } else {
                    AggregateScalar::Float(*mean)
                }
            }
        }
    }
}

#[allow(clippy::cast_possible_truncation)]
fn merge_count(acc: &mut i64, val: &v1::aggregate_value::Value) {
    match *val {
        v1::aggregate_value::Value::IntValue(i) => *acc = acc.saturating_add(i),
        v1::aggregate_value::Value::FloatValue(f) if f.is_finite() => {
            *acc = acc.saturating_add(f as i64);
        }
        _ => {}
    }
}

#[allow(clippy::cast_precision_loss)]
fn merge_sum(
    val: &v1::aggregate_value::Value,
    count: &mut u64,
    int_sum: &mut Option<i128>,
    float_sum: &mut f64,
) {
    match *val {
        v1::aggregate_value::Value::IntValue(i) => {
            *count = count.saturating_add(1);
            *float_sum += i as f64;
            if let Some(cur) = *int_sum {
                *int_sum = cur.checked_add(i128::from(i));
            }
        }
        v1::aggregate_value::Value::FloatValue(f) if f.is_finite() => {
            *count = count.saturating_add(1);
            *int_sum = None;
            *float_sum += f;
        }
        _ => {}
    }
}

#[allow(clippy::cast_precision_loss)]
fn merge_extremum(
    val: &v1::aggregate_value::Value,
    int_ext: &mut Option<i64>,
    float_ext: &mut Option<f64>,
    saw_float: &mut bool,
    is_min: bool,
) {
    match *val {
        v1::aggregate_value::Value::IntValue(i) => {
            *int_ext = Some(pick_i64(*int_ext, i, is_min));
            *float_ext = Some(pick_f64(*float_ext, i as f64, is_min));
        }
        v1::aggregate_value::Value::FloatValue(f) if f.is_finite() => {
            *saw_float = true;
            *float_ext = Some(pick_f64(*float_ext, f, is_min));
        }
        _ => {}
    }
}

fn pick_i64(cur: Option<i64>, next: i64, is_min: bool) -> i64 {
    match cur {
        Some(existing) if is_min => existing.min(next),
        Some(existing) => existing.max(next),
        None => next,
    }
}

fn pick_f64(cur: Option<f64>, next: f64, is_min: bool) -> f64 {
    match cur {
        Some(existing) if is_min => existing.min(next),
        Some(existing) => existing.max(next),
        None => next,
    }
}

#[allow(clippy::cast_precision_loss)]
fn merge_avg(
    val: &v1::aggregate_value::Value,
    sample_n: u64,
    count: &mut u64,
    sum: &mut f64,
    mean: &mut f64,
) {
    if sample_n == 0 {
        return;
    }
    let next_mean = match *val {
        v1::aggregate_value::Value::FloatValue(f) if f.is_finite() => f,
        v1::aggregate_value::Value::IntValue(i) => i as f64,
        _ => return,
    };
    *sum += next_mean * (sample_n as f64);
    if *count == 0 {
        *count = sample_n;
        *mean = next_mean;
        return;
    }
    let total = count.saturating_add(sample_n);
    let w_old = (*count as f64) / (total as f64);
    let w_new = (sample_n as f64) / (total as f64);
    *mean = (*mean * w_old) + (next_mean * w_new);
    *count = total;
}

fn finalize_sum(count: u64, int_sum: Option<i128>, float_sum: f64) -> AggregateScalar {
    if count == 0 {
        return AggregateScalar::Null;
    }
    if let Some(sum) = int_sum
        && let Ok(exact) = i64::try_from(sum)
    {
        return AggregateScalar::Int(exact);
    }
    AggregateScalar::Float(float_sum)
}

fn finalize_extremum(
    int_ext: Option<i64>,
    float_ext: Option<f64>,
    saw_float: bool,
) -> AggregateScalar {
    if !saw_float && let Some(i) = int_ext {
        return AggregateScalar::Int(i);
    }
    float_ext.map_or(AggregateScalar::Null, AggregateScalar::Float)
}

struct MergedBucket {
    matched_docs: u64,
    metrics: Vec<MergedMetric>,
}

/// Deterministic reducer combining per-partition `v1::AggregateResponse` payloads.
pub(super) struct AggregateMerger {
    specs: Vec<(String, AggregateOp)>,
    buckets: BTreeMap<Vec<String>, MergedBucket>,
    total_matched_docs: u64,
    filter_errors: u64,
    metrics: QueryMetricsSummary,
    saw_metrics: bool,
}

impl AggregateMerger {
    pub(super) fn new(specs: Vec<(String, AggregateOp)>) -> Self {
        Self {
            specs,
            buckets: BTreeMap::new(),
            total_matched_docs: 0,
            filter_errors: 0,
            metrics: QueryMetricsSummary::default(),
            saw_metrics: false,
        }
    }

    pub(super) fn merge_response(
        &mut self,
        resp: v1::AggregateResponse,
    ) -> Result<(), ClientError> {
        self.total_matched_docs = self
            .total_matched_docs
            .saturating_add(resp.total_matched_docs);
        self.filter_errors = self.filter_errors.saturating_add(resp.filter_errors);
        if let Some(m) = resp.metrics {
            self.saw_metrics = true;
            self.metrics.keys_examined = self.metrics.keys_examined.saturating_add(m.keys_examined);
            self.metrics.skip_seeks = self.metrics.skip_seeks.saturating_add(m.seeks);
        }
        for bucket in resp.buckets {
            self.merge_bucket(bucket)?;
        }
        Ok(())
    }

    fn merge_bucket(&mut self, bucket: v1::AggregateBucket) -> Result<(), ClientError> {
        if !self.buckets.contains_key(&bucket.group_values)
            && self.buckets.len() >= MAX_AGGREGATE_GROUPS
        {
            return Err(ClientError::LimitExceeded {
                field: "max_aggregate_groups".to_owned(),
                size: (self.buckets.len() + 1) as u64,
                limit: MAX_AGGREGATE_GROUPS as u64,
                message: format!(
                    "aggregate query exceeded {MAX_AGGREGATE_GROUPS} distinct groups limit"
                ),
            });
        }
        let state = self
            .buckets
            .entry(bucket.group_values)
            .or_insert_with(|| MergedBucket {
                matched_docs: 0,
                metrics: self
                    .specs
                    .iter()
                    .map(|(_, op)| MergedMetric::new(*op))
                    .collect(),
            });
        state.matched_docs = state.matched_docs.saturating_add(bucket.matched_docs);
        for (idx, (alias, _)) in self.specs.iter().enumerate() {
            if let Some(val) = bucket.values.get(alias) {
                state.metrics[idx].merge(val, bucket.matched_docs);
            }
        }
        Ok(())
    }

    pub(super) fn finish(mut self, include_metrics: bool) -> AggregateResult {
        let mut buckets = Vec::with_capacity(self.buckets.len());
        for (group_values, state) in self.buckets {
            let mut values = BTreeMap::new();
            for ((alias, _), acc) in self.specs.iter().zip(state.metrics.iter()) {
                values.insert(alias.clone(), acc.finalize());
            }
            buckets.push(AggregateBucket {
                group_values,
                values,
                matched_docs: state.matched_docs,
            });
        }
        let metrics = if include_metrics && self.saw_metrics {
            self.metrics.documents_returned = self.total_matched_docs;
            self.metrics.filter_errors = self.filter_errors;
            self.metrics.partial = false;
            Some(self.metrics)
        } else {
            None
        };
        AggregateResult {
            buckets,
            total_matched_docs: self.total_matched_docs,
            filter_errors: self.filter_errors,
            metrics,
        }
    }
}

#[cfg(test)]
#[path = "aggregate_merge_tests.rs"]
mod tests;
