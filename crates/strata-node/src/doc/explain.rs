//! Query plan inspection (`Explain`) and partition pruning over versioned routing tables.

use bytes::Bytes;
use strata_keys::RangePlan;

use crate::catalog::RoutingTable;

use super::error::DocError;
use super::scan::{SKIP_SCAN_FALLBACK_EMPTY_SEEKS, ScanPattern};

/// Execution strategy selected for a hierarchical key scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExplainMode {
    Exact,
    Prefix,
    SkipScan,
    Full,
}

/// Planned execution strategy and pruned partition set returned by `Explain`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExplainPlan {
    pub mode: ExplainMode,
    pub start_key: Bytes,
    pub end_key: Bytes,
    pub skip_levels: Vec<usize>,
    pub routing_version: u64,
    pub pruned_partition_ids: Vec<String>,
    pub skip_scan_fallback_threshold: u64,
    pub reverse: bool,
}

/// Computes the execution plan and pruned partition list for `pattern` without executing I/O.
pub fn explain_scan(
    pattern: &ScanPattern,
    total_levels: usize,
    reverse: bool,
    routing: Option<&RoutingTable>,
    fallback_partition_id: Option<&str>,
) -> Result<ExplainPlan, DocError> {
    let compiled = pattern.plan(total_levels)?;
    let (mode, skip_levels) = match &compiled.range_plan {
        RangePlan::Exact { .. } if !pattern.has_range_matcher() => (ExplainMode::Exact, Vec::new()),
        RangePlan::SkipScan { skip_levels, .. } if !reverse && !pattern.has_range_matcher() => {
            (ExplainMode::SkipScan, skip_levels.clone())
        }
        RangePlan::Prefix { start, end } if start.is_empty() && end.is_none() => {
            if compiled.start.is_empty() && compiled.end.is_none() {
                (ExplainMode::Full, Vec::new())
            } else {
                (ExplainMode::Prefix, Vec::new())
            }
        }
        _ => (ExplainMode::Prefix, Vec::new()),
    };

    let end_key = compiled.end.unwrap_or_default();
    let (routing_version, pruned_partition_ids) = match routing {
        Some(table) => {
            let parts = table
                .overlapping_partitions(&compiled.start, &end_key)
                .map_err(|err| DocError::InvalidRequest(err.to_string()))?;
            (
                table.version.get(),
                parts.into_iter().map(|p| p.partition_id.clone()).collect(),
            )
        }
        None => (
            0,
            fallback_partition_id.map_or_default(|id| vec![id.to_owned()]),
        ),
    };

    Ok(ExplainPlan {
        mode,
        start_key: compiled.start,
        end_key,
        skip_levels,
        routing_version,
        pruned_partition_ids,
        skip_scan_fallback_threshold: SKIP_SCAN_FALLBACK_EMPTY_SEEKS,
        reverse,
    })
}
