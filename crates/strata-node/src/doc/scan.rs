//! Single-partition `Scan` over memtables + SST v2 bases: exact, prefix, full, reverse,
//! component range, wildcard skip-scan with `64`-empty-seek sequential fallback, pagination,
//! and immediate TTL expiry hiding (`S1`, `T1`).

mod skip;

use std::collections::BTreeMap;
use std::ops::Bound;

use bytes::Bytes;
use strata_keys::{
    KeyElement, KeyPattern, KeyTuple, PatternElem, RangePlan, decode_tuple, encode_tuple,
    exclusive_prefix_end, plan_pattern,
};
use strata_substrate::{Clock, Env, LogPosition};

use crate::cel::CelProgram;

use super::error::DocError;
use super::state::DocumentState;
use super::store::PartitionDocumentStore;
use super::types::StoredDocument;

/// Default maximum documents returned per `Scan` page when `limit == 0`.
pub const DEFAULT_SCAN_LIMIT: usize = 100;

/// Hard maximum documents returned per `Scan` page (`specs/proto.md`).
pub const MAX_SCAN_LIMIT: usize = 1_000;

/// Consecutive empty skip-scan seeks before falling back automatically to sequential scan.
pub const SKIP_SCAN_FALLBACK_EMPTY_SEEKS: u64 = 64;

/// One tuple-level matcher inside a [`ScanPattern`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScanComponent {
    Exact(KeyElement),
    Any,
    Range {
        start: Option<(KeyElement, bool)>,
        end: Option<(KeyElement, bool)>,
    },
}

/// Hierarchical key pattern supporting exact, wildcard (`*`), and component-range matchers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScanPattern {
    pub components: Vec<ScanComponent>,
}

impl ScanPattern {
    /// Creates an empty pattern matching every key in the partition.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            components: Vec::new(),
        }
    }

    /// Appends an exact-match component.
    #[must_use]
    pub fn eq(mut self, elem: KeyElement) -> Self {
        self.components.push(ScanComponent::Exact(elem));
        self
    }

    /// Appends a wildcard component (`*`).
    #[must_use]
    pub fn any(mut self) -> Self {
        self.components.push(ScanComponent::Any);
        self
    }

    /// Appends a range component matcher.
    #[must_use]
    pub fn range(
        mut self,
        start: Option<(KeyElement, bool)>,
        end: Option<(KeyElement, bool)>,
    ) -> Self {
        self.components.push(ScanComponent::Range { start, end });
        self
    }

    /// Converts to a `strata_keys::KeyPattern` (treating `Range` as `Any` for skip planning).
    #[must_use]
    pub fn to_key_pattern(&self) -> KeyPattern {
        let elems = self
            .components
            .iter()
            .map(|comp| match comp {
                ScanComponent::Exact(v) => PatternElem::Eq(v.clone()),
                ScanComponent::Any | ScanComponent::Range { .. } => PatternElem::Any,
            })
            .collect();
        KeyPattern(elems)
    }

    /// Returns `true` when any component uses a `Range` matcher.
    #[must_use]
    pub fn has_range_matcher(&self) -> bool {
        self.components
            .iter()
            .any(|c| matches!(c, ScanComponent::Range { .. }))
    }

    /// Evaluates whether decoded tuple `tuple` satisfies every component constraint.
    #[must_use]
    pub fn matches_tuple(&self, tuple: &KeyTuple) -> bool {
        if !self.targets_local_index() && crate::index::tuple_is_local_index_key(tuple) {
            return false;
        }
        if tuple.len() < self.components.len() {
            return false;
        }
        self.components
            .iter()
            .enumerate()
            .all(|(idx, comp)| component_matches(comp, &tuple.0[idx]))
    }

    pub(super) fn targets_local_index(&self) -> bool {
        self.components.iter().any(|c| {
            matches!(
                c,
                ScanComponent::Exact(KeyElement::String(s))
                    if s.starts_with(crate::index::LOCAL_INDEX_MARKER_PREFIX)
            )
        })
    }

    /// Computes tightened half-open `[start, end)` key bounds and the underlying [`RangePlan`].
    pub fn plan(&self, total_levels: usize) -> Result<CompiledScanPlan, DocError> {
        let key_pattern = self.to_key_pattern();
        let range_plan = plan_pattern(&key_pattern, total_levels)?;
        let (mut start, mut end) = match &range_plan {
            RangePlan::Exact { key } => (key.clone(), Some(key_successor(key))),
            RangePlan::Prefix { start, end } | RangePlan::SkipScan { start, end, .. } => {
                (start.clone(), end.clone())
            }
        };
        if let Some((tight_start, tight_end)) = self.leading_range_bounds()? {
            if tight_start > start {
                start = tight_start;
            }
            if let Some(te) = tight_end
                && end.as_ref().is_none_or(|cur| te < *cur)
            {
                end = Some(te);
            }
        }
        Ok(CompiledScanPlan {
            key_pattern,
            range_plan,
            start,
            end,
        })
    }

    fn leading_range_bounds(&self) -> Result<Option<(Bytes, Option<Bytes>)>, DocError> {
        let mut prefix = Vec::new();
        for comp in &self.components {
            match comp {
                ScanComponent::Exact(v) => prefix.push(v.clone()),
                ScanComponent::Any => return Ok(None),
                ScanComponent::Range { start, end } => {
                    let lo = match start {
                        Some((elem, true)) => {
                            let mut t = prefix.clone();
                            t.push(elem.clone());
                            encode_tuple(&t)?
                        }
                        Some((elem, false)) => {
                            let mut t = prefix.clone();
                            t.push(elem.clone());
                            exclusive_prefix_end(&t)?
                        }
                        None => Bytes::new(),
                    };
                    let hi = match end {
                        Some((elem, true)) => {
                            let mut t = prefix.clone();
                            t.push(elem.clone());
                            Some(exclusive_prefix_end(&t)?)
                        }
                        Some((elem, false)) => {
                            let mut t = prefix.clone();
                            t.push(elem.clone());
                            Some(encode_tuple(&t)?)
                        }
                        None => None,
                    };
                    return Ok(Some((lo, hi)));
                }
            }
        }
        Ok(None)
    }
}

/// Compiled range bounds and execution strategy derived from a [`ScanPattern`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledScanPlan {
    pub key_pattern: KeyPattern,
    pub range_plan: RangePlan,
    pub start: Bytes,
    pub end: Option<Bytes>,
}

/// Single-partition scan request.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScanRequest {
    pub pattern: ScanPattern,
    pub total_levels: usize,
    pub limit: usize,
    pub page_token: Option<Bytes>,
    pub reverse: bool,
    pub include_metrics: bool,
    pub filter_cel: Option<String>,
}

/// Execution telemetry recorded during a `Scan`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScanMetrics {
    pub keys_examined: u64,
    pub docs_returned: u64,
    pub seeks: u64,
    pub sst_blocks_read: u64,
    pub cache_hits: u64,
    pub execution_micros: u64,
    pub used_skip_scan: bool,
    pub fallback_to_sequential: bool,
    pub filter_errors: u64,
}

/// Paginated single-partition `Scan` result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanPage {
    pub documents: Vec<StoredDocument>,
    pub next_page_token: Option<Bytes>,
    pub metrics: ScanMetrics,
    pub read_position: LogPosition,
}

impl PartitionDocumentStore {
    /// Executes a linearizable single-partition `Scan` after confirming read-index authority (`I5`).
    pub async fn scan_linearizable<E: Env>(
        &mut self,
        env: &E,
        req: &ScanRequest,
    ) -> Result<ScanPage, DocError> {
        self.scan_linearizable_at(env, req, self.effective_expiry_now_us(env))
            .await
    }

    /// Scans live documents linearly, evaluating TTL expiration against `expiry_now_us` (for PITR).
    pub async fn scan_linearizable_at<E: Env>(
        &mut self,
        env: &E,
        req: &ScanRequest,
        expiry_now_us: u64,
    ) -> Result<ScanPage, DocError> {
        reject_client_local_index_pattern(&req.pattern)?;
        self.confirm_read_authority(env).await?;
        execute_scan(
            &self.state,
            self.applied_position,
            expiry_now_us,
            env.clock().now().0,
            env,
            req,
        )
        .await
    }

    /// Executes an eventual single-partition `Scan` over the locally applied prefix.
    pub async fn scan_eventual<E: Env>(
        &self,
        env: &E,
        req: &ScanRequest,
    ) -> Result<ScanPage, DocError> {
        reject_client_local_index_pattern(&req.pattern)?;
        let now_us = self.effective_expiry_now_us(env);
        execute_scan(
            &self.state,
            self.applied_position,
            now_us,
            env.clock().now().0,
            env,
            req,
        )
        .await
    }
}

fn reject_client_local_index_pattern(pattern: &ScanPattern) -> Result<(), DocError> {
    if pattern.targets_local_index() {
        return Err(DocError::InvalidKeyBytes(
            "reserved internal local index prefix is forbidden in client scans".to_owned(),
        ));
    }
    Ok(())
}

pub(super) async fn execute_scan<E: Env>(
    state: &DocumentState,
    read_position: LogPosition,
    now_us: u64,
    started_ns: u64,
    env: &E,
    req: &ScanRequest,
) -> Result<ScanPage, DocError> {
    let limit = normalize_limit(req.limit)?;
    let plan = req.pattern.plan(req.total_levels)?;
    let filter = compile_optional_filter(req.filter_cel.as_deref())?;
    let mut metrics = ScanMetrics::default();

    let (mut docs, has_more) = match &plan.range_plan {
        RangePlan::Exact { key } if !req.pattern.has_range_matcher() => {
            scan_exact(state, key, req, filter.as_ref(), now_us, &mut metrics).await?
        }
        RangePlan::SkipScan { .. } if !req.reverse && !req.pattern.has_range_matcher() => {
            skip::scan_skip(
                state,
                &plan,
                req,
                filter.as_ref(),
                limit,
                now_us,
                &mut metrics,
            )
            .await?
        }
        _ => {
            scan_sequential(
                state,
                &plan,
                req,
                filter.as_ref(),
                limit,
                now_us,
                &mut metrics,
            )
            .await?
        }
    };

    if docs.len() > limit {
        docs.truncate(limit);
    }
    let next_page_token = if has_more {
        docs.last().map(|d| d.key.clone())
    } else {
        None
    };
    metrics.docs_returned = docs.len() as u64;
    metrics.execution_micros = env.clock().now().0.saturating_sub(started_ns) / 1_000;
    Ok(ScanPage {
        documents: docs,
        next_page_token,
        metrics,
        read_position,
    })
}

async fn scan_exact(
    state: &DocumentState,
    key: &Bytes,
    req: &ScanRequest,
    filter: Option<&CelProgram>,
    now_us: u64,
    metrics: &mut ScanMetrics,
) -> Result<(Vec<StoredDocument>, bool), DocError> {
    if let Some(tok) = &req.page_token
        && ((!req.reverse && key.as_ref() <= tok.as_ref())
            || (req.reverse && key.as_ref() >= tok.as_ref()))
    {
        return Ok((Vec::new(), false));
    }
    metrics.seeks += 1;
    let Some(doc) = state.capture(key, LogPosition(0), now_us).resolve().await? else {
        return Ok((Vec::new(), false));
    };
    metrics.keys_examined += 1;
    let tuple = decode_tuple(&doc.key)?;
    if !req.pattern.matches_tuple(&tuple)
        || !skip::passes_cel_filter(filter, &doc.json, &tuple, metrics)
    {
        return Ok((Vec::new(), false));
    }
    Ok((vec![doc], false))
}

pub(super) async fn scan_sequential(
    state: &DocumentState,
    plan: &CompiledScanPlan,
    req: &ScanRequest,
    filter: Option<&CelProgram>,
    limit: usize,
    now_us: u64,
    metrics: &mut ScanMetrics,
) -> Result<(Vec<StoredDocument>, bool), DocError> {
    let (eff_start, eff_end) = effective_bounds(&plan.start, plan.end.as_ref(), req);
    if !eff_end.is_empty() && eff_start.as_ref() >= eff_end.as_ref() {
        return Ok((Vec::new(), false));
    }
    let merged = collect_merged_range(state, &eff_start, &eff_end, now_us, metrics).await?;
    let mut results = Vec::with_capacity(limit.min(128) + 1);
    let mut has_more = false;
    if req.reverse {
        for (_, doc) in merged.into_iter().rev() {
            if push_if_matches(&doc, &req.pattern, filter, limit, &mut results, metrics)? {
                has_more = true;
                break;
            }
        }
    } else {
        for (_, doc) in merged {
            if push_if_matches(&doc, &req.pattern, filter, limit, &mut results, metrics)? {
                has_more = true;
                break;
            }
        }
    }
    Ok((results, has_more))
}

pub(super) async fn collect_merged_range(
    state: &DocumentState,
    start: &Bytes,
    end: &Bytes,
    now_us: u64,
    metrics: &mut ScanMetrics,
) -> Result<BTreeMap<Bytes, StoredDocument>, DocError> {
    let (base_rows, base_stats) = state.scan_base_range_with_stats(start, end).await?;
    metrics.sst_blocks_read += base_stats.blocks_read;
    metrics.seeks += base_stats.seeks;

    let tombstones = state.tombstones();
    let mut merged = BTreeMap::new();
    for (key, rec) in base_rows {
        if tombstones.contains_key(&key) {
            continue;
        }
        if let Some(json) = rec.value
            && !rec.expiry.is_expired(now_us)
        {
            merged.insert(
                key.clone(),
                StoredDocument {
                    key,
                    json,
                    version: rec.version,
                    updated_at_micros: rec.updated_at_micros,
                    expiry: rec.expiry,
                },
            );
        }
    }

    let start_bound = Bound::Included(start.clone());
    let end_bound = if end.is_empty() {
        Bound::Unbounded
    } else {
        Bound::Excluded(end.clone())
    };
    for (key, doc) in state.live_documents().range((start_bound, end_bound)) {
        if doc.is_expired(now_us) {
            merged.remove(key);
        } else {
            merged.insert(key.clone(), doc.clone());
        }
    }
    Ok(merged)
}

fn push_if_matches(
    doc: &StoredDocument,
    pattern: &ScanPattern,
    filter: Option<&CelProgram>,
    limit: usize,
    results: &mut Vec<StoredDocument>,
    metrics: &mut ScanMetrics,
) -> Result<bool, DocError> {
    metrics.keys_examined += 1;
    let tuple = decode_tuple(&doc.key)?;
    if !pattern.matches_tuple(&tuple)
        || !skip::passes_cel_filter(filter, &doc.json, &tuple, metrics)
    {
        return Ok(false);
    }
    if results.len() == limit {
        return Ok(true);
    }
    results.push(doc.clone());
    Ok(false)
}

pub(crate) use skip::compile_optional_filter;
pub(super) use skip::key_successor;
use skip::{component_matches, effective_bounds, normalize_limit};
