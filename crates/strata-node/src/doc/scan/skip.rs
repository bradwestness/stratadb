//! Wildcard skip-scan seek loop with automatic sequential fallback after 64 empty seeks (`S1`).

use std::ops::Bound;

use bytes::Bytes;
use strata_keys::{KeyElement, KeyTuple, decode_tuple, next_skip_seek_key};

use crate::cel::{CelMatch, CelProgram};
use crate::doc::error::DocError;
use crate::doc::state::DocumentState;
use crate::doc::types::StoredDocument;

use super::{
    CompiledScanPlan, DEFAULT_SCAN_LIMIT, MAX_SCAN_LIMIT, SKIP_SCAN_FALLBACK_EMPTY_SEEKS,
    ScanMetrics, ScanRequest,
};

pub(in crate::doc) fn key_successor(key: &[u8]) -> Bytes {
    let mut out = Vec::with_capacity(key.len() + 1);
    out.extend_from_slice(key);
    out.push(0x00);
    Bytes::from(out)
}

pub(super) fn normalize_limit(limit: usize) -> Result<usize, DocError> {
    if limit == 0 {
        return Ok(DEFAULT_SCAN_LIMIT);
    }
    if limit > MAX_SCAN_LIMIT {
        return Err(DocError::InvalidRequest(format!(
            "scan limit {limit} exceeds maximum {MAX_SCAN_LIMIT}"
        )));
    }
    Ok(limit)
}

pub(crate) fn compile_optional_filter(expr: Option<&str>) -> Result<Option<CelProgram>, DocError> {
    expr.map(CelProgram::compile)
        .transpose()
        .map_err(|e| DocError::InvalidRequest(e.to_string()))
}

pub(super) fn passes_cel_filter(
    filter: Option<&CelProgram>,
    json: &[u8],
    tuple: &KeyTuple,
    metrics: &mut ScanMetrics,
) -> bool {
    let Some(program) = filter else {
        return true;
    };
    match program.eval_bool(json, tuple) {
        CelMatch::Matched => true,
        CelMatch::NotMatched => false,
        CelMatch::RuntimeError => {
            metrics.filter_errors += 1;
            false
        }
    }
}

pub(super) fn effective_bounds(
    start: &Bytes,
    end: Option<&Bytes>,
    req: &ScanRequest,
) -> (Bytes, Bytes) {
    let mut lo = start.clone();
    let mut hi = end.cloned().unwrap_or_default();
    if let Some(tok) = &req.page_token {
        if req.reverse {
            if hi.is_empty() || tok.as_ref() < hi.as_ref() {
                hi = tok.clone();
            }
        } else {
            let after = key_successor(tok);
            if after.as_ref() > lo.as_ref() {
                lo = after;
            }
        }
    }
    (lo, hi)
}

fn initial_skip_cursor(plan: &CompiledScanPlan, req: &ScanRequest) -> Bytes {
    match &req.page_token {
        Some(tok) => {
            let after = key_successor(tok);
            if after > plan.start {
                after
            } else {
                plan.start.clone()
            }
        }
        None => plan.start.clone(),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn scan_skip(
    state: &DocumentState,
    plan: &CompiledScanPlan,
    req: &ScanRequest,
    filter: Option<&CelProgram>,
    limit: usize,
    now_us: u64,
    metrics: &mut ScanMetrics,
) -> Result<(Vec<StoredDocument>, bool), DocError> {
    metrics.used_skip_scan = true;
    let end = plan.end.clone().unwrap_or_default();
    let mut cursor = initial_skip_cursor(plan, req);

    let mut results = Vec::with_capacity(limit.min(128) + 1);
    let mut empty_seeks: u64 = 0;

    while end.is_empty() || cursor.as_ref() < end.as_ref() {
        let Some(doc) = next_live_ge(state, &cursor, &end, now_us, metrics).await? else {
            return Ok((results, false));
        };
        metrics.keys_examined += 1;
        let tuple = decode_tuple(&doc.key)?;
        if req.pattern.matches_tuple(&tuple) {
            empty_seeks = 0;
            let next_cursor = key_successor(&doc.key);
            if passes_cel_filter(filter, &doc.json, &tuple, metrics) {
                if results.len() == limit {
                    return Ok((results, true));
                }
                results.push(doc);
            }
            cursor = next_cursor;
            continue;
        }

        empty_seeks += 1;
        if empty_seeks >= SKIP_SCAN_FALLBACK_EMPTY_SEEKS {
            metrics.fallback_to_sequential = true;
            let tail_start = key_successor(&doc.key);
            let has_more = finish_sequential_tail(
                state,
                &tail_start,
                &end,
                req,
                filter,
                limit,
                now_us,
                &mut results,
                metrics,
            )
            .await?;
            return Ok((results, has_more));
        }

        match next_skip_seek_key(&plan.key_pattern, &tuple)? {
            Some(seek_target) if seek_target.as_ref() > doc.key.as_ref() => {
                cursor = seek_target;
            }
            Some(_) => cursor = key_successor(&doc.key),
            None => return Ok((results, false)),
        }
    }
    Ok((results, false))
}

#[allow(clippy::too_many_arguments)]
async fn finish_sequential_tail(
    state: &DocumentState,
    tail_start: &Bytes,
    end: &Bytes,
    req: &ScanRequest,
    filter: Option<&CelProgram>,
    limit: usize,
    now_us: u64,
    results: &mut Vec<StoredDocument>,
    metrics: &mut ScanMetrics,
) -> Result<bool, DocError> {
    let mut cursor = tail_start.clone();
    while end.is_empty() || cursor.as_ref() < end.as_ref() {
        let Some(doc) = next_live_ge(state, &cursor, end, now_us, metrics).await? else {
            return Ok(false);
        };
        cursor = key_successor(&doc.key);
        metrics.keys_examined += 1;
        let tuple = decode_tuple(&doc.key)?;
        if !req.pattern.matches_tuple(&tuple)
            || !passes_cel_filter(filter, &doc.json, &tuple, metrics)
        {
            continue;
        }
        if results.len() == limit {
            return Ok(true);
        }
        results.push(doc);
    }
    Ok(false)
}

pub(in crate::doc) async fn next_live_ge(
    state: &DocumentState,
    start: &Bytes,
    end: &Bytes,
    now_us: u64,
    metrics: &mut ScanMetrics,
) -> Result<Option<StoredDocument>, DocError> {
    let mut cursor = start.clone();
    loop {
        if !end.is_empty() && cursor.as_ref() >= end.as_ref() {
            return Ok(None);
        }
        let mem_candidate = next_mem_live_ge(state, &cursor, end, now_us);
        let base_end = match (&mem_candidate, end.is_empty()) {
            (Some(mem), _) => mem.key.clone(),
            (None, false) => end.clone(),
            (None, true) => Bytes::new(),
        };
        let (base_rec, seek_stats) = state.seek_base_ge(&cursor, &base_end).await?;
        metrics.seeks += seek_stats.seeks.max(1);
        metrics.sst_blocks_read += seek_stats.blocks_read;

        let Some(rec) = base_rec else {
            return Ok(mem_candidate);
        };
        if state.tombstones().contains_key(&rec.key)
            || state.live_documents().contains_key(&rec.key)
        {
            cursor = key_successor(&rec.key);
            continue;
        }
        if let Some(json) = rec.value
            && !rec.expiry.is_expired(now_us)
        {
            return Ok(Some(StoredDocument {
                key: rec.key,
                json,
                version: rec.version,
                updated_at_micros: rec.updated_at_micros,
                expiry: rec.expiry,
            }));
        }
        cursor = key_successor(&rec.key);
    }
}

pub(in crate::doc) async fn prev_live_lt(
    state: &DocumentState,
    start: &Bytes,
    end: &Bytes,
    now_us: u64,
    metrics: &mut ScanMetrics,
) -> Result<Option<StoredDocument>, DocError> {
    let mut cursor_end = end.clone();
    loop {
        if !cursor_end.is_empty() && cursor_end.as_ref() <= start.as_ref() {
            return Ok(None);
        }
        let mem_candidate = prev_mem_live_lt(state, start, &cursor_end, now_us);
        let base_start = match &mem_candidate {
            Some(mem) => key_successor(&mem.key),
            None => start.clone(),
        };
        let (base_rec, seek_stats) = state.seek_base_lt(&base_start, &cursor_end).await?;
        metrics.seeks += seek_stats.seeks.max(1);
        metrics.sst_blocks_read += seek_stats.blocks_read;

        let Some(rec) = base_rec else {
            return Ok(mem_candidate);
        };
        if state.tombstones().contains_key(&rec.key)
            || state.live_documents().contains_key(&rec.key)
        {
            cursor_end = rec.key;
            continue;
        }
        if let Some(json) = rec.value
            && !rec.expiry.is_expired(now_us)
        {
            return Ok(Some(StoredDocument {
                key: rec.key,
                json,
                version: rec.version,
                updated_at_micros: rec.updated_at_micros,
                expiry: rec.expiry,
            }));
        }
        cursor_end = rec.key;
    }
}

pub(super) fn component_matches(comp: &super::ScanComponent, actual: &KeyElement) -> bool {
    match comp {
        super::ScanComponent::Exact(expected) => actual == expected,
        super::ScanComponent::Any => true,
        super::ScanComponent::Range { start, end } => {
            let above_start = match start {
                None => true,
                Some((lo, true)) => actual >= lo,
                Some((lo, false)) => actual > lo,
            };
            let below_end = match end {
                None => true,
                Some((hi, true)) => actual <= hi,
                Some((hi, false)) => actual < hi,
            };
            above_start && below_end
        }
    }
}

fn next_mem_live_ge(
    state: &DocumentState,
    start: &Bytes,
    end: &Bytes,
    now_us: u64,
) -> Option<StoredDocument> {
    let start_bound = Bound::Included(start.clone());
    let end_bound = if end.is_empty() {
        Bound::Unbounded
    } else {
        Bound::Excluded(end.clone())
    };
    for (_, doc) in state.live_documents().range((start_bound, end_bound)) {
        if !doc.is_expired(now_us) {
            return Some(doc.clone());
        }
    }
    None
}

fn prev_mem_live_lt(
    state: &DocumentState,
    start: &Bytes,
    end: &Bytes,
    now_us: u64,
) -> Option<StoredDocument> {
    let start_bound = Bound::Included(start.clone());
    let end_bound = if end.is_empty() {
        Bound::Unbounded
    } else {
        Bound::Excluded(end.clone())
    };
    for (_, doc) in state.live_documents().range((start_bound, end_bound)).rev() {
        if !doc.is_expired(now_us) {
            return Some(doc.clone());
        }
    }
    None
}
