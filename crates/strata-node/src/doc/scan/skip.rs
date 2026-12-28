//! Wildcard skip-scan seek loop with automatic sequential fallback after 64 empty seeks (`S1`).

use std::ops::Bound;

use bytes::Bytes;
use strata_keys::{decode_tuple, next_skip_seek_key};

use crate::doc::error::DocError;
use crate::doc::state::DocumentState;
use crate::doc::types::StoredDocument;

use super::{
    CompiledScanPlan, SKIP_SCAN_FALLBACK_EMPTY_SEEKS, ScanMetrics, ScanRequest,
    collect_merged_range, key_successor,
};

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

pub(super) async fn scan_skip(
    state: &DocumentState,
    plan: &CompiledScanPlan,
    req: &ScanRequest,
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
            if results.len() == limit {
                return Ok((results, true));
            }
            let next_cursor = key_successor(&doc.key);
            results.push(doc);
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
    limit: usize,
    now_us: u64,
    results: &mut Vec<StoredDocument>,
    metrics: &mut ScanMetrics,
) -> Result<bool, DocError> {
    if !end.is_empty() && tail_start.as_ref() >= end.as_ref() {
        return Ok(false);
    }
    let merged = collect_merged_range(state, tail_start, end, now_us, metrics).await?;
    for (_, doc) in merged {
        metrics.keys_examined += 1;
        let tuple = decode_tuple(&doc.key)?;
        if !req.pattern.matches_tuple(&tuple) {
            continue;
        }
        if results.len() == limit {
            return Ok(true);
        }
        results.push(doc);
    }
    Ok(false)
}

async fn next_live_ge(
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
