//! Prefix-pruned and skip-scan range queries over merged SST bases + stateless `OblogOwner`
//! overlays (`S1`, `T1`).

use std::collections::BTreeMap;
use std::ops::Bound;

use bytes::Bytes;
use strata_keys::{RangePlan, decode_tuple, next_skip_seek_key};
use strata_substrate::{Clock, Env};

use crate::cel::{CelMatch, CelProgram};
use crate::doc::{
    CompiledScanPlan, DEFAULT_SCAN_LIMIT, DocumentVersion, MAX_SCAN_LIMIT,
    SKIP_SCAN_FALLBACK_EMPTY_SEEKS, ScanMetrics, ScanPage, ScanRequest, StoredDocument,
};
use crate::sst::{BaseSnapshot, SstRecord};

use super::cache::OblogOverlayEntry;
use super::storage::record_to_warm;
use super::{OblogError, OblogOwner, WarmDocument};

impl OblogOwner {
    /// Scans all live documents in `[start, end)` (`end` empty = unbounded), merging the folded
    /// SST base with the active in-memory overlay.
    pub async fn scan_range_docs_merged<E: Env>(
        &self,
        env: &E,
        start: &[u8],
        end: &[u8],
    ) -> Result<BTreeMap<Bytes, WarmDocument>, OblogError> {
        if !end.is_empty() && start >= end {
            return Ok(BTreeMap::new());
        }
        let mut merged = BTreeMap::new();
        let mut sst_applied = strata_substrate::LogPosition(0);
        if self.has_sst_base {
            let scope = self.manifest_scope()?;
            let snapshot = BaseSnapshot::load(env, scope)
                .await
                .map_err(crate::doc::FoldError::Objects)?;
            sst_applied = snapshot.applied_position();
            let (sst_records, _) = snapshot
                .scan_range_with_stats(start, end)
                .await
                .map_err(crate::doc::FoldError::Objects)?;
            for (k, rec) in sst_records {
                if let Some(warm) = record_to_warm(&rec) {
                    merged.insert(k, warm);
                }
            }
        }
        apply_overlay_to_range(&self.overlay, start, end, sst_applied, &mut merged);
        Ok(merged)
    }

    /// Executes a pattern-pruned / skip-scan `ScanRequest` across both the folded SST base and
    /// active in-memory overlay, respecting `page_token`, `reverse`, TTL expiry, and `filter_cel`.
    pub async fn scan_merged<E: Env>(
        &self,
        env: &E,
        req: &ScanRequest,
        now_us: u64,
    ) -> Result<ScanPage, OblogError> {
        let scope = if self.has_sst_base {
            Some(self.manifest_scope()?)
        } else {
            None
        };
        scan_overlay_and_sst(env, scope, &self.overlay, self.commit_index, req, now_us).await
    }
}

/// Executes a pattern-pruned / skip-scan query over an explicit `(sst_scope, overlay)` snapshot
/// without requiring callers to hold a lock across async SST I/O.
pub async fn scan_overlay_and_sst<E: Env>(
    env: &E,
    sst_scope: Option<crate::sst::manifest::ManifestScope>,
    overlay: &BTreeMap<Bytes, OblogOverlayEntry>,
    read_position: strata_substrate::LogPosition,
    req: &ScanRequest,
    now_us: u64,
) -> Result<ScanPage, OblogError> {
    let started_ns = env.clock().now().0;
    let limit = normalize_scan_limit(req.limit)?;
    let cel = compile_scan_cel(req.filter_cel.as_deref())?;
    let compiled = req
        .pattern
        .plan(req.total_levels)
        .map_err(|e| OblogError::Repl(crate::repl::ReplError::InvalidRequest(e.to_string())))?;

    let (eff_start, eff_end) =
        tighten_range_with_page_token(&compiled.start, compiled.end.as_deref(), req);
    let mut metrics = ScanMetrics::default();
    if !eff_end.is_empty() && eff_start.as_ref() >= eff_end.as_ref() {
        metrics.execution_micros = env.clock().now().0.saturating_sub(started_ns) / 1_000;
        return Ok(ScanPage {
            documents: Vec::new(),
            next_page_token: None,
            metrics,
            read_position,
        });
    }
    let (merged, effective_pos) = if let Some(scope) = sst_scope {
        let snapshot = BaseSnapshot::load(env, scope)
            .await
            .map_err(crate::doc::FoldError::Objects)?;
        let pos = read_position.max(snapshot.applied_position());
        let m = load_merged_candidates(
            &snapshot,
            overlay,
            &compiled,
            req,
            cel.as_ref(),
            now_us,
            limit,
            &eff_start,
            &eff_end,
            &mut metrics,
        )
        .await?;
        (m, pos)
    } else {
        let mut m = BTreeMap::new();
        apply_overlay_to_range(
            overlay,
            &eff_start,
            &eff_end,
            strata_substrate::LogPosition(0),
            &mut m,
        );
        (m, read_position)
    };

    let (documents, has_more) =
        collect_matching_page(&merged, req, cel.as_ref(), now_us, limit, &mut metrics);
    let next_page_token = has_more
        .then(|| documents.last().map(|d| d.key.clone()))
        .flatten();
    metrics.docs_returned = documents.len() as u64;
    metrics.execution_micros = env.clock().now().0.saturating_sub(started_ns) / 1_000;
    Ok(ScanPage {
        documents,
        next_page_token,
        metrics,
        read_position: effective_pos,
    })
}

fn normalize_scan_limit(limit: usize) -> Result<usize, OblogError> {
    if limit == 0 {
        Ok(DEFAULT_SCAN_LIMIT)
    } else if limit > MAX_SCAN_LIMIT {
        Err(OblogError::Repl(crate::repl::ReplError::InvalidRequest(
            format!("scan limit {limit} exceeds maximum {MAX_SCAN_LIMIT}"),
        )))
    } else {
        Ok(limit)
    }
}

fn compile_scan_cel(expr: Option<&str>) -> Result<Option<CelProgram>, OblogError> {
    expr.map(CelProgram::compile).transpose().map_err(|e| {
        OblogError::Repl(crate::repl::ReplError::InvalidRequest(format!(
            "invalid filter_cel: {e}"
        )))
    })
}

fn tighten_range_with_page_token(
    start: &Bytes,
    end: Option<&[u8]>,
    req: &ScanRequest,
) -> (Bytes, Bytes) {
    let mut eff_start = start.clone();
    let mut eff_end = end.map_or_else(Bytes::new, Bytes::copy_from_slice);
    if let Some(tok) = &req.page_token {
        if req.reverse {
            if eff_end.is_empty() || tok.as_ref() < eff_end.as_ref() {
                eff_end = tok.clone();
            }
        } else {
            let succ = key_successor(tok);
            if succ > eff_start {
                eff_start = succ;
            }
        }
    }
    (eff_start, eff_end)
}

#[allow(clippy::too_many_arguments)]
async fn load_merged_candidates<S: strata_substrate::ObjectStore>(
    snapshot: &BaseSnapshot<'_, S>,
    overlay: &BTreeMap<Bytes, OblogOverlayEntry>,
    compiled: &CompiledScanPlan,
    req: &ScanRequest,
    cel: Option<&CelProgram>,
    now_us: u64,
    limit: usize,
    eff_start: &[u8],
    eff_end: &[u8],
    metrics: &mut ScanMetrics,
) -> Result<BTreeMap<Bytes, WarmDocument>, OblogError> {
    if !req.reverse
        && !req.pattern.has_range_matcher()
        && let RangePlan::SkipScan { .. } = &compiled.range_plan
    {
        return skip_scan_sst_and_overlay(
            snapshot, overlay, compiled, req, cel, now_us, limit, eff_start, eff_end, metrics,
        )
        .await;
    }
    range_scan_sst_and_overlay(snapshot, overlay, eff_start, eff_end, metrics).await
}

async fn range_scan_sst_and_overlay<S: strata_substrate::ObjectStore>(
    snapshot: &BaseSnapshot<'_, S>,
    overlay: &BTreeMap<Bytes, OblogOverlayEntry>,
    start: &[u8],
    end: &[u8],
    metrics: &mut ScanMetrics,
) -> Result<BTreeMap<Bytes, WarmDocument>, OblogError> {
    let (sst_records, stats) = snapshot
        .scan_range_with_stats(start, end)
        .await
        .map_err(crate::doc::FoldError::Objects)?;
    metrics.sst_blocks_read += stats.blocks_read;
    metrics.seeks += stats.seeks;
    let mut merged = BTreeMap::new();
    for (k, rec) in sst_records {
        if let Some(warm) = record_to_warm(&rec) {
            merged.insert(k, warm);
        }
    }
    apply_overlay_to_range(
        overlay,
        start,
        end,
        snapshot.applied_position(),
        &mut merged,
    );
    Ok(merged)
}

#[allow(clippy::too_many_arguments)]
async fn skip_scan_sst_and_overlay<S: strata_substrate::ObjectStore>(
    snapshot: &BaseSnapshot<'_, S>,
    overlay: &BTreeMap<Bytes, OblogOverlayEntry>,
    compiled: &CompiledScanPlan,
    req: &ScanRequest,
    cel: Option<&CelProgram>,
    now_us: u64,
    limit: usize,
    eff_start: &[u8],
    eff_end: &[u8],
    metrics: &mut ScanMetrics,
) -> Result<BTreeMap<Bytes, WarmDocument>, OblogError> {
    metrics.used_skip_scan = true;
    let mut merged = BTreeMap::new();
    let mut cursor = Bytes::copy_from_slice(eff_start);
    let mut empty_seeks = 0_u64;
    let mut matched_live = 0_usize;
    let stop_after = limit.saturating_add(1);
    while eff_end.is_empty() || cursor.as_ref() < eff_end {
        let (sst_opt, stats) = snapshot
            .seek_ge(&cursor, eff_end)
            .await
            .map_err(crate::doc::FoldError::Objects)?;
        metrics.sst_blocks_read += stats.blocks_read;
        metrics.seeks += stats.seeks;
        let ov_opt = overlay
            .range((Bound::Included(cursor.clone()), bound_end(eff_end)))
            .next()
            .map(|(k, e)| (k.clone(), e));
        let Some(next_key) = pick_smaller_key(sst_opt.as_ref(), ov_opt.as_ref()) else {
            break;
        };
        if let Ok(tuple) = decode_tuple(&next_key) {
            if req.pattern.matches_tuple(&tuple) {
                empty_seeks = 0;
                if let Some(doc) = insert_merged_key(
                    &next_key,
                    sst_opt.as_ref(),
                    ov_opt.as_ref(),
                    snapshot.applied_position(),
                    &mut merged,
                ) && doc_passes_live_filter(&doc, &tuple, cel, now_us)
                {
                    matched_live += 1;
                    if matched_live >= stop_after {
                        break;
                    }
                }
                cursor = key_successor(&next_key);
                continue;
            }
            empty_seeks += 1;
            if empty_seeks >= SKIP_SCAN_FALLBACK_EMPTY_SEEKS {
                metrics.fallback_to_sequential = true;
                let tail =
                    range_scan_sst_and_overlay(snapshot, overlay, &next_key, eff_end, metrics)
                        .await?;
                merged.extend(tail);
                break;
            }
            match next_skip_seek_key(&compiled.key_pattern, &tuple) {
                Ok(Some(jumped)) if jumped > next_key => {
                    cursor = jumped;
                    continue;
                }
                Ok(None) => break,
                _ => {}
            }
        }
        cursor = key_successor(&next_key);
    }
    Ok(merged)
}

fn doc_passes_live_filter(
    doc: &WarmDocument,
    tuple: &strata_keys::KeyTuple,
    cel: Option<&CelProgram>,
    now_us: u64,
) -> bool {
    if doc.expiry.is_expired(now_us) {
        return false;
    }
    match cel {
        None => true,
        Some(program) => matches!(program.eval_bool(&doc.json, tuple), CelMatch::Matched),
    }
}

fn key_successor(key: &[u8]) -> Bytes {
    let mut succ = Vec::with_capacity(key.len() + 1);
    succ.extend_from_slice(key);
    succ.push(0x00);
    Bytes::from(succ)
}

fn pick_smaller_key(
    sst_opt: Option<&SstRecord>,
    ov_opt: Option<&(Bytes, &OblogOverlayEntry)>,
) -> Option<Bytes> {
    match (sst_opt.map(|r| &r.key), ov_opt.map(|(k, _)| k)) {
        (None, None) => None,
        (Some(sk), None) => Some(sk.clone()),
        (None, Some(ok)) => Some(ok.clone()),
        (Some(sk), Some(ok)) => Some(sk.min(ok).clone()),
    }
}

fn entry_position(entry: &OblogOverlayEntry) -> strata_substrate::LogPosition {
    match entry {
        OblogOverlayEntry::Put(doc) => doc.position,
        OblogOverlayEntry::Delete { position, .. } => *position,
    }
}

fn insert_merged_key(
    key: &Bytes,
    sst_opt: Option<&SstRecord>,
    ov_opt: Option<&(Bytes, &OblogOverlayEntry)>,
    sst_applied: strata_substrate::LogPosition,
    out: &mut BTreeMap<Bytes, WarmDocument>,
) -> Option<WarmDocument> {
    if let Some((ok, entry)) = ov_opt
        && ok == key
        && entry_position(entry) > sst_applied
    {
        if let OblogOverlayEntry::Put(doc) = entry {
            out.insert(key.clone(), doc.clone());
            return Some(doc.clone());
        }
        return None;
    }
    if let Some(rec) = sst_opt
        && rec.key == *key
        && let Some(warm) = record_to_warm(rec)
    {
        out.insert(key.clone(), warm.clone());
        return Some(warm);
    }
    None
}

fn apply_overlay_to_range(
    overlay: &BTreeMap<Bytes, OblogOverlayEntry>,
    start: &[u8],
    end: &[u8],
    sst_applied: strata_substrate::LogPosition,
    merged: &mut BTreeMap<Bytes, WarmDocument>,
) {
    if !end.is_empty() && start >= end {
        return;
    }
    let start_bound = if start.is_empty() {
        Bound::Unbounded
    } else {
        Bound::Included(Bytes::copy_from_slice(start))
    };
    for (k, entry) in overlay.range((start_bound, bound_end(end))) {
        if entry_position(entry) <= sst_applied {
            continue;
        }
        match entry {
            OblogOverlayEntry::Put(doc) => {
                merged.insert(k.clone(), doc.clone());
            }
            OblogOverlayEntry::Delete { .. } => {
                merged.remove(k);
            }
        }
    }
}

fn bound_end(end: &[u8]) -> Bound<Bytes> {
    if end.is_empty() {
        Bound::Unbounded
    } else {
        Bound::Excluded(Bytes::copy_from_slice(end))
    }
}

fn collect_matching_page(
    merged: &BTreeMap<Bytes, WarmDocument>,
    req: &ScanRequest,
    cel: Option<&CelProgram>,
    now_us: u64,
    limit: usize,
    metrics: &mut ScanMetrics,
) -> (Vec<StoredDocument>, bool) {
    let mut out = Vec::with_capacity(limit.min(256));
    let mut has_more = false;
    let bounds = match (&req.page_token, req.reverse) {
        (Some(tok), false) => (Bound::Excluded(tok.clone()), Bound::Unbounded),
        (Some(tok), true) => (Bound::Unbounded, Bound::Excluded(tok.clone())),
        (None, _) => (Bound::Unbounded, Bound::Unbounded),
    };
    let iter: Box<dyn Iterator<Item = (&Bytes, &WarmDocument)> + '_> = if req.reverse {
        Box::new(merged.range(bounds).rev())
    } else {
        Box::new(merged.range(bounds))
    };
    for (k, warm) in iter {
        if !entry_matches_scan(k, warm, req, cel, now_us, metrics) {
            continue;
        }
        if out.len() == limit {
            has_more = true;
            break;
        }
        out.push(StoredDocument {
            key: k.clone(),
            json: warm.json.clone(),
            version: DocumentVersion {
                epoch: warm.epoch,
                position: warm.position,
            },
            updated_at_micros: warm.updated_at_micros,
            expiry: warm.expiry,
        });
    }
    (out, has_more)
}

fn entry_matches_scan(
    key: &[u8],
    warm: &WarmDocument,
    req: &ScanRequest,
    cel: Option<&CelProgram>,
    now_us: u64,
    metrics: &mut ScanMetrics,
) -> bool {
    if warm.expiry.is_expired(now_us) {
        return false;
    }
    metrics.keys_examined += 1;
    let Ok(tuple) = decode_tuple(key) else {
        return false;
    };
    if !req.pattern.matches_tuple(&tuple) {
        return false;
    }
    let Some(prog) = cel else {
        return true;
    };
    match prog.eval_bool(&warm.json, &tuple) {
        CelMatch::Matched => true,
        CelMatch::NotMatched => false,
        CelMatch::RuntimeError => {
            metrics.filter_errors += 1;
            false
        }
    }
}
