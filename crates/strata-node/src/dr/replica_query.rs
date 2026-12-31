//! Pure query filtering, bounds, TTL visibility, and CEL helpers for [`StandbyReadReplica`](super::replica::StandbyReadReplica).

use std::ops::Bound;

use bytes::Bytes;
use strata_keys::{KeyTuple, decode_tuple};

use crate::cel::{CelMatch, CelProgram};
use crate::doc::{DEFAULT_SCAN_LIMIT, MAX_SCAN_LIMIT, ScanMetrics, ScanRequest, StoredDocument};

use super::DrError;
use super::replica_replay::ReplicaEntry;

pub(super) fn live_entry(entry: &ReplicaEntry, now_us: u64) -> Option<&StoredDocument> {
    let ReplicaEntry::Live(doc) = entry else {
        return None;
    };
    (!doc.expiry.is_expired(now_us)).then_some(doc)
}

pub(super) fn normalize_scan_limit(limit: usize) -> Result<usize, DrError> {
    if limit == 0 {
        return Ok(DEFAULT_SCAN_LIMIT);
    }
    if limit > MAX_SCAN_LIMIT {
        return Err(crate::doc::DocError::InvalidRequest(format!(
            "scan limit {limit} exceeds maximum {MAX_SCAN_LIMIT}"
        ))
        .into());
    }
    Ok(limit)
}

pub(super) fn scan_bounds(
    start: &Bytes,
    end: Option<&Bytes>,
    req: &ScanRequest,
) -> (Bound<Bytes>, Bound<Bytes>) {
    let mut lo = if start.is_empty() {
        Bound::Unbounded
    } else {
        Bound::Included(start.clone())
    };
    let mut hi = match end {
        Some(e) if !e.is_empty() => Bound::Excluded(e.clone()),
        _ => Bound::Unbounded,
    };
    if let Some(tok) = req.page_token.as_ref() {
        if req.reverse {
            hi = Bound::Excluded(tok.clone());
        } else {
            lo = Bound::Excluded(tok.clone());
        }
    }
    (lo, hi)
}

pub(super) fn match_scan_pattern(
    encoded_key: &[u8],
    pattern: &crate::doc::ScanPattern,
) -> Option<KeyTuple> {
    let tuple = decode_tuple(encoded_key).ok()?;
    pattern.matches_tuple(&tuple).then_some(tuple)
}

pub(super) fn matches_cel(
    doc: &StoredDocument,
    key: &KeyTuple,
    filter: Option<&CelProgram>,
    metrics: &mut ScanMetrics,
) -> bool {
    let Some(prog) = filter else {
        return true;
    };
    match prog.eval_bool(&doc.json, key) {
        CelMatch::Matched => true,
        CelMatch::NotMatched => false,
        CelMatch::RuntimeError => {
            metrics.filter_errors = metrics.filter_errors.saturating_add(1);
            false
        }
    }
}

pub(super) fn compile_optional_cel(src: Option<&str>) -> Result<Option<CelProgram>, DrError> {
    src.filter(|s| !s.trim().is_empty())
        .map(CelProgram::compile)
        .transpose()
        .map_err(|e| crate::doc::DocError::InvalidRequest(e.to_string()).into())
}
