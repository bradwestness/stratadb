//! Global secondary index verified scanner with dead-marker skipping and `sourceVersion`
//! verification (`X1`).

use bytes::Bytes;
use strata_keys::is_keyspace_internal_key;
use strata_substrate::Env;

use crate::catalog::{IndexDef, IndexScope, KeyspaceSchema};
use crate::cel::{CelMatch, CelProgram};
use crate::doc::{
    DEFAULT_SCAN_LIMIT, DocError, GetManyRequest, MAX_GET_MANY_KEYS, PartitionDocumentStore,
    ScanComponent, ScanRequest, StoredDocument,
};

use super::extract::{
    build_global_index_scan_pattern, extract_index_key, extract_source_key_from_index_key,
};
use super::global::mark_index_entry_dead_if_unchanged;
use super::{IndexEntryDoc, IndexError, check_index_queryable};

/// Options for scanning a global secondary index (`X1`, conformance `IX-01`..`IX-06`).
#[derive(Clone, Debug)]
#[allow(clippy::struct_excessive_bools)]
pub struct GlobalIndexScanOptions {
    pub levels: Vec<ScanComponent>,
    pub filter_cel: Option<String>,
    pub limit: usize,
    pub page_token: Option<Bytes>,
    pub reverse: bool,
    /// When `true` (default), verifies each fetched source doc via `sourceVersion` fast-path
    /// or re-extraction so stale entries are never returned (`X1`).
    pub verify: bool,
    /// When `true`, allows scanning an index still in `IndexState::Building`.
    pub allow_partial: bool,
    /// When `true` and `verify == true`, marks confirmed-stale entries with `dead: true`.
    pub mark_dead_on_stale: bool,
}

impl Default for GlobalIndexScanOptions {
    fn default() -> Self {
        Self {
            levels: Vec::new(),
            filter_cel: None,
            limit: DEFAULT_SCAN_LIMIT,
            page_token: None,
            reverse: false,
            verify: true,
            allow_partial: false,
            mark_dead_on_stale: true,
        }
    }
}

/// Result of scanning a global secondary index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GlobalIndexScanResult {
    pub documents: Vec<StoredDocument>,
    pub next_page_token: Option<Bytes>,
    pub index_entries_scanned: u64,
    pub dead_entries_skipped: u64,
    pub stale_entries_filtered: u64,
    pub filter_errors: u64,
}

/// One live, non-dead candidate entry read from a global secondary index partition.
#[derive(Clone, Debug)]
pub struct LiveCandidate {
    pub index_key: Bytes,
    pub source_key: Bytes,
    pub entry: IndexEntryDoc,
}

/// Outcome of verifying one [`LiveCandidate`] against its authoritative source document.
#[derive(Clone, Debug)]
pub enum CandidateVerification {
    /// Entry matched source document and optional post-filter.
    Matched(StoredDocument),
    /// Entry matched source document, but was filtered out by CEL post-filter.
    FilteredOut,
    /// Entry is stale (source doc missing or re-extracted key changed) and may be marked dead.
    Stale,
}

/// Scans a global secondary index in index key order, skips dead markers, fetches source documents
/// via `GetMany` with optional CEL pushdown, and verifies `source_version` / re-extracted keys
/// when `opts.verify == true` (`X1`).
#[allow(clippy::too_many_arguments)]
pub async fn scan_global_index<ES: Env, EI: Env>(
    source_store: &mut PartitionDocumentStore,
    source_env: &ES,
    index_store: &mut PartitionDocumentStore,
    index_env: &EI,
    schema: &KeyspaceSchema,
    index_name: &str,
    opts: &GlobalIndexScanOptions,
) -> Result<GlobalIndexScanResult, IndexError> {
    let idx = check_index_queryable(schema, index_name, opts.allow_partial)?;
    if idx.scope != IndexScope::Global {
        return Err(IndexError::ScopeMismatch {
            index: index_name.to_owned(),
            expected: "global",
        });
    }
    let limit = if opts.limit == 0 {
        DEFAULT_SCAN_LIMIT
    } else {
        opts.limit
    };
    let pattern = build_global_index_scan_pattern(&opts.levels);
    let total_levels = idx.key_levels.len() + 1;
    let page_size = limit.clamp(1, MAX_GET_MANY_KEYS);
    let mut page_token = opts.page_token.clone();
    let mut result = GlobalIndexScanResult {
        documents: Vec::new(),
        next_page_token: None,
        index_entries_scanned: 0,
        dead_entries_skipped: 0,
        stale_entries_filtered: 0,
        filter_errors: 0,
    };

    loop {
        let index_page = index_store
            .scan_linearizable(
                index_env,
                &ScanRequest {
                    pattern: pattern.clone(),
                    total_levels,
                    limit: page_size,
                    page_token,
                    reverse: opts.reverse,
                    ..ScanRequest::default()
                },
            )
            .await?;
        let page_has_more = index_page.next_page_token.is_some();
        let candidates = collect_live_candidates(index_page.documents, &mut result)?;
        if !candidates.is_empty() {
            resolve_and_verify_candidates(
                source_store,
                source_env,
                index_store,
                index_env,
                schema,
                idx,
                opts,
                limit,
                page_has_more,
                candidates,
                &mut result,
            )
            .await?;
        }
        if result.documents.len() >= limit {
            break;
        }
        let Some(next_tok) = index_page.next_page_token else {
            break;
        };
        page_token = Some(next_tok);
    }
    Ok(result)
}

/// Extracts non-internal, non-dead [`LiveCandidate`] entries from a page of global index docs.
pub fn collect_live_candidates(
    docs: Vec<StoredDocument>,
    result: &mut GlobalIndexScanResult,
) -> Result<Vec<LiveCandidate>, IndexError> {
    let mut out = Vec::with_capacity(docs.len());
    for raw in docs {
        if is_keyspace_internal_key(&raw.key) {
            continue;
        }
        result.index_entries_scanned += 1;
        let entry: IndexEntryDoc = serde_json::from_slice(&raw.json)?;
        if entry.dead {
            result.dead_entries_skipped += 1;
            continue;
        }
        let source_key = extract_source_key_from_index_key(&raw.key)?;
        out.push(LiveCandidate {
            index_key: raw.key,
            source_key,
            entry,
        });
    }
    Ok(out)
}

/// Verifies one [`LiveCandidate`] against its fetched authoritative source document (without
/// performing any dead-marker writes so callers can batch/route writes safely across partitions).
pub fn verify_fetched_candidate_doc(
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    opts: &GlobalIndexScanOptions,
    cand: &LiveCandidate,
    fetched: Option<StoredDocument>,
    post_filter: Option<&CelProgram>,
    result: &mut GlobalIndexScanResult,
) -> Result<CandidateVerification, IndexError> {
    let Some(doc) = fetched else {
        if opts.verify {
            result.stale_entries_filtered += 1;
            return Ok(CandidateVerification::Stale);
        }
        return Ok(CandidateVerification::FilteredOut);
    };

    if opts.verify && doc.version != cand.entry.source_version() {
        let re_extracted = extract_index_key(schema, idx, &doc.key, &doc.json)?;
        if re_extracted.as_ref() != Some(&cand.index_key) {
            result.stale_entries_filtered += 1;
            return Ok(CandidateVerification::Stale);
        }
    }

    if let Some(prog) = post_filter {
        let tuple = strata_keys::decode_tuple(&doc.key)?;
        match prog.eval_bool(&doc.json, &tuple) {
            CelMatch::Matched => {}
            CelMatch::NotMatched => return Ok(CandidateVerification::FilteredOut),
            CelMatch::RuntimeError => {
                result.filter_errors += 1;
                return Ok(CandidateVerification::FilteredOut);
            }
        }
    }
    Ok(CandidateVerification::Matched(doc))
}

#[allow(clippy::too_many_arguments)]
async fn resolve_and_verify_candidates<ES: Env, EI: Env>(
    source_store: &mut PartitionDocumentStore,
    source_env: &ES,
    index_store: &mut PartitionDocumentStore,
    index_env: &EI,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    opts: &GlobalIndexScanOptions,
    limit: usize,
    page_has_more: bool,
    candidates: Vec<LiveCandidate>,
    result: &mut GlobalIndexScanResult,
) -> Result<(), IndexError> {
    let total = candidates.len();
    let defer_cel = opts.verify && opts.mark_dead_on_stale;
    let cel_prog = if defer_cel {
        opts.filter_cel
            .as_deref()
            .map(CelProgram::compile)
            .transpose()
            .map_err(|e| DocError::InvalidRequest(e.to_string()))?
    } else {
        None
    };

    let mut seen = 0_usize;
    for chunk in candidates.chunks(MAX_GET_MANY_KEYS) {
        let keys = chunk.iter().map(|c| c.source_key.clone()).collect();
        let fetched = source_store
            .get_many_linearizable(
                source_env,
                &GetManyRequest {
                    keys,
                    filter_cel: (!defer_cel).then(|| opts.filter_cel.clone()).flatten(),
                },
            )
            .await?;
        result.filter_errors += fetched.filter_errors;
        if apply_verified_chunk(
            index_store,
            index_env,
            schema,
            idx,
            opts,
            limit,
            total,
            page_has_more,
            chunk,
            fetched.entries,
            cel_prog.as_ref(),
            &mut seen,
            result,
        )
        .await?
        {
            return Ok(());
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn apply_verified_chunk<EI: Env>(
    index_store: &mut PartitionDocumentStore,
    index_env: &EI,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    opts: &GlobalIndexScanOptions,
    limit: usize,
    total: usize,
    page_has_more: bool,
    chunk: &[LiveCandidate],
    entries: Vec<crate::doc::GetManyEntry>,
    cel_prog: Option<&CelProgram>,
    seen: &mut usize,
    result: &mut GlobalIndexScanResult,
) -> Result<bool, IndexError> {
    for (cand, item) in chunk.iter().zip(entries) {
        *seen += 1;
        match verify_fetched_candidate_doc(
            schema,
            idx,
            opts,
            cand,
            item.document,
            cel_prog,
            result,
        )? {
            CandidateVerification::Matched(doc) => {
                result.documents.push(doc);
                if result.documents.len() == limit {
                    if *seen < total || page_has_more {
                        result.next_page_token = Some(cand.index_key.clone());
                    }
                    return Ok(true);
                }
            }
            CandidateVerification::Stale if opts.mark_dead_on_stale => {
                let _ = mark_index_entry_dead_if_unchanged(
                    index_store,
                    index_env,
                    cand.index_key.clone(),
                    cand.entry.clone(),
                )
                .await?;
            }
            CandidateVerification::Stale | CandidateVerification::FilteredOut => {}
        }
    }
    Ok(false)
}
