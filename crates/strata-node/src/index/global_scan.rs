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
use super::global::mark_index_entry_dead;
use super::{IndexEntryDoc, IndexError, check_index_queryable};

/// Options for scanning a global secondary index (`X1`, conformance `IX-01`..`IX-06`).
#[derive(Clone, Debug)]
pub struct GlobalIndexScanOptions {
    pub levels: Vec<ScanComponent>,
    pub filter_cel: Option<String>,
    pub limit: usize,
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
    pub index_entries_scanned: u64,
    pub dead_entries_skipped: u64,
    pub stale_entries_filtered: u64,
    pub filter_errors: u64,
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
    let mut page_token = None;
    let mut result = GlobalIndexScanResult {
        documents: Vec::new(),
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
                    ..ScanRequest::default()
                },
            )
            .await?;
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

struct LiveCandidate {
    index_key: Bytes,
    source_key: Bytes,
    entry: IndexEntryDoc,
}

fn collect_live_candidates(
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
    candidates: Vec<LiveCandidate>,
    result: &mut GlobalIndexScanResult,
) -> Result<(), IndexError> {
    for chunk in candidates.chunks(MAX_GET_MANY_KEYS) {
        let keys = chunk.iter().map(|c| c.source_key.clone()).collect();
        let fetched = source_store
            .get_many_linearizable(
                source_env,
                &GetManyRequest {
                    keys,
                    filter_cel: if opts.verify && opts.mark_dead_on_stale {
                        None
                    } else {
                        opts.filter_cel.clone()
                    },
                },
            )
            .await?;
        result.filter_errors += fetched.filter_errors;
        let cel_prog = if opts.verify && opts.mark_dead_on_stale {
            opts.filter_cel
                .as_deref()
                .map(CelProgram::compile)
                .transpose()
                .map_err(|e| DocError::InvalidRequest(e.to_string()))?
        } else {
            None
        };

        for (cand, item) in chunk.iter().zip(fetched.entries) {
            if let Some(doc) = verify_one_candidate(
                index_store,
                index_env,
                schema,
                idx,
                opts,
                cand,
                item.document,
                cel_prog.as_ref(),
                result,
            )
            .await?
            {
                result.documents.push(doc);
                if result.documents.len() == limit {
                    return Ok(());
                }
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn verify_one_candidate<E: Env>(
    index_store: &mut PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    opts: &GlobalIndexScanOptions,
    cand: &LiveCandidate,
    fetched: Option<StoredDocument>,
    post_filter: Option<&CelProgram>,
    result: &mut GlobalIndexScanResult,
) -> Result<Option<StoredDocument>, IndexError> {
    let Some(doc) = fetched else {
        if opts.verify {
            result.stale_entries_filtered += 1;
            if opts.mark_dead_on_stale {
                mark_index_entry_dead(index_store, env, cand.index_key.clone(), cand.entry.clone())
                    .await?;
            }
        }
        return Ok(None);
    };

    if opts.verify && doc.version != cand.entry.source_version() {
        let re_extracted = extract_index_key(schema, idx, &doc.key, &doc.json)?;
        if re_extracted.as_ref() != Some(&cand.index_key) {
            result.stale_entries_filtered += 1;
            if opts.mark_dead_on_stale {
                mark_index_entry_dead(index_store, env, cand.index_key.clone(), cand.entry.clone())
                    .await?;
            }
            return Ok(None);
        }
    }

    if let Some(prog) = post_filter {
        let tuple = strata_keys::decode_tuple(&doc.key)?;
        match prog.eval_bool(&doc.json, &tuple) {
            CelMatch::Matched => {}
            CelMatch::NotMatched => return Ok(None),
            CelMatch::RuntimeError => {
                result.filter_errors += 1;
                return Ok(None);
            }
        }
    }
    Ok(Some(doc))
}
