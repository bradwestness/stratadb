//! Synchronous local secondary index maintenance inside atomic transaction-group mutations
//! and paginated local index scanning (`I11`).

use bytes::Bytes;
use strata_keys::{KeyElement, decode_tuple};
use strata_substrate::Env;

use crate::catalog::IndexScope;
use crate::catalog::KeyspaceSchema;
use crate::doc::{
    DEFAULT_SCAN_LIMIT, DeleteRequest, DeleteResult, GetManyRequest, MAX_GET_MANY_KEYS,
    PartitionDocumentStore, PutRequest, PutResult, ScanComponent, ScanRequest, StoredDocument,
};

use super::extract::{build_local_index_scan_pattern, extract_source_key_from_index_key};
use super::{IndexError, check_index_queryable};

/// Options for scanning a synchronous local secondary index within one transaction group.
#[derive(Clone, Debug, Default)]
pub struct LocalIndexScanOptions {
    pub group_prefix: Vec<KeyElement>,
    pub suffix: Vec<ScanComponent>,
    pub filter_cel: Option<String>,
    pub limit: usize,
    pub page_token: Option<Bytes>,
    pub reverse: bool,
    pub allow_partial: bool,
}

/// One paginated result page from scanning a local secondary index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalIndexScanPage {
    pub documents: Vec<StoredDocument>,
    pub next_page_token: Option<Bytes>,
    pub index_entries_scanned: u64,
}

/// Atomically upserts a source document and updates all active/building local secondary indexes
/// inside a single atomic log record (`I6`, `I11`, `T1`).
///
/// If conditional guards (`if_version` / `if_not_exists`) on `req` fail, zero index entries change.
pub async fn put_with_local_indexes<E: Env>(
    store: &mut PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    req: PutRequest,
) -> Result<PutResult, IndexError> {
    store
        .put_with_local_indexes_and_reads(env, schema, &req, None, |_| true)
        .await
}

/// Atomically deletes a source document and cleans up all associated local secondary index entries
/// inside a single atomic log record (`I6`, `I11`).
pub async fn delete_with_local_indexes<E: Env>(
    store: &mut PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    req: DeleteRequest,
) -> Result<DeleteResult, IndexError> {
    store
        .delete_with_local_indexes_and_reads(env, schema, &req, None, |_| true)
        .await
}

/// Scans a synchronous local secondary index in index-key order and returns matching documents.
pub async fn scan_local_index<E: Env>(
    store: &mut PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    index_name: &str,
    opts: &LocalIndexScanOptions,
) -> Result<Vec<StoredDocument>, IndexError> {
    Ok(scan_local_index_page(store, env, schema, index_name, opts)
        .await?
        .documents)
}

/// Scans a synchronous local secondary index with forward/reverse ordering and opaque cursor
/// pagination (`next_page_token`), verifying that every index pointer remains inside
/// `opts.group_prefix`.
pub async fn scan_local_index_page<E: Env>(
    store: &mut PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    index_name: &str,
    opts: &LocalIndexScanOptions,
) -> Result<LocalIndexScanPage, IndexError> {
    let idx = check_index_queryable(schema, index_name, opts.allow_partial)?;
    if idx.scope != IndexScope::Local {
        return Err(IndexError::ScopeMismatch {
            index: index_name.to_owned(),
            expected: "local",
        });
    }
    let limit = if opts.limit == 0 {
        DEFAULT_SCAN_LIMIT
    } else {
        opts.limit
    };
    let pattern = build_local_index_scan_pattern(index_name, &opts.group_prefix, &opts.suffix);
    let total_levels = idx.key_levels.len() + 2;
    let page_size = limit.clamp(1, MAX_GET_MANY_KEYS);
    let mut page_token = opts.page_token.clone();
    let mut documents = Vec::new();
    let mut index_entries_scanned = 0_u64;
    let mut next_page_token = None;

    loop {
        let page = store
            .scan_internal_local_index(
                env,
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
        index_entries_scanned = index_entries_scanned.saturating_add(page.documents.len() as u64);
        let pairs = extract_verified_source_keys(&page.documents, &opts.group_prefix)?;
        if !pairs.is_empty() {
            let source_keys: Vec<Bytes> = pairs.iter().map(|(_, s)| s.clone()).collect();
            let fetched = store
                .get_many_linearizable(
                    env,
                    &GetManyRequest {
                        keys: source_keys,
                        filter_cel: opts.filter_cel.clone(),
                    },
                )
                .await?;
            for (pos, ((idx_key, _), item)) in pairs.iter().zip(fetched.entries).enumerate() {
                if let Some(doc) = item.document {
                    documents.push(doc);
                    if documents.len() == limit {
                        if pos + 1 < pairs.len() || page.next_page_token.is_some() {
                            next_page_token = Some(idx_key.clone());
                        }
                        return Ok(LocalIndexScanPage {
                            documents,
                            next_page_token,
                            index_entries_scanned,
                        });
                    }
                }
            }
        }
        let Some(next_tok) = page.next_page_token else {
            break;
        };
        page_token = Some(next_tok);
    }
    Ok(LocalIndexScanPage {
        documents,
        next_page_token,
        index_entries_scanned,
    })
}

fn extract_verified_source_keys(
    entries: &[StoredDocument],
    group_prefix: &[KeyElement],
) -> Result<Vec<(Bytes, Bytes)>, IndexError> {
    let mut out = Vec::with_capacity(entries.len());
    for entry_doc in entries {
        let source_key = extract_source_key_from_index_key(&entry_doc.key)?;
        let decoded = decode_tuple(&source_key)?;
        if !decoded.0.starts_with(group_prefix) {
            return Err(IndexError::MalformedEntry(
                "local index entry points outside its transaction group prefix".to_owned(),
            ));
        }
        out.push((entry_doc.key.clone(), source_key));
    }
    Ok(out)
}
