//! Synchronous local secondary index maintenance inside atomic transaction-group `Batch`
//! operations (`I11`).

use bytes::Bytes;
use strata_keys::KeyElement;
use strata_substrate::Env;

use crate::catalog::{IndexDef, IndexScope, IndexState, KeyspaceSchema, encode_hex};
use crate::doc::{
    BatchMutation, BatchOpOutcome, BatchRequest, DEFAULT_SCAN_LIMIT, DeleteRequest, DeleteResult,
    DocumentVersion, GetManyRequest, MAX_GET_MANY_KEYS, PartitionDocumentStore, PutRequest,
    PutResult, ScanComponent, ScanRequest, StoredDocument,
};
use strata_substrate::{Epoch, LogPosition};

use super::extract::{
    build_local_index_scan_pattern, extract_index_key, extract_source_key_from_index_key,
};
use super::{IndexEntryDoc, IndexError, check_index_queryable};

/// Options for scanning a synchronous local secondary index within one transaction group.
#[derive(Clone, Debug, Default)]
pub struct LocalIndexScanOptions {
    pub group_prefix: Vec<KeyElement>,
    pub suffix: Vec<ScanComponent>,
    pub filter_cel: Option<String>,
    pub limit: usize,
    pub allow_partial: bool,
}

fn maintained_local_indexes(schema: &KeyspaceSchema) -> impl Iterator<Item = &IndexDef> {
    schema
        .indexes
        .iter()
        .filter(|i| i.scope == IndexScope::Local && i.state != IndexState::Dropping)
}

/// Atomically upserts a source document and updates all active/building local secondary indexes
/// inside a single transaction-group [`BatchRequest`] (`I11`).
///
/// If conditional guards (`if_version` / `if_not_exists`) on `req` fail, zero index entries change.
pub async fn put_with_local_indexes<E: Env>(
    store: &mut PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    req: PutRequest,
) -> Result<PutResult, IndexError> {
    let local_indexes: Vec<&IndexDef> = maintained_local_indexes(schema).collect();
    if local_indexes.is_empty() {
        return Ok(store.put(env, req).await?);
    }

    let previous = store.get(env, &req.key).await?;
    let mut ops = Vec::with_capacity(1 + local_indexes.len() * 2);
    let source_key = req.key.clone();
    let new_json = req.json.clone();
    let idempotency_key = req.idempotency_key.clone();
    let mut source_put = req;
    source_put.idempotency_key = None;
    ops.push(BatchMutation::Put(source_put));

    let entry_payload = Bytes::from(serde_json::to_vec(&IndexEntryDoc::new(
        encode_hex(&source_key),
        DocumentVersion {
            epoch: Epoch(0),
            position: LogPosition(0),
        },
        false,
    ))?);

    for idx in local_indexes {
        let old_key = match &previous {
            Some(prev) => extract_index_key(schema, idx, &prev.key, &prev.json)?,
            None => None,
        };
        let new_key = extract_index_key(schema, idx, &source_key, &new_json)?;
        if let Some(old) = old_key
            && new_key.as_ref() != Some(&old)
        {
            ops.push(BatchMutation::Delete(DeleteRequest {
                key: old,
                if_version: None,
                idempotency_key: None,
            }));
        }
        if let Some(new) = new_key {
            ops.push(BatchMutation::Put(PutRequest {
                key: new,
                json: entry_payload.clone(),
                ..PutRequest::default()
            }));
        }
    }

    let batch = store
        .batch(
            env,
            BatchRequest {
                ops,
                idempotency_key,
            },
        )
        .await?;
    let prev_doc = match batch.results.into_iter().next() {
        Some(BatchOpOutcome::Put(put_res)) => put_res.previous,
        _ => previous,
    };
    Ok(PutResult {
        version: batch.version,
        previous: prev_doc,
        deduplicated: batch.deduplicated,
    })
}

/// Atomically deletes a source document and cleans up all associated local secondary index entries
/// inside a single transaction-group [`BatchRequest`] (`I11`).
pub async fn delete_with_local_indexes<E: Env>(
    store: &mut PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    req: DeleteRequest,
) -> Result<DeleteResult, IndexError> {
    let local_indexes: Vec<&IndexDef> = maintained_local_indexes(schema).collect();
    if local_indexes.is_empty() {
        return Ok(store.delete(env, req).await?);
    }

    let previous = store.get(env, &req.key).await?;
    let Some(prev_doc) = previous else {
        return Ok(store.delete(env, req).await?);
    };

    let idempotency_key = req.idempotency_key.clone();
    let mut source_del = req;
    source_del.idempotency_key = None;
    let mut ops = Vec::with_capacity(1 + local_indexes.len());
    ops.push(BatchMutation::Delete(source_del));

    for idx in local_indexes {
        if let Some(old_key) = extract_index_key(schema, idx, &prev_doc.key, &prev_doc.json)? {
            ops.push(BatchMutation::Delete(DeleteRequest {
                key: old_key,
                if_version: None,
                idempotency_key: None,
            }));
        }
    }

    let batch = store
        .batch(
            env,
            BatchRequest {
                ops,
                idempotency_key,
            },
        )
        .await?;
    let deleted = match batch.results.into_iter().next() {
        Some(BatchOpOutcome::Delete(del_res)) => del_res.deleted,
        _ => true,
    };
    Ok(DeleteResult {
        deleted,
        version: deleted.then_some(batch.version),
        commit_version: Some(batch.version),
        previous: deleted.then_some(prev_doc),
        deduplicated: batch.deduplicated,
    })
}

/// Scans a synchronous local secondary index in index-key order and fetches the matching source
/// documents in the same partition, applying optional `filter_cel` pushdown.
pub async fn scan_local_index<E: Env>(
    store: &mut PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    index_name: &str,
    opts: &LocalIndexScanOptions,
) -> Result<Vec<StoredDocument>, IndexError> {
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
    let mut page_token = None;
    let mut results = Vec::new();

    loop {
        let page = store
            .scan_linearizable(
                env,
                &ScanRequest {
                    pattern: pattern.clone(),
                    total_levels,
                    limit: page_size,
                    page_token,
                    ..ScanRequest::default()
                },
            )
            .await?;
        let mut source_keys = Vec::with_capacity(page.documents.len());
        for entry_doc in &page.documents {
            source_keys.push(extract_source_key_from_index_key(&entry_doc.key)?);
        }
        if !source_keys.is_empty() {
            let fetched = store
                .get_many_linearizable(
                    env,
                    &GetManyRequest {
                        keys: source_keys,
                        filter_cel: opts.filter_cel.clone(),
                    },
                )
                .await?;
            for item in fetched.entries {
                if let Some(doc) = item.document {
                    results.push(doc);
                    if results.len() == limit {
                        return Ok(results);
                    }
                }
            }
        }
        let Some(next_tok) = page.next_page_token else {
            break;
        };
        page_token = Some(next_tok);
    }
    Ok(results)
}
