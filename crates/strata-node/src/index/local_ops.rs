//! Atomic local secondary index maintenance for `Patch` and `Batch`, plus online local index
//! backfill (`Building -> Active`) and cleanup (`Dropping`) helpers (`I11`).

use bytes::Bytes;
use strata_substrate::{Env, Epoch, LogPosition};

use crate::catalog::{IndexDef, IndexScope, KeyspaceSchema, encode_hex};
use crate::doc::{
    BatchRequest, BatchResult, DocumentVersion, FrozenSnapshotCut, PartitionDocumentStore,
    PatchRequest, PatchResult, ScanComponent, ScanPattern, ScanRequest,
};

use super::extract::{extract_index_key, local_index_marker};
use super::{IndexEntryDoc, IndexError};

fn placeholder_entry_json(source_key: &[u8]) -> Result<Bytes, IndexError> {
    Ok(Bytes::from(serde_json::to_vec(&IndexEntryDoc::new(
        encode_hex(source_key),
        DocumentVersion {
            epoch: Epoch(0),
            position: LogPosition(0),
        },
        false,
    ))?))
}

/// Atomically applies `Patch` and updates all active/building local secondary indexes inside a
/// single atomic log record (`I6`, `I11`, `T1`).
///
/// If `if_version`, `precondition_cel`, or JSON patch validation fails, zero index entries change.
pub async fn patch_with_local_indexes<E: Env>(
    store: &mut PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    req: PatchRequest,
) -> Result<PatchResult, IndexError> {
    store
        .patch_with_local_indexes_and_reads(env, schema, &req, None, |_| true)
        .await
}

/// Atomically executes `Batch` and updates all active/building local secondary indexes for every
/// mutated source key inside the same atomic log record (`I6`, `I11`, `T1`).
pub async fn batch_with_local_indexes<E: Env>(
    store: &mut PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    req: BatchRequest,
) -> Result<BatchResult, IndexError> {
    store
        .batch_with_local_indexes_and_reads(env, schema, &req, None, |_| true)
        .await
}

/// Backfills one page from a [`FrozenSnapshotCut`] into local index `index`, preserving each
/// source document's exact [`crate::doc::DocumentExpiry`]. Returns `(entries_written, next_resume, done)`.
pub async fn backfill_local_index_page<E: Env>(
    store: &mut PartitionDocumentStore,
    env: &E,
    cut: &FrozenSnapshotCut,
    schema: &KeyspaceSchema,
    index: &IndexDef,
    resume_after: Option<Bytes>,
    batch_size: usize,
) -> Result<(u64, Option<Bytes>, bool), IndexError> {
    if index.scope != IndexScope::Local {
        return Err(IndexError::ScopeMismatch {
            index: index.name.clone(),
            expected: "local",
        });
    }
    let page = cut.next_page(env, resume_after, batch_size).await?;
    let mut written = 0_u64;
    for doc in page.documents {
        if let Some(idx_key) = extract_index_key(schema, index, &doc.key, &doc.json)? {
            let payload = placeholder_entry_json(&doc.key)?;
            let _ = store
                .put_internal_local_index_entry(env, idx_key, payload, doc.expiry)
                .await?;
            written = written.saturating_add(1);
        }
    }
    Ok((written, page.resume_after, page.done))
}

/// Backfills all existing live user documents in `store` into local index `index` (`Building`),
/// preserving each source document's exact [`crate::doc::DocumentExpiry`].
pub async fn backfill_local_index<E: Env>(
    store: &mut PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    index: &IndexDef,
) -> Result<u64, IndexError> {
    if index.scope != IndexScope::Local {
        return Err(IndexError::ScopeMismatch {
            index: index.name.clone(),
            expected: "local",
        });
    }
    let cut = store.capture_snapshot_cut(env).await?;
    let mut resume_after = None;
    let mut written = 0_u64;
    loop {
        let (page_written, next_resume, done) =
            backfill_local_index_page(store, env, &cut, schema, index, resume_after, 256).await?;
        written = written.saturating_add(page_written);
        if done {
            break;
        }
        resume_after = next_resume;
    }
    Ok(written)
}

/// Deletes up to `batch_size` local index entries belonging to `index_name` from `store`,
/// returning `(entries_deleted, done)`.
pub async fn purge_local_index_page<E: Env>(
    store: &mut PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    index_name: &str,
    batch_size: usize,
) -> Result<(u64, bool), IndexError> {
    let depth = schema.group_depth as usize;
    let mut components = vec![ScanComponent::Any; depth];
    components.push(ScanComponent::Exact(local_index_marker(index_name)));
    let pattern = ScanPattern { components };
    let total_levels = depth + 2;
    let page = store
        .scan_internal_local_index(
            env,
            &ScanRequest {
                pattern,
                total_levels,
                limit: batch_size.max(1),
                ..ScanRequest::default()
            },
        )
        .await?;
    if page.documents.is_empty() {
        return Ok((0, true));
    }
    let mut deleted = 0_u64;
    for doc in page.documents {
        if store
            .delete_internal_local_index_entry(env, doc.key)
            .await?
        {
            deleted = deleted.saturating_add(1);
        }
    }
    Ok((deleted, page.next_page_token.is_none()))
}

/// Deletes all local index entries belonging to `index_name` from `store` (`Dropping` cleanup).
pub async fn purge_local_index_entries<E: Env>(
    store: &mut PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    index_name: &str,
) -> Result<u64, IndexError> {
    let mut deleted = 0_u64;
    loop {
        let (page_deleted, done) =
            purge_local_index_page(store, env, schema, index_name, 256).await?;
        deleted = deleted.saturating_add(page_deleted);
        if done {
            break;
        }
    }
    Ok(deleted)
}

#[cfg(test)]
#[path = "local_ops_tests.rs"]
mod tests;
