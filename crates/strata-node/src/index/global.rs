//! Asynchronous global secondary index checkpoints, snapshot backfill, change-feed
//! maintenance, and dead-marker writes (`I11`, `X1`).

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_keys::{KeyspaceId, encode_index_checkpoint_key};
use strata_substrate::Env;

use crate::catalog::{IndexDef, IndexScope, KeyspaceSchema, encode_hex};
use crate::doc::{
    DeleteRequest, DocumentVersion, PartitionDocumentStore, PutRequest, SnapshotRequest,
};
use crate::feed::{FeedChange, FeedChangeKind};

use super::extract::extract_index_key;
use super::{IndexEntryDoc, IndexError};

/// Durable index maintainer checkpoint stored at `0xFE 0x10 || be_u64(source_partition_id)`
/// inside the global index keyspace (`specs/formats.md` §2.3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexCheckpointDoc {
    pub position: u64,
    #[serde(rename = "sourceEpoch")]
    pub source_epoch: u64,
}

/// Summary returned by [`backfill_global_index_from_snapshot`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackfillReport {
    pub docs_scanned: u64,
    pub entries_written: u64,
    pub snapshot_position: DocumentVersion,
}

/// Loads the global index maintainer checkpoint for `source_partition_num` if present.
pub async fn load_index_checkpoint<E: Env>(
    index_store: &mut PartitionDocumentStore,
    env: &E,
    keyspace_id: KeyspaceId,
    source_partition_num: u64,
) -> Result<Option<IndexCheckpointDoc>, IndexError> {
    let key = encode_index_checkpoint_key(keyspace_id, source_partition_num);
    let Some(doc) = index_store.get(env, &key).await? else {
        return Ok(None);
    };
    Ok(Some(serde_json::from_slice(&doc.json)?))
}

/// Persists the global index maintainer checkpoint at `0xFE 0x10 || be_u64(source_partition_num)`.
pub async fn save_index_checkpoint<E: Env>(
    index_store: &mut PartitionDocumentStore,
    env: &E,
    keyspace_id: KeyspaceId,
    source_partition_num: u64,
    version: DocumentVersion,
) -> Result<(), IndexError> {
    let key = encode_index_checkpoint_key(keyspace_id, source_partition_num);
    let payload = IndexCheckpointDoc {
        position: version.position.0,
        source_epoch: version.epoch.0,
    };
    let _ = index_store
        .put(
            env,
            PutRequest {
                key,
                json: Bytes::from(serde_json::to_vec(&payload)?),
                ..PutRequest::default()
            },
        )
        .await?;
    Ok(())
}

/// Backfills a global secondary index from a consistent `Snapshot` of `source_store` and records
/// the handoff checkpoint at `snapshot_position` (`X1`).
pub async fn backfill_global_index_from_snapshot<ES: Env, EI: Env>(
    source_store: &mut PartitionDocumentStore,
    source_env: &ES,
    index_store: &mut PartitionDocumentStore,
    index_env: &EI,
    schema: &KeyspaceSchema,
    index: &IndexDef,
    source_partition_num: u64,
) -> Result<BackfillReport, IndexError> {
    if index.scope != IndexScope::Global {
        return Err(IndexError::ScopeMismatch {
            index: index.name.clone(),
            expected: "global",
        });
    }
    let mut resume_after = None;
    let mut docs_scanned = 0_u64;
    let mut entries_written = 0_u64;
    let final_pos = loop {
        let page = source_store
            .snapshot_page(
                source_env,
                &SnapshotRequest {
                    resume_after: resume_after.clone(),
                    batch_size: 256,
                },
            )
            .await?;
        let snap_pos = page.snapshot_position;
        for doc in page.documents {
            docs_scanned += 1;
            if let Some(idx_key) = extract_index_key(schema, index, &doc.key, &doc.json)?
                && upsert_index_entry_if_newer(
                    index_store,
                    index_env,
                    idx_key,
                    &doc.key,
                    doc.version,
                )
                .await?
            {
                entries_written += 1;
            }
        }
        if page.done {
            break snap_pos;
        }
        resume_after = page.resume_after;
    };

    save_index_checkpoint(
        index_store,
        index_env,
        schema.keyspace_id,
        source_partition_num,
        final_pos,
    )
    .await?;
    Ok(BackfillReport {
        docs_scanned,
        entries_written,
        snapshot_position: final_pos,
    })
}

/// Idempotently applies one committed source [`FeedChange`] to `index_store` (`I11`, `X1`).
pub async fn apply_feed_change_to_global_index<E: Env>(
    index_store: &mut PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    index: &IndexDef,
    change: &FeedChange,
) -> Result<bool, IndexError> {
    if index.scope != IndexScope::Global {
        return Err(IndexError::ScopeMismatch {
            index: index.name.clone(),
            expected: "global",
        });
    }
    let (old_json, new_json, version) = match &change.kind {
        FeedChangeKind::Upsert {
            old_json,
            new_json,
            version,
            ..
        } => (old_json.as_deref(), Some(new_json.as_ref()), *version),
        FeedChangeKind::Delete {
            old_json, version, ..
        } => (Some(old_json.as_ref()), None, *version),
    };

    let old_key = match old_json {
        Some(raw) => extract_index_key(schema, index, &change.key, raw)?,
        None => None,
    };
    let new_key = match new_json {
        Some(raw) => extract_index_key(schema, index, &change.key, raw)?,
        None => None,
    };

    let mut mutated = false;
    if let Some(old) = old_key
        && new_key.as_ref() != Some(&old)
    {
        let del = index_store
            .delete(
                env,
                DeleteRequest {
                    key: old,
                    if_version: None,
                    idempotency_key: None,
                },
            )
            .await?;
        mutated |= del.deleted;
    }
    if let Some(new) = new_key {
        mutated |= upsert_index_entry_if_newer(index_store, env, new, &change.key, version).await?;
    }
    Ok(mutated)
}

/// Marks a confirmed-stale global index entry with `dead: true` so subsequent scans skip it
/// without re-fetching the source document (`X1`).
pub async fn mark_index_entry_dead<E: Env>(
    index_store: &mut PartitionDocumentStore,
    env: &E,
    index_key: Bytes,
    mut entry: IndexEntryDoc,
) -> Result<(), IndexError> {
    entry.dead = true;
    let _ = index_store
        .put(
            env,
            PutRequest {
                key: index_key,
                json: Bytes::from(serde_json::to_vec(&entry)?),
                ..PutRequest::default()
            },
        )
        .await?;
    Ok(())
}

/// Marks a confirmed-stale global index entry with `dead: true` ONLY if the currently stored
/// index entry still has the exact same `source_version` as `entry`, preventing races against
/// concurrent feed updates that refreshed the entry after the scan read it.
pub async fn mark_index_entry_dead_if_unchanged<E: Env>(
    index_store: &mut PartitionDocumentStore,
    env: &E,
    index_key: Bytes,
    entry: IndexEntryDoc,
) -> Result<bool, IndexError> {
    let Some(current) = index_store.get(env, &index_key).await? else {
        return Ok(false);
    };
    let Ok(parsed) = serde_json::from_slice::<IndexEntryDoc>(&current.json) else {
        return Ok(false);
    };
    if parsed.dead || parsed.source_version() != entry.source_version() {
        return Ok(false);
    }
    mark_index_entry_dead(index_store, env, index_key, entry).await?;
    Ok(true)
}

/// Idempotently upserts one global index entry if no live entry with a newer `source_version`
/// already exists at `index_key`.
pub async fn upsert_index_entry_if_newer<E: Env>(
    index_store: &mut PartitionDocumentStore,
    env: &E,
    index_key: Bytes,
    source_key: &[u8],
    source_version: DocumentVersion,
) -> Result<bool, IndexError> {
    if let Some(existing) = index_store.get(env, &index_key).await?
        && let Ok(parsed) = serde_json::from_slice::<IndexEntryDoc>(&existing.json)
        && !parsed.dead
        && parsed.source_version() >= source_version
    {
        return Ok(false);
    }
    let payload = IndexEntryDoc::new(encode_hex(source_key), source_version, false);
    let _ = index_store
        .put(
            env,
            PutRequest {
                key: index_key,
                json: Bytes::from(serde_json::to_vec(&payload)?),
                ..PutRequest::default()
            },
        )
        .await?;
    Ok(true)
}
