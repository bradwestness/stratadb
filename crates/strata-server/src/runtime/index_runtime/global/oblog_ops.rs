//! Backend-agnostic (`Full` + stateless `OblogOwner`) read/write helpers for global secondary
//! index checkpoints, index entry upserts/deletes, and stateless source backfill/tailing (`X1`).

use std::sync::Arc;

use anyhow::Result;
use bytes::Bytes;
use strata_keys::{KeyspaceId, encode_index_checkpoint_key};
use strata_node::catalog::{IndexDef, KeyspaceSchema, encode_hex};
use strata_node::doc::{
    CommittedMutation, DeleteReason, DeleteRequest, DocLogRecord, DocRecordKind, DocumentExpiry,
    DocumentVersion, PreviousDocSnapshot,
};
use strata_node::index::{
    IndexCheckpointDoc, IndexEntryDoc, extract_index_key, is_local_index_key,
    load_index_checkpoint, save_index_checkpoint, upsert_index_entry_if_newer,
};
use strata_substrate::{Clock, Env, LogPosition};

use crate::grpc::data_service::oblog::feed::decode_oblog_frame_changes;
use crate::grpc::partitions::MountedPartition;
use crate::grpc::{ServerContext, StatelessRuntime};

pub(super) async fn load_checkpoint_on_part(
    ctx: &ServerContext,
    ckpt_part: &MountedPartition,
    keyspace_id: KeyspaceId,
    part_num: u64,
) -> Result<Option<IndexCheckpointDoc>> {
    if let Some((env, _, store_arc)) = ckpt_part.as_full() {
        let mut idx_store = store_arc.lock().await;
        return Ok(
            load_index_checkpoint(&mut idx_store, env.as_ref(), keyspace_id, part_num).await?,
        );
    }
    let Some(stateless) = ckpt_part.as_stateless() else {
        anyhow::bail!("unexpected index partition backend");
    };
    let key = encode_index_checkpoint_key(keyspace_id, part_num);
    let mut owner = stateless.owner.lock().await;
    let Some(doc) = owner.get_document_merged(ctx.env.as_ref(), &key).await? else {
        return Ok(None);
    };
    Ok(Some(serde_json::from_slice(&doc.json)?))
}

pub(super) async fn save_checkpoint_on_part(
    ctx: &ServerContext,
    ckpt_part: &MountedPartition,
    keyspace_id: KeyspaceId,
    part_num: u64,
    version: DocumentVersion,
) -> Result<()> {
    if let Some((env, _, store_arc)) = ckpt_part.as_full() {
        let mut idx_store = store_arc.lock().await;
        save_index_checkpoint(&mut idx_store, env.as_ref(), keyspace_id, part_num, version).await?;
        return Ok(());
    }
    let Some(stateless) = ckpt_part.as_stateless() else {
        anyhow::bail!("unexpected index partition backend");
    };
    let key = encode_index_checkpoint_key(keyspace_id, part_num);
    let payload = IndexCheckpointDoc {
        position: version.position.0,
        source_epoch: version.epoch.0,
    };
    stateless_put_raw(
        ctx,
        stateless,
        key,
        Bytes::from(serde_json::to_vec(&payload)?),
    )
    .await
}

pub(super) async fn delete_index_key_on_part(
    ctx: &ServerContext,
    part: &MountedPartition,
    key: Bytes,
) -> Result<()> {
    if let Some((env, _, store_arc)) = part.as_full() {
        let mut idx_store = store_arc.lock().await;
        let _ = idx_store
            .delete(
                env.as_ref(),
                DeleteRequest {
                    key,
                    if_version: None,
                    idempotency_key: None,
                },
            )
            .await?;
        return Ok(());
    }
    let Some(stateless) = part.as_stateless() else {
        anyhow::bail!("unexpected index partition backend");
    };
    let now_us = ctx.env.clock().wall().0;
    let now_i64 = i64::try_from(now_us).unwrap_or(i64::MAX);
    let mut owner = stateless.owner.lock().await;
    if owner.is_stepped_down() || !owner.head().activated {
        return Ok(());
    }
    let Some(prev) = owner.get_document_merged(ctx.env.as_ref(), &key).await? else {
        return Ok(());
    };
    let rec = DocLogRecord {
        kind: DocRecordKind::Delete,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: now_i64,
        mutations: vec![CommittedMutation::Delete {
            key,
            previous: PreviousDocSnapshot {
                json: prev.json,
                version: DocumentVersion {
                    epoch: prev.epoch,
                    position: prev.position,
                },
                updated_at_micros: prev.updated_at_micros,
                expiry: prev.expiry,
            },
            reason: DeleteReason::Write,
        }],
    };
    let _ = owner
        .commit_batch(ctx.env.as_ref(), vec![rec.encode()?])
        .await?;
    sync_follower(stateless, &owner).await;
    Ok(())
}

pub(super) async fn upsert_index_entry_on_part(
    ctx: &ServerContext,
    part: &MountedPartition,
    index_key: Bytes,
    source_key: &[u8],
    source_version: DocumentVersion,
) -> Result<()> {
    if let Some((env, _, store_arc)) = part.as_full() {
        let mut idx_store = store_arc.lock().await;
        let _ = upsert_index_entry_if_newer(
            &mut idx_store,
            env.as_ref(),
            index_key,
            source_key,
            source_version,
        )
        .await?;
        return Ok(());
    }
    let Some(stateless) = part.as_stateless() else {
        anyhow::bail!("unexpected index partition backend");
    };
    let mut owner = stateless.owner.lock().await;
    if owner.is_stepped_down() || !owner.head().activated {
        return Ok(());
    }
    let existing = owner
        .get_document_merged(ctx.env.as_ref(), &index_key)
        .await?;
    if let Some(ref prev) = existing
        && let Ok(parsed) = serde_json::from_slice::<IndexEntryDoc>(&prev.json)
        && (parsed.source_epoch, parsed.source_position)
            >= (source_version.epoch.0, source_version.position.0)
    {
        return Ok(());
    }
    let doc = IndexEntryDoc {
        source_key_hex: encode_hex(source_key),
        source_epoch: source_version.epoch.0,
        source_position: source_version.position.0,
        dead: false,
    };
    let json = Bytes::from(serde_json::to_vec(&doc)?);
    let now_i64 = i64::try_from(ctx.env.clock().wall().0).unwrap_or(i64::MAX);
    let rec = DocLogRecord {
        kind: DocRecordKind::Put,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: now_i64,
        mutations: vec![CommittedMutation::Put {
            key: index_key,
            new_json: json,
            previous: existing.map(|p| PreviousDocSnapshot {
                json: p.json,
                version: DocumentVersion {
                    epoch: p.epoch,
                    position: p.position,
                },
                updated_at_micros: p.updated_at_micros,
                expiry: p.expiry,
            }),
            expiry: DocumentExpiry::default(),
        }],
    };
    let _ = owner
        .commit_batch(ctx.env.as_ref(), vec![rec.encode()?])
        .await?;
    sync_follower(stateless, &owner).await;
    Ok(())
}

/// Runs snapshot backfill (if no checkpoint exists) and live frame tailing from a stateless
/// source partition into `idx_parts`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn sync_stateless_source_to_global(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    stateless: &StatelessRuntime,
    pid: &str,
    part_num: u64,
    idx_parts: &[Arc<MountedPartition>],
    existing_ckpt: Option<IndexCheckpointDoc>,
) -> Result<bool> {
    let after_pos = match existing_ckpt {
        Some(ckpt) => LogPosition(ckpt.position),
        None => {
            backfill_stateless_source_to_global(ctx, schema, idx, stateless, part_num, idx_parts)
                .await?
        }
    };
    let frames = {
        let guard = stateless.owner.lock().await;
        guard.committed_frames_from(LogPosition(after_pos.0.saturating_add(1)))
    };
    if frames.is_empty() {
        return Ok(true);
    }
    let mut last_ver = None;
    for frame in &frames {
        last_ver = Some(DocumentVersion {
            epoch: frame.epoch,
            position: frame.position,
        });
        for change in decode_oblog_frame_changes(pid, frame) {
            super::sync::apply_routed_feed_change(ctx, schema, idx, idx_parts, &change).await?;
        }
    }
    if let Some(ver) = last_ver {
        let ckpt_key = encode_index_checkpoint_key(schema.keyspace_id, part_num);
        let ckpt_part = super::sync::target_index_part(idx_parts, &ckpt_key)?;
        save_checkpoint_on_part(ctx, ckpt_part, schema.keyspace_id, part_num, ver).await?;
    }
    Ok(true)
}

async fn backfill_stateless_source_to_global(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    stateless: &StatelessRuntime,
    part_num: u64,
    idx_parts: &[Arc<MountedPartition>],
) -> Result<LogPosition> {
    let (docs, snap_ver) = {
        let guard = stateless.owner.lock().await;
        let docs = guard
            .scan_range_docs_merged(ctx.env.as_ref(), &[], &[])
            .await?;
        let ver = DocumentVersion {
            epoch: guard.head().epoch,
            position: guard.commit_index(),
        };
        (docs, ver)
    };
    let now_us = ctx.env.clock().wall().0;
    for (src_key, doc) in &docs {
        if is_local_index_key(src_key) || doc.expiry.is_expired(now_us) {
            continue;
        }
        if let Some(idx_key) = extract_index_key(schema, idx, src_key, &doc.json)? {
            let target = super::sync::target_index_part(idx_parts, &idx_key)?;
            upsert_index_entry_on_part(
                ctx,
                target,
                idx_key,
                src_key,
                DocumentVersion {
                    epoch: doc.epoch,
                    position: doc.position,
                },
            )
            .await?;
        }
    }
    let ckpt_key = encode_index_checkpoint_key(schema.keyspace_id, part_num);
    let ckpt_part = super::sync::target_index_part(idx_parts, &ckpt_key)?;
    save_checkpoint_on_part(ctx, ckpt_part, schema.keyspace_id, part_num, snap_ver).await?;
    Ok(snap_ver.position)
}

async fn stateless_put_raw(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    key: Bytes,
    json: Bytes,
) -> Result<()> {
    let now_i64 = i64::try_from(ctx.env.clock().wall().0).unwrap_or(i64::MAX);
    let mut owner = stateless.owner.lock().await;
    if owner.is_stepped_down() || !owner.head().activated {
        return Ok(());
    }
    let existing = owner.get_document_merged(ctx.env.as_ref(), &key).await?;
    let rec = DocLogRecord {
        kind: DocRecordKind::Put,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: now_i64,
        mutations: vec![CommittedMutation::Put {
            key,
            new_json: json,
            previous: existing.map(|p| PreviousDocSnapshot {
                json: p.json,
                version: DocumentVersion {
                    epoch: p.epoch,
                    position: p.position,
                },
                updated_at_micros: p.updated_at_micros,
                expiry: p.expiry,
            }),
            expiry: DocumentExpiry::default(),
        }],
    };
    let _ = owner
        .commit_batch(ctx.env.as_ref(), vec![rec.encode()?])
        .await?;
    sync_follower(stateless, &owner).await;
    Ok(())
}

async fn sync_follower(stateless: &StatelessRuntime, owner: &strata_node::oblog::OblogOwner) {
    if let Some(follower_arc) = &stateless.follower {
        let mut follower = follower_arc.lock().await;
        let _ = follower.catch_up_from_owner(owner);
    }
}
