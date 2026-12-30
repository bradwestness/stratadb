//! Global secondary index snapshot backfill, sealed split-parent draining, and change-feed
//! synchronization across single or multi-partition global index keyspaces (`X1`).

use std::sync::Arc;

use anyhow::Result;
use strata_keys::encode_index_checkpoint_key;
use strata_node::archive::ArchivePartition;
use strata_node::catalog::{FeedImagePolicy, IndexDef, KeyspaceSchema};
use strata_node::coord::{PartitionHead, load_head};
use strata_node::doc::{DeleteRequest, DocumentVersion, FrozenSnapshotCut, StoredDocument};
use strata_node::feed::{FeedChange, FeedChangeKind, FeedItem, FeedReadRequest, read_feed_batch};
use strata_node::index::{
    extract_index_key, load_index_checkpoint, save_index_checkpoint, upsert_index_entry_if_newer,
};
use strata_node::repl::ReplicaState;
use strata_substrate::{Env, Epoch, LogPosition};
use tokio::sync::watch;

use crate::grpc::ServerContext;
use crate::grpc::partitions::MountedPartition;

use super::super::SourcePartitionHandle;
use super::SealedSourceHandle;

const GLOBAL_BACKFILL_PAGE_SIZE: usize = 64;

enum FeedEnv<'a> {
    Primary(&'a crate::env::ServerEnv),
    Dynamic(&'a crate::env::PartitionEnv),
}

fn target_index_part<'a>(
    idx_parts: &'a [Arc<MountedPartition>],
    encoded_key: &[u8],
) -> Result<&'a Arc<MountedPartition>> {
    idx_parts
        .iter()
        .find(|p| p.covers_key(encoded_key))
        .ok_or_else(|| anyhow::anyhow!("no mounted global index partition covers key"))
}

pub(super) async fn drain_sealed_source_if_checkpointed(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    sealed: &SealedSourceHandle,
    idx_parts: &[Arc<MountedPartition>],
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<()> {
    let pid = sealed.partition_id();
    let part_num = partition_id_to_u64(pid);
    let ckpt_key = encode_index_checkpoint_key(schema.keyspace_id, part_num);
    let ckpt_part = target_index_part(idx_parts, &ckpt_key)?;
    let existing_ckpt = {
        let mut idx_store = ckpt_part.store.lock().await;
        load_index_checkpoint(
            &mut idx_store,
            ckpt_part.env.as_ref(),
            schema.keyspace_id,
            part_num,
        )
        .await?
    };
    let Some(ckpt) = existing_ckpt else {
        return Ok(());
    };
    let head = load_head(ctx.env.primary_store(), pid)
        .await
        .ok()
        .map(|(h, _)| h);
    let env = match sealed {
        SealedSourceHandle::Primary { .. } => FeedEnv::Primary(ctx.env.as_ref()),
        SealedSourceHandle::Dynamic(part) => FeedEnv::Dynamic(part.env.as_ref()),
    };
    let _ = tail_feed_to_global_index(
        schema,
        idx,
        env,
        idx_parts,
        pid,
        part_num,
        sealed.replica(),
        head.as_ref(),
        LogPosition(ckpt.position),
        shutdown_rx,
    )
    .await?;
    Ok(())
}

pub(super) async fn sync_one_source_to_global_index(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    src: &SourcePartitionHandle,
    idx_parts: &[Arc<MountedPartition>],
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<bool> {
    let (pid, replica) = match src {
        SourcePartitionHandle::Primary {
            partition_id,
            replica,
            ..
        } => (partition_id.as_str(), Arc::clone(replica)),
        SourcePartitionHandle::Dynamic(part) => {
            (part.partition_id.as_str(), Arc::clone(&part.replica))
        }
    };
    let part_num = partition_id_to_u64(pid);
    let ckpt_key = encode_index_checkpoint_key(schema.keyspace_id, part_num);
    let ckpt_part = target_index_part(idx_parts, &ckpt_key)?;
    let existing_ckpt = {
        let mut idx_store = ckpt_part.store.lock().await;
        load_index_checkpoint(
            &mut idx_store,
            ckpt_part.env.as_ref(),
            schema.keyspace_id,
            part_num,
        )
        .await?
    };

    let after_pos = if let Some(ckpt) = existing_ckpt {
        LogPosition(ckpt.position)
    } else {
        let Some(pos) =
            run_initial_backfill(ctx, schema, idx, src, idx_parts, part_num, shutdown_rx).await?
        else {
            return Ok(false);
        };
        pos
    };
    let head = load_head(ctx.env.primary_store(), pid)
        .await
        .ok()
        .map(|(h, _)| h);
    let env = match src {
        SourcePartitionHandle::Primary { .. } => FeedEnv::Primary(ctx.env.as_ref()),
        SourcePartitionHandle::Dynamic(part) => FeedEnv::Dynamic(part.env.as_ref()),
    };
    tail_feed_to_global_index(
        schema,
        idx,
        env,
        idx_parts,
        pid,
        part_num,
        &replica,
        head.as_ref(),
        after_pos,
        shutdown_rx,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn tail_feed_to_global_index(
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    feed_env: FeedEnv<'_>,
    idx_parts: &[Arc<MountedPartition>],
    pid: &str,
    part_num: u64,
    replica: &ReplicaState,
    head: Option<&PartitionHead>,
    mut after_pos: LogPosition,
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<bool> {
    let mut last_epoch = head.map_or(Epoch(1), |h| h.epoch);
    loop {
        if *shutdown_rx.borrow() {
            return Ok(false);
        }
        let req = FeedReadRequest {
            partition_id: pid,
            after_position: after_pos,
            max_entries: 256,
            feed_images: FeedImagePolicy::NewAndOld,
        };
        let batch = match feed_env {
            FeedEnv::Primary(env) => read_feed_batch(env, head, Some(replica), &req).await?,
            FeedEnv::Dynamic(env) => read_feed_batch(env, head, Some(replica), &req).await?,
        };
        if batch.last_position <= after_pos && batch.items.is_empty() {
            break;
        }
        if batch.last_epoch.0 > 0 {
            last_epoch = batch.last_epoch;
        }
        apply_feed_batch_and_checkpoint(
            schema,
            idx,
            idx_parts,
            part_num,
            last_epoch,
            batch.last_position,
            batch.items,
        )
        .await?;
        after_pos = batch.last_position;
        if batch.sealed {
            break;
        }
    }
    Ok(true)
}

async fn apply_feed_batch_and_checkpoint(
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    idx_parts: &[Arc<MountedPartition>],
    part_num: u64,
    epoch: Epoch,
    position: LogPosition,
    items: Vec<FeedItem>,
) -> Result<()> {
    for item in items {
        if let FeedItem::Change(change) = item {
            apply_routed_feed_change(schema, idx, idx_parts, &change).await?;
        }
    }
    save_routed_checkpoint(
        schema,
        idx_parts,
        part_num,
        DocumentVersion { epoch, position },
    )
    .await
}

async fn save_routed_checkpoint(
    schema: &KeyspaceSchema,
    idx_parts: &[Arc<MountedPartition>],
    part_num: u64,
    version: DocumentVersion,
) -> Result<()> {
    let ckpt_key = encode_index_checkpoint_key(schema.keyspace_id, part_num);
    let ckpt_part = target_index_part(idx_parts, &ckpt_key)?;
    let mut idx_store = ckpt_part.store.lock().await;
    save_index_checkpoint(
        &mut idx_store,
        ckpt_part.env.as_ref(),
        schema.keyspace_id,
        part_num,
        version,
    )
    .await?;
    Ok(())
}

async fn apply_routed_feed_change(
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    idx_parts: &[Arc<MountedPartition>],
    change: &FeedChange,
) -> Result<()> {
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
        Some(raw) => extract_index_key(schema, idx, &change.key, raw)?,
        None => None,
    };
    let new_key = match new_json {
        Some(raw) => extract_index_key(schema, idx, &change.key, raw)?,
        None => None,
    };
    if let Some(old) = old_key
        && new_key.as_ref() != Some(&old)
    {
        let part = target_index_part(idx_parts, &old)?;
        let mut idx_store = part.store.lock().await;
        let _ = idx_store
            .delete(
                part.env.as_ref(),
                DeleteRequest {
                    key: old,
                    if_version: None,
                    idempotency_key: None,
                },
            )
            .await?;
    }
    if let Some(new) = new_key {
        let part = target_index_part(idx_parts, &new)?;
        let mut idx_store = part.store.lock().await;
        let _ = upsert_index_entry_if_newer(
            &mut idx_store,
            part.env.as_ref(),
            new,
            &change.key,
            version,
        )
        .await?;
    }
    Ok(())
}

async fn run_initial_backfill(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    src: &SourcePartitionHandle,
    idx_parts: &[Arc<MountedPartition>],
    part_num: u64,
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<Option<LogPosition>> {
    let cut = capture_source_cut(ctx, src).await?;
    let snap_pos = cut.snapshot_position();
    let mut resume_after = None;
    loop {
        if *shutdown_rx.borrow() {
            return Ok(None);
        }
        let page = next_cut_page(ctx, src, &cut, resume_after).await?;
        write_backfill_docs(schema, idx, idx_parts, &page.documents).await?;
        if page.done {
            break;
        }
        resume_after = page.resume_after;
    }
    save_routed_checkpoint(schema, idx_parts, part_num, snap_pos).await?;
    Ok(Some(snap_pos.position))
}

async fn capture_source_cut(
    ctx: &ServerContext,
    src: &SourcePartitionHandle,
) -> Result<FrozenSnapshotCut> {
    match src {
        SourcePartitionHandle::Primary { store, .. } => {
            let mut src_store = store.lock().await;
            Ok(src_store.capture_snapshot_cut(ctx.env.as_ref()).await?)
        }
        SourcePartitionHandle::Dynamic(part) => {
            let mut src_store = part.store.lock().await;
            Ok(src_store.capture_snapshot_cut(part.env.as_ref()).await?)
        }
    }
}

async fn next_cut_page(
    ctx: &ServerContext,
    src: &SourcePartitionHandle,
    cut: &FrozenSnapshotCut,
    resume_after: Option<bytes::Bytes>,
) -> Result<strata_node::doc::SnapshotPage> {
    match src {
        SourcePartitionHandle::Primary { .. } => Ok(cut
            .next_page(ctx.env.as_ref(), resume_after, GLOBAL_BACKFILL_PAGE_SIZE)
            .await?),
        SourcePartitionHandle::Dynamic(part) => Ok(cut
            .next_page(part.env.as_ref(), resume_after, GLOBAL_BACKFILL_PAGE_SIZE)
            .await?),
    }
}

async fn write_backfill_docs(
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    idx_parts: &[Arc<MountedPartition>],
    docs: &[StoredDocument],
) -> Result<()> {
    for doc in docs {
        if let Some(idx_key) = extract_index_key(schema, idx, &doc.key, &doc.json)? {
            let target = target_index_part(idx_parts, &idx_key)?;
            let mut idx_store = target.store.lock().await;
            let _ = upsert_index_entry_if_newer(
                &mut idx_store,
                target.env.as_ref(),
                idx_key,
                &doc.key,
                doc.version,
            )
            .await?;
        }
    }
    Ok(())
}

fn partition_id_to_u64(partition_id: &str) -> u64 {
    if let Some(ArchivePartition::Canonical(id)) = ArchivePartition::parse(partition_id) {
        return id;
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in partition_id.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}
