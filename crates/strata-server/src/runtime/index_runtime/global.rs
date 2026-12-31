//! Global secondary index online builder (`Building` -> snapshot backfill -> feed tail ->
//! `Active`) and `Dropping` cleanup orchestration (`X1`).

mod oblog_ops;
mod sync;

use std::sync::Arc;

use anyhow::Result;
use strata_node::catalog::{
    CatalogError, CreateKeyspaceParams, FeedImagePolicy, IndexDef, IndexProgressPhase, IndexState,
    KeyLevelDef, KeyLevelKind, KeyspaceSchema, all_partitions_completed_index_phase,
    create_keyspace_catalog, index_keyspace_name, load_latest_routing,
    record_index_partition_progress, remove_dropping_index, soft_drop_keyspace,
    transition_index_state_from,
};
use strata_node::coord::RetentionClass;
use strata_node::repl::ReplicaState;
use strata_substrate::{Clock, Env};
use tokio::sync::watch;

use crate::grpc::ServerContext;
use crate::grpc::partitions::MountedPartition;

use self::sync::{drain_sealed_source_if_checkpointed, sync_one_source_to_global_index};
use super::{active_routing_partition_ids, local_source_partitions};

pub(super) enum SealedSourceHandle {
    Primary {
        partition_id: String,
        replica: Arc<ReplicaState>,
    },
    Dynamic(Arc<MountedPartition>),
}

impl SealedSourceHandle {
    pub(super) fn partition_id(&self) -> &str {
        match self {
            Self::Primary { partition_id, .. } => partition_id.as_str(),
            Self::Dynamic(part) => part.partition_id.as_str(),
        }
    }

    pub(super) fn replica(&self) -> Option<&Arc<ReplicaState>> {
        match self {
            Self::Primary { replica, .. } => Some(replica),
            Self::Dynamic(part) => part.as_full().map(|(_, r, _)| r),
        }
    }
}

pub(super) async fn maintain_global_live(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<()> {
    let sources = local_source_partitions(ctx, schema).await;
    let sealed_sources = local_sealed_source_partitions(ctx, schema).await?;
    if sources.is_empty() && sealed_sources.is_empty() {
        return Ok(());
    }
    let idx_parts = ensure_global_index_partitions(ctx, schema, idx).await?;

    for sealed in &sealed_sources {
        if *shutdown_rx.borrow() {
            return Ok(());
        }
        drain_sealed_source_if_checkpointed(ctx, schema, idx, sealed, &idx_parts, shutdown_rx)
            .await?;
    }

    if !sync_active_sources(ctx, schema, idx, &sources, &idx_parts, shutdown_rx).await? {
        return Ok(());
    }

    if idx.state == IndexState::Building && !*shutdown_rx.borrow() {
        try_promote_global_index(ctx, schema, idx).await?;
    }
    Ok(())
}

async fn sync_active_sources(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    sources: &[super::SourcePartitionHandle],
    idx_parts: &[Arc<MountedPartition>],
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<bool> {
    for src in sources {
        if *shutdown_rx.borrow() {
            return Ok(false);
        }
        if !sync_one_source_to_global_index(ctx, schema, idx, src, idx_parts, shutdown_rx).await? {
            return Ok(false);
        }
        if idx.state == IndexState::Building {
            record_index_partition_progress(
                ctx.env.primary_store(),
                schema,
                &idx.name,
                IndexProgressPhase::Backfill,
                src.partition_id(),
            )
            .await?;
        }
    }
    Ok(true)
}

async fn try_promote_global_index(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
) -> Result<()> {
    let required_pids = active_routing_partition_ids(ctx, schema).await?;
    if !all_partitions_completed_index_phase(
        ctx.env.primary_store(),
        schema,
        &idx.name,
        IndexProgressPhase::Backfill,
        &required_pids,
    )
    .await?
    {
        return Ok(());
    }
    let now_ms = (ctx.env.clock().wall().0 / 1_000).max(1);
    if let Some((updated, _)) = transition_index_state_from(
        ctx.env.primary_store(),
        ctx.generation(),
        &schema.namespace,
        &schema.keyspace,
        &idx.name,
        IndexState::Building,
        IndexState::Active,
        now_ms,
    )
    .await?
    {
        ctx.index_schemas.upsert(updated);
    }
    Ok(())
}

pub(super) async fn maintain_global_dropping(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
) -> Result<()> {
    let idx_ks = index_keyspace_name(&schema.keyspace, &idx.name);
    match soft_drop_keyspace(
        ctx.env.as_ref(),
        ctx.generation(),
        &schema.namespace,
        &idx_ks,
        0,
    )
    .await
    {
        Ok((dropped_schema, _)) => {
            ctx.partitions
                .set_keyspace_dropped(
                    &schema.namespace,
                    &idx_ks,
                    Some(dropped_schema.purge_after_ms.unwrap_or(0)),
                )
                .await;
        }
        Err(CatalogError::KeyspaceNotFound { .. }) => {}
        Err(err) => return Err(err.into()),
    }
    let now_ms = (ctx.env.clock().wall().0 / 1_000).max(1);
    let (updated, _) = remove_dropping_index(
        ctx.env.primary_store(),
        ctx.generation(),
        &schema.namespace,
        &schema.keyspace,
        &idx.name,
        now_ms,
    )
    .await?;
    ctx.index_schemas.upsert(updated);
    Ok(())
}

async fn local_sealed_source_partitions(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
) -> Result<Vec<SealedSourceHandle>> {
    let table = match load_latest_routing(
        ctx.env.primary_store(),
        ctx.generation(),
        &schema.namespace,
        &schema.keyspace,
    )
    .await
    {
        Ok((table, _)) => table,
        Err(CatalogError::RoutingNotFound { .. }) => return Ok(Vec::new()),
        Err(err) => return Err(err.into()),
    };
    let mut out = Vec::new();
    for entry in table.partitions {
        if !entry.sealed {
            continue;
        }
        if let Some(mounted) = ctx.partitions.find_by_id(&entry.partition_id).await {
            out.push(SealedSourceHandle::Dynamic(mounted));
        } else if entry.partition_id == ctx.partition_id
            && schema.namespace == ctx.namespace
            && schema.keyspace == ctx.keyspace
            && let Some(replica) = ctx.replica.clone()
        {
            out.push(SealedSourceHandle::Primary {
                partition_id: ctx.partition_id.clone(),
                replica,
            });
        }
    }
    Ok(out)
}

async fn ensure_global_index_partitions(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
) -> Result<Vec<Arc<MountedPartition>>> {
    let idx_ks = index_keyspace_name(&schema.keyspace, &idx.name);
    let existing = ctx
        .partitions
        .list_for_keyspace(&schema.namespace, &idx_ks)
        .await;
    if !existing.is_empty() {
        return Ok(existing);
    }
    let mut key_levels: Vec<KeyLevelDef> = idx
        .key_levels
        .iter()
        .map(|l| KeyLevelDef {
            name: l.name.clone(),
            level_type: l.level_type,
        })
        .collect();
    key_levels.push(KeyLevelDef {
        name: "__source_key".to_owned(),
        level_type: KeyLevelKind::Bytes,
    });
    let (owner_node_id, replica_node_ids) =
        crate::grpc::admin_service::placement::plan_dynamic_keyspace_placement(
            ctx,
            schema.tier_profile,
            true,
        )
        .await
        .map_err(|status| anyhow::anyhow!("plan global index placement: {status}"))?;
    let created = create_keyspace_catalog(
        ctx.env.as_ref(),
        CreateKeyspaceParams {
            generation: ctx.generation(),
            namespace: schema.namespace.clone(),
            keyspace: idx_ks.clone(),
            tier_profile: schema.tier_profile,
            retention_class: RetentionClass::default(),
            key_levels,
            group_depth: 0,
            max_group_bytes: None,
            feed_images: FeedImagePolicy::New,
            default_ttl_s: None,
            indexes: Vec::new(),
            initial_partition_id: String::new(),
            owner_node_id,
            replica_node_ids,
            if_not_exists: true,
        },
    )
    .await?;
    ctx.partitions
        .mount_keyspace_partitions(ctx, &created.schema, &created.routing)
        .await?;
    crate::grpc::admin_service::placement::notify_routing_head_changed(ctx, &created.routing).await;
    let mounted = ctx
        .partitions
        .list_for_keyspace(&schema.namespace, &idx_ks)
        .await;
    if mounted.is_empty() {
        anyhow::bail!("mounted global index keyspace {idx_ks} has no partition");
    }
    Ok(mounted)
}
