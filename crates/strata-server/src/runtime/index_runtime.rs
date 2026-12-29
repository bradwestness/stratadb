//! Background secondary index builder/maintainer worker (`Building` -> snapshot backfill ->
//! feed tail -> `Active`, plus `Dropping` cleanup) and periodic query-advice summary flusher.

mod global;

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use strata_node::catalog::{
    CatalogError, IndexDef, IndexProgressPhase, IndexScope, IndexState, KeyspaceSchema,
    KeyspaceState, all_partitions_completed_index_phase, list_all_keyspace_schemas,
    load_latest_routing, record_index_partition_progress, remove_dropping_index,
    transition_index_state_from,
};
use strata_node::doc::PartitionDocumentStore;
use strata_node::index::{backfill_local_index_page, purge_local_index_page};
use strata_node::repl::ReplicaState;
use strata_substrate::{Clock, Env};
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;

use crate::grpc::partitions::MountedPartition;
use crate::grpc::{ServerContext, wait_for_shutdown};

use self::global::{maintain_global_dropping, maintain_global_live};

pub(super) const DEFAULT_GENERATION: NonZeroU64 = NonZeroU64::MIN;
const INDEX_MAINTENANCE_INTERVAL: Duration = Duration::from_millis(250);
const ADVICE_FLUSH_INTERVAL_NS: u64 = 60 * 1_000_000_000;
const LOCAL_MAINTENANCE_PAGE_SIZE: usize = 64;

/// Spawns the periodic background worker maintaining secondary indexes (`Building`/`Active`/
/// `Dropping`) and flushing sampled query-shape advice summaries every 60 s.
///
/// Checks `shutdown_rx` cooperatively between maintenance steps and pages so in-flight store
/// commits are never cancelled mid-write during graceful shutdown.
pub(super) fn spawn_index_and_advice_task(
    ctx: Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut last_advice_ns = ctx.env.clock().now().0;
        loop {
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                () = tokio::time::sleep(INDEX_MAINTENANCE_INTERVAL) => {}
            }
            if *shutdown_rx.borrow() {
                break;
            }
            if let Err(err) = run_index_maintenance_once_with_shutdown(&ctx, &shutdown_rx).await {
                tracing::warn!(error = %err, "secondary index maintenance tick failed");
            }
            if *shutdown_rx.borrow() {
                break;
            }
            let now_ns = ctx.env.clock().now().0;
            if now_ns.saturating_sub(last_advice_ns) >= ADVICE_FLUSH_INTERVAL_NS {
                last_advice_ns = now_ns;
                let flush = flush_advice_summary_once(&ctx);
                tokio::select! {
                    biased;
                    () = wait_for_shutdown(&mut shutdown_rx) => break,
                    res = flush => {
                        if let Err(err) = res {
                            tracing::warn!(error = %err, "periodic index advice flush failed");
                        }
                    }
                }
            }
        }
    })
}

/// Flushes any buffered query-shape telemetry on `ctx` to `gen-1/advice/{node_id}/...`.
pub(crate) async fn flush_advice_summary_once(ctx: &ServerContext) -> Result<bool> {
    let now_ms = (ctx.env.clock().wall().0 / 1_000).max(1);
    Ok(ctx
        .advice_collector
        .flush_to_store(ctx.env.primary_store(), &ctx.node_id, now_ms)
        .await?)
}

/// Runs one deterministic pass of local/global secondary index backfill, feed tailing,
/// `Building -> Active` promotion, and `Dropping` cleanup across all active catalog keyspaces.
pub(crate) async fn run_index_maintenance_once(ctx: &ServerContext) -> Result<()> {
    let shutdown_rx = ctx.subscribe_shutdown();
    run_index_maintenance_once_with_shutdown(ctx, &shutdown_rx).await
}

async fn run_index_maintenance_once_with_shutdown(
    ctx: &ServerContext,
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<()> {
    let schemas = list_all_keyspace_schemas(ctx.env.primary_store(), DEFAULT_GENERATION).await?;
    // Refresh the in-memory schema cache for every catalog keyspace before running any index
    // maintenance so an error on one keyspace can never starve schema visibility for others.
    for schema in &schemas {
        ctx.index_schemas.upsert(schema.clone());
    }
    for schema in schemas {
        if *shutdown_rx.borrow() {
            break;
        }
        if schema.state != KeyspaceState::Active || schema.indexes.is_empty() {
            continue;
        }
        for idx in &schema.indexes {
            if *shutdown_rx.borrow() {
                break;
            }
            if ctx
                .test_hooks()
                .is_some_and(|h| h.snapshot().held_indexes.contains(&idx.name))
            {
                continue;
            }
            if let Err(err) = maintain_single_index(ctx, &schema, idx, shutdown_rx).await {
                tracing::warn!(
                    namespace = %schema.namespace,
                    keyspace = %schema.keyspace,
                    index = %idx.name,
                    error = %err,
                    "secondary index maintenance step failed; continuing other indexes"
                );
            }
        }
    }
    Ok(())
}

pub(super) enum SourcePartitionHandle {
    Primary {
        partition_id: String,
        store: Arc<Mutex<PartitionDocumentStore>>,
        replica: Arc<ReplicaState>,
    },
    Dynamic(Arc<MountedPartition>),
}

impl SourcePartitionHandle {
    pub(super) fn partition_id(&self) -> &str {
        match self {
            Self::Primary { partition_id, .. } => partition_id.as_str(),
            Self::Dynamic(part) => part.partition_id.as_str(),
        }
    }
}

pub(super) async fn local_source_partitions(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
) -> Vec<SourcePartitionHandle> {
    let dyn_parts = ctx
        .partitions
        .list_for_keyspace(&schema.namespace, &schema.keyspace)
        .await;
    if !dyn_parts.is_empty() {
        return dyn_parts
            .into_iter()
            .map(SourcePartitionHandle::Dynamic)
            .collect();
    }
    if schema.namespace == ctx.namespace
        && schema.keyspace == ctx.keyspace
        && let (Some(store), Some(replica)) = (ctx.owner_store().await, ctx.replica.clone())
    {
        return vec![SourcePartitionHandle::Primary {
            partition_id: ctx.partition_id.clone(),
            store,
            replica,
        }];
    }
    Vec::new()
}

pub(super) async fn active_routing_partition_ids(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
) -> Result<Vec<String>> {
    match load_latest_routing(
        ctx.env.primary_store(),
        DEFAULT_GENERATION,
        &schema.namespace,
        &schema.keyspace,
    )
    .await
    {
        Ok((table, _)) => Ok(table
            .partitions
            .into_iter()
            .filter(|p| !p.sealed)
            .map(|p| p.partition_id)
            .collect()),
        Err(CatalogError::RoutingNotFound { .. })
            if schema.namespace == ctx.namespace && schema.keyspace == ctx.keyspace =>
        {
            Ok(vec![ctx.partition_id.clone()])
        }
        Err(CatalogError::RoutingNotFound { .. }) => Ok(Vec::new()),
        Err(err) => Err(err.into()),
    }
}

async fn maintain_single_index(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<()> {
    match (idx.scope, idx.state) {
        (IndexScope::Local, IndexState::Building) => {
            maintain_local_building(ctx, schema, idx, shutdown_rx).await
        }
        (IndexScope::Local, IndexState::Active) => Ok(()),
        (IndexScope::Local, IndexState::Dropping) => {
            maintain_local_dropping(ctx, schema, idx, shutdown_rx).await
        }
        (IndexScope::Global, IndexState::Building | IndexState::Active) => {
            maintain_global_live(ctx, schema, idx, shutdown_rx).await
        }
        (IndexScope::Global, IndexState::Dropping) => {
            maintain_global_dropping(ctx, schema, idx).await
        }
    }
}

async fn maintain_local_building(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<()> {
    let sources = local_source_partitions(ctx, schema).await;
    if sources.is_empty() {
        return Ok(());
    }
    for src in &sources {
        if !backfill_one_local_source(ctx, schema, idx, src, shutdown_rx).await? {
            return Ok(());
        }
        record_index_partition_progress(
            ctx.env.primary_store(),
            schema,
            &idx.name,
            IndexProgressPhase::Backfill,
            src.partition_id(),
        )
        .await?;
    }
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
        DEFAULT_GENERATION,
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

async fn backfill_one_local_source(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    src: &SourcePartitionHandle,
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<bool> {
    if *shutdown_rx.borrow() {
        return Ok(false);
    }
    let cut = match src {
        SourcePartitionHandle::Primary { store, .. } => {
            let mut guard = store.lock().await;
            guard.capture_snapshot_cut(ctx.env.as_ref()).await?
        }
        SourcePartitionHandle::Dynamic(part) => {
            let mut guard = part.store.lock().await;
            guard.capture_snapshot_cut(part.env.as_ref()).await?
        }
    };
    let mut resume_after = None;
    loop {
        if *shutdown_rx.borrow() {
            return Ok(false);
        }
        let (_, next_resume, done) = match src {
            SourcePartitionHandle::Primary { store, .. } => {
                let mut guard = store.lock().await;
                backfill_local_index_page(
                    &mut guard,
                    ctx.env.as_ref(),
                    &cut,
                    schema,
                    idx,
                    resume_after,
                    LOCAL_MAINTENANCE_PAGE_SIZE,
                )
                .await?
            }
            SourcePartitionHandle::Dynamic(part) => {
                let mut guard = part.store.lock().await;
                backfill_local_index_page(
                    &mut guard,
                    part.env.as_ref(),
                    &cut,
                    schema,
                    idx,
                    resume_after,
                    LOCAL_MAINTENANCE_PAGE_SIZE,
                )
                .await?
            }
        };
        if done {
            return Ok(true);
        }
        resume_after = next_resume;
    }
}

async fn maintain_local_dropping(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<()> {
    let sources = local_source_partitions(ctx, schema).await;
    if sources.is_empty() {
        return Ok(());
    }
    for src in &sources {
        if !purge_one_local_source(ctx, schema, &idx.name, src, shutdown_rx).await? {
            return Ok(());
        }
        record_index_partition_progress(
            ctx.env.primary_store(),
            schema,
            &idx.name,
            IndexProgressPhase::Drop,
            src.partition_id(),
        )
        .await?;
    }
    let required_pids = active_routing_partition_ids(ctx, schema).await?;
    if !all_partitions_completed_index_phase(
        ctx.env.primary_store(),
        schema,
        &idx.name,
        IndexProgressPhase::Drop,
        &required_pids,
    )
    .await?
    {
        return Ok(());
    }
    let now_ms = (ctx.env.clock().wall().0 / 1_000).max(1);
    let (updated, _) = remove_dropping_index(
        ctx.env.primary_store(),
        DEFAULT_GENERATION,
        &schema.namespace,
        &schema.keyspace,
        &idx.name,
        now_ms,
    )
    .await?;
    ctx.index_schemas.upsert(updated);
    Ok(())
}

async fn purge_one_local_source(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    index_name: &str,
    src: &SourcePartitionHandle,
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<bool> {
    loop {
        if *shutdown_rx.borrow() {
            return Ok(false);
        }
        let (_, done) = match src {
            SourcePartitionHandle::Primary { store, .. } => {
                let mut guard = store.lock().await;
                purge_local_index_page(
                    &mut guard,
                    ctx.env.as_ref(),
                    schema,
                    index_name,
                    LOCAL_MAINTENANCE_PAGE_SIZE,
                )
                .await?
            }
            SourcePartitionHandle::Dynamic(part) => {
                let mut guard = part.store.lock().await;
                purge_local_index_page(
                    &mut guard,
                    part.env.as_ref(),
                    schema,
                    index_name,
                    LOCAL_MAINTENANCE_PAGE_SIZE,
                )
                .await?
            }
        };
        if done {
            return Ok(true);
        }
    }
}

impl ServerContext {
    /// Runs one pass of secondary index backfill, feed tailing, promotion, and cleanup.
    pub async fn run_index_maintenance_once(&self) -> Result<()> {
        run_index_maintenance_once(self).await
    }

    /// Flushes any buffered query-shape telemetry on this node to `gen-1/advice/`.
    pub async fn flush_advice_summary_once(&self) -> Result<bool> {
        flush_advice_summary_once(self).await
    }
}
