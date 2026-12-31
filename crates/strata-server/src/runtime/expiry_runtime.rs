//! Periodic background TTL expiry sweeper worker for both `full` and stateless `object` /
//! `memory-object` partition owners (`T1`).

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use strata_node::doc::ExpirySweepConfig;
use strata_substrate::{Clock, Env};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::grpc::{ServerContext, wait_for_shutdown};

/// Cadence between background TTL expiry sweeps on active partition owners.
const EXPIRY_SWEEP_INTERVAL: Duration = Duration::from_secs(30);

/// Maximum expired documents committed per stateless sweep tick per partition.
const STATELESS_SWEEP_BATCH_LIMIT: usize = 128;

pub(super) async fn run(ctx: &ServerContext) -> Result<()> {
    let mut shutdown = ctx.subscribe_shutdown();
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => {}
        () = run_live(ctx) => {}
    }
    Ok(())
}

/// Spawns the background TTL expiry sweeper for stateless nodes that have no `Full` partition task.
pub(super) fn spawn_stateless_expiry_task(
    ctx: Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => {}
            () = run_live(&ctx) => {}
        }
    })
}

async fn run_live(ctx: &ServerContext) {
    let config = ExpirySweepConfig::default();
    loop {
        ctx.env.clock().sleep(EXPIRY_SWEEP_INTERVAL).await;
        if let Err(error) = sweep_once(ctx, &config).await {
            tracing::warn!(%error, partition = %ctx.partition_id, "TTL expiry sweep deferred");
        }
    }
}

async fn sweep_once(ctx: &ServerContext, config: &ExpirySweepConfig) -> Result<()> {
    let _ = sweep_all_once_with_config(ctx, config).await?;
    Ok(())
}

/// Sweeps expired TTL documents across the primary partition (`Full` or stateless) and all
/// dynamically mounted partitions, returning the total number of deleted documents.
pub(crate) async fn sweep_all_once(ctx: &ServerContext) -> Result<u64> {
    sweep_all_once_with_config(ctx, &ExpirySweepConfig::default()).await
}

async fn sweep_all_once_with_config(
    ctx: &ServerContext,
    config: &ExpirySweepConfig,
) -> Result<u64> {
    let mut total_deleted = 0_u64;
    let now_us = ctx.env.clock().wall().0;

    if let Some(owner) = ctx.owner_store().await {
        let schema = ctx
            .index_schemas
            .local_index_schema(&ctx.namespace, &ctx.keyspace);
        let mut store = owner.lock().await;
        match store
            .sweep_expired_with_schema(ctx.env.as_ref(), config, schema.as_deref())
            .await
        {
            Ok(report) => {
                total_deleted = total_deleted.saturating_add(report.deleted_count as u64);
            }
            Err(err) => {
                tracing::warn!(
                    partition_id = %ctx.partition_id,
                    error = %err,
                    "primary Full expiry sweep failed; continuing with remaining partitions"
                );
            }
        }
    }
    if let Some(stateless) = ctx.stateless.read().await.clone() {
        let schema = ctx
            .index_schemas
            .local_index_schema(&ctx.namespace, &ctx.keyspace);
        total_deleted = total_deleted.saturating_add(
            sweep_stateless_runtime(ctx, &stateless, now_us, schema.as_deref()).await,
        );
    }
    for part in ctx.partitions.list_all_active().await {
        let schema = ctx
            .index_schemas
            .local_index_schema(&part.namespace, &part.keyspace);
        if let Some((env, _, store_arc)) = part.as_full() {
            let mut store = store_arc.lock().await;
            if let Ok(report) = store
                .sweep_expired_with_schema(env.as_ref(), config, schema.as_deref())
                .await
            {
                total_deleted = total_deleted.saturating_add(report.deleted_count as u64);
            }
        } else if let Some(stateless) = part.as_stateless() {
            total_deleted = total_deleted.saturating_add(
                sweep_stateless_runtime(ctx, stateless, now_us, schema.as_deref()).await,
            );
        }
    }
    Ok(total_deleted)
}

async fn sweep_stateless_runtime(
    ctx: &ServerContext,
    stateless: &crate::grpc::StatelessRuntime,
    now_us: u64,
    schema: Option<&strata_node::catalog::KeyspaceSchema>,
) -> u64 {
    let mut owner = stateless.owner.lock().await;
    if owner.is_stepped_down() || !owner.head().activated {
        return 0;
    }
    let Ok(report) = owner
        .sweep_expired(
            ctx.env.as_ref(),
            now_us,
            schema,
            STATELESS_SWEEP_BATCH_LIMIT,
        )
        .await
    else {
        return 0;
    };
    if report.deleted_count > 0
        && let Some(follower_arc) = &stateless.follower
    {
        let mut follower = follower_arc.lock().await;
        if let Err(err) = follower.catch_up_from_owner(&owner) {
            tracing::warn!(
                partition_id = %owner.head().partition_id,
                error = %err,
                "warm follower catch-up failed after stateless expiry sweep"
            );
        }
    }
    report.deleted_count as u64
}
