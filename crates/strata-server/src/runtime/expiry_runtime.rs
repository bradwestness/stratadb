//! Periodic background TTL expiry sweeper worker for full-profile partition owners (`T1`).

use std::time::Duration;

use anyhow::Result;
use strata_node::doc::ExpirySweepConfig;
use strata_substrate::{Clock, Env};

use crate::grpc::{ServerContext, wait_for_shutdown};

/// Cadence between background TTL expiry sweeps on active partition owners.
const EXPIRY_SWEEP_INTERVAL: Duration = Duration::from_secs(30);

pub(super) async fn run(ctx: &ServerContext) -> Result<()> {
    if ctx
        .env
        .log_device_for_partition(&ctx.partition_id)
        .is_none()
    {
        return Ok(());
    }
    let mut shutdown = ctx.subscribe_shutdown();
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => {}
        () = run_live(ctx) => {}
    }
    Ok(())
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

/// Sweeps expired TTL documents across the primary partition and all dynamically mounted
/// partitions, returning the total number of deleted documents.
pub(crate) async fn sweep_all_once(ctx: &ServerContext) -> Result<u64> {
    sweep_all_once_with_config(ctx, &ExpirySweepConfig::default()).await
}

async fn sweep_all_once_with_config(
    ctx: &ServerContext,
    config: &ExpirySweepConfig,
) -> Result<u64> {
    let mut total_deleted = 0_u64;
    if let Some(owner) = ctx.owner_store().await {
        let schema = ctx
            .index_schemas
            .local_index_schema(&ctx.namespace, &ctx.keyspace);
        let mut store = owner.lock().await;
        let report = store
            .sweep_expired_with_schema(ctx.env.as_ref(), config, schema.as_deref())
            .await?;
        total_deleted = total_deleted.saturating_add(report.deleted_count as u64);
        if report.deleted_count > 0 {
            tracing::info!(
                partition = %ctx.partition_id,
                deleted = report.deleted_count,
                sst_tables_skipped = report.sst_tables_skipped,
                sst_blocks_skipped = report.sst_blocks_skipped,
                sst_blocks_scanned = report.sst_blocks_scanned,
                "TTL expiry sweeper emitted EXPIRED tombstones"
            );
        }
    }
    for part in ctx.partitions.list_all_active().await {
        let schema = ctx
            .index_schemas
            .local_index_schema(&part.namespace, &part.keyspace);
        let mut store = part.store.lock().await;
        if let Ok(report) = store
            .sweep_expired_with_schema(part.env.as_ref(), config, schema.as_deref())
            .await
        {
            total_deleted = total_deleted.saturating_add(report.deleted_count as u64);
        }
    }
    Ok(total_deleted)
}
