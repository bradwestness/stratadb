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
    let Some(owner) = ctx.owner_store().await else {
        return Ok(());
    };
    let mut store = owner.lock().await;
    let report = store.sweep_expired(ctx.env.as_ref(), config).await?;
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
    Ok(())
}
