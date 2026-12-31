//! Periodic SST folding and SST compaction for dynamically mounted `Full`-profile partitions
//! (`ctx.partitions`).

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use strata_node::TierProfile;
use strata_node::doc::FoldAdoption;
use strata_substrate::{Clock, Env};
use tokio::sync::watch;

use crate::grpc::partitions::MountedPartition;
use crate::grpc::{ServerContext, wait_for_shutdown};

const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(2);
const DYNAMIC_FOLD_MIN_ENTRIES: u64 = 128;
const DYNAMIC_FOLD_MIN_BYTES: u64 = 4 * 1024 * 1024;

pub(super) async fn run_dynamic_fold_compact_loop(
    ctx: Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => break,
            () = ctx.env.clock().sleep(MAINTENANCE_INTERVAL) => {}
        }
        if *shutdown_rx.borrow() {
            break;
        }
        if let Err(err) = run_dynamic_full_maintenance_once(&ctx, false).await {
            tracing::debug!(error = %err, "dynamic Full fold/compact maintenance tick deferred");
        }
    }
}

/// Runs one SST fold + compaction pass across all dynamically mounted `Full`-profile partitions
/// owned by `ctx.node_id` (excluding `ctx.partition_id`), returning the number of partitions
/// that published a new SST fold or compaction.
pub(crate) async fn run_dynamic_full_maintenance_once(
    ctx: &ServerContext,
    force_fold: bool,
) -> Result<usize> {
    let parts = ctx.partitions.list_all_active().await;
    let mut progressed = 0usize;
    for part in parts {
        if part.partition_id == ctx.partition_id || part.as_full().is_none() {
            continue;
        }
        if maintain_one_partition(ctx, &part, force_fold).await {
            progressed += 1;
        }
    }
    Ok(progressed)
}

async fn maintain_one_partition(
    ctx: &ServerContext,
    part: &Arc<MountedPartition>,
    force_fold: bool,
) -> bool {
    let Some((env, _, store_arc)) = part.as_full() else {
        return false;
    };
    let mut did_work = false;
    if try_fold_partition(ctx, part, env, store_arc, force_fold).await {
        did_work = true;
    }
    if try_compact_partition(ctx, part, env, store_arc).await {
        did_work = true;
    }
    did_work
}

async fn try_fold_partition(
    ctx: &ServerContext,
    part: &Arc<MountedPartition>,
    env: &Arc<crate::env::PartitionEnv>,
    store_arc: &Arc<tokio::sync::Mutex<strata_node::doc::PartitionDocumentStore>>,
    force_fold: bool,
) -> bool {
    let capture = {
        let docs = store_arc.lock().await;
        let head = docs.owner().head();
        let promise = docs.owner().local_replica().watch_promise();
        if head.tier_profile != TierProfile::Full
            || head.owner_node_epoch == 0
            || docs.owner().is_stepped_down()
            || head.epoch != *promise.borrow()
        {
            return false;
        }
        let unfolded = docs.unfolded_entries();
        let due = if force_fold {
            unfolded > 0
        } else {
            unfolded >= DYNAMIC_FOLD_MIN_ENTRIES || docs.memtable_bytes() >= DYNAMIC_FOLD_MIN_BYTES
        };
        if !due {
            return false;
        }
        docs.capture_fold()
    };
    let Some(fold) = capture else {
        return false;
    };
    let published = match fold
        .publish_for_adoption_with_owner(env.as_ref(), store_arc)
        .await
    {
        Ok(Some(p)) => p,
        Ok(None) => return false,
        Err(err) => {
            tracing::debug!(partition = %part.partition_id, error = %err, "dynamic Full fold publish deferred");
            return false;
        }
    };
    adopt_published_base(ctx, part, env, store_arc, &published).await
}

async fn try_compact_partition(
    ctx: &ServerContext,
    part: &Arc<MountedPartition>,
    env: &Arc<crate::env::PartitionEnv>,
    store_arc: &Arc<tokio::sync::Mutex<strata_node::doc::PartitionDocumentStore>>,
) -> bool {
    let capture = {
        let docs = store_arc.lock().await;
        let head = docs.owner().head();
        let promise = docs.owner().local_replica().watch_promise();
        if head.tier_profile != TierProfile::Full
            || head.owner_node_epoch == 0
            || docs.owner().is_stepped_down()
            || head.epoch != *promise.borrow()
        {
            return false;
        }
        docs.capture_fold()
    };
    let Some(fold) = capture else {
        return false;
    };
    let Ok(Some(plan)) = fold.prepare_compaction(env.as_ref()).await else {
        return false;
    };
    let Ok(mut pending) = plan.reserve().await else {
        return false;
    };
    let Ok(published) = pending.publish().await else {
        return false;
    };
    adopt_published_base(ctx, part, env, store_arc, &published).await
}

async fn adopt_published_base(
    ctx: &ServerContext,
    part: &Arc<MountedPartition>,
    env: &Arc<crate::env::PartitionEnv>,
    store_arc: &Arc<tokio::sync::Mutex<strata_node::doc::PartitionDocumentStore>>,
    published: &strata_node::doc::PublishedFold<crate::env::ConfiguredObjectStore>,
) -> bool {
    if !ctx.partitions.is_same_mount(&part.partition_id, part).await {
        return false;
    }
    let outcome = {
        let mut docs = store_arc.lock().await;
        published.try_adopt(env.as_ref(), &mut docs)
    };
    match outcome {
        Ok(FoldAdoption::Installed) => true,
        Ok(FoldAdoption::NeedsResync) => {
            if published.resync_replica(env.as_ref()).await.is_ok()
                && ctx.partitions.is_same_mount(&part.partition_id, part).await
            {
                let mut docs = store_arc.lock().await;
                matches!(
                    published.try_adopt(env.as_ref(), &mut docs),
                    Ok(FoldAdoption::Installed)
                )
            } else {
                false
            }
        }
        _ => false,
    }
}
