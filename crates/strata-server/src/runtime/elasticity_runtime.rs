//! Decentralized cluster elasticity workers for KEDA-scaled stateless and `Full` nodes:
//! - Periodic partition adoption (mounts newly assigned split children & rebalanced partitions)
//! - Automatic hot-partition splitting (size, SST fan-out, and sustained write-QPS triggers)
//! - Decentralized ownership rebalancing (`plan_rebalance` + zero-fence stateless handoff)
//! - Background stateless failover watchdog (takes over dead-pod partitions with `STFN` fencing)

mod auto_split;
mod failover;
mod rebalance;

pub(crate) use auto_split::run_auto_split_once;
pub(crate) use failover::run_stateless_failover_once;
pub(crate) use rebalance::{adopt_assigned_partitions_once, run_rebalance_once};

use std::sync::Arc;
use std::time::Duration;

use strata_node::ops::{AutoSplitPolicy, is_automation_paused};
use strata_substrate::Env;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::grpc::{ServerContext, wait_for_shutdown};

const ELASTICITY_POLL_INTERVAL: Duration = Duration::from_secs(5);
const DEFAULT_REBALANCE_IMBALANCE_DELTA: usize = 2;

/// Spawns the decentralized elasticity background loop handling partition adoption, hot-partition
/// auto-splitting, ownership rebalancing, and stateless dead-owner failover.
pub(crate) fn spawn_elasticity_task(
    ctx: Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let split_policy = AutoSplitPolicy::default();
        loop {
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                () = tokio::time::sleep(ELASTICITY_POLL_INTERVAL) => {}
            }
            if *shutdown_rx.borrow() {
                break;
            }
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                () = run_elasticity_tick(&ctx, &split_policy) => {}
            }
        }
    })
}

async fn run_elasticity_tick(ctx: &Arc<ServerContext>, split_policy: &AutoSplitPolicy) {
    if !ctx.is_ready() {
        return;
    }
    if let Err(err) =
        crate::runtime::warm_follower_runtime::reconcile_warm_followers_once(ctx).await
    {
        tracing::warn!(error = %err, "elasticity warm follower reconcile tick failed");
    }
    if is_automation_paused(ctx.env.primary_store(), ctx.generation().get())
        .await
        .unwrap_or(false)
    {
        return;
    }
    if let Err(err) = adopt_assigned_partitions_once(ctx).await {
        tracing::warn!(error = %err, "elasticity partition adoption tick failed");
    }
    if let Err(err) = run_auto_split_once(ctx, split_policy).await {
        tracing::warn!(error = %err, "elasticity auto-split tick failed");
    }
    if let Err(err) = run_rebalance_once(ctx, DEFAULT_REBALANCE_IMBALANCE_DELTA).await {
        tracing::warn!(error = %err, "elasticity rebalance tick failed");
    }
    if let Err(err) = run_stateless_failover_once(ctx).await {
        tracing::warn!(error = %err, "elasticity stateless failover tick failed");
    }
}
