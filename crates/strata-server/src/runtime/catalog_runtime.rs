//! Startup catalog mounting, background physical purger for soft-dropped keyspaces,
//! and periodic idle consumer-group cleanup (`docs/operations.md` §7).

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::grpc::{ServerContext, wait_for_shutdown};

/// Default interval between background physical keyspace purge sweeps.
const KEYSPACE_PURGE_INTERVAL: Duration = Duration::from_secs(30);

/// Default interval between background idle consumer-group cleanup sweeps (`10 min`).
const CONSUMER_CLEANUP_INTERVAL: Duration = Duration::from_mins(10);

/// Spawns the periodic background purger that physically deletes soft-dropped keyspaces
/// once `now_ms >= purge_after_ms` and unmounts them from `ctx.partitions`.
pub(super) fn spawn_keyspace_purger_task(
    ctx: Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                () = tokio::time::sleep(KEYSPACE_PURGE_INTERVAL) => {}
            }
            if *shutdown_rx.borrow() {
                break;
            }
            let purge_fut = ctx.run_keyspace_purge_once();
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                res = purge_fut => {
                    if let Err(err) = res {
                        tracing::warn!(error = %err, "periodic keyspace physical purge failed");
                    }
                }
            }
        }
    })
}

/// Spawns the periodic background sweeper that drops idle consumer groups past
/// `DEFAULT_CONSUMER_GROUP_TTL_MS` and unmounts their internal lease/dead-letter keyspaces.
pub(super) fn spawn_consumer_cleanup_task(
    ctx: Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                () = tokio::time::sleep(CONSUMER_CLEANUP_INTERVAL) => {}
            }
            if *shutdown_rx.borrow() {
                break;
            }
            let sweep_fut = async {
                let evicted = ctx
                    .dispatchers
                    .evict_idle(
                        &ctx,
                        crate::grpc::consume_service::DEFAULT_DISPATCHER_IDLE_TIMEOUT,
                    )
                    .await;
                if evicted > 0 {
                    tracing::debug!(evicted, "evicted idle competing-consumer dispatchers");
                }
                ctx.run_consumer_cleanup_once().await
            };
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                res = sweep_fut => {
                    match res {
                        Ok(dropped) if dropped > 0 => {
                            tracing::info!(dropped, "periodic idle consumer cleanup dropped groups");
                        }
                        Ok(_) => {}
                        Err(err) => {
                            tracing::warn!(error = %err, "periodic idle consumer cleanup failed");
                        }
                    }
                }
            }
        }
    })
}
