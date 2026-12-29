//! Startup catalog mounting and background physical purger for soft-dropped keyspaces.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::grpc::{ServerContext, wait_for_shutdown};

/// Default interval between background physical keyspace purge sweeps.
const KEYSPACE_PURGE_INTERVAL: Duration = Duration::from_secs(30);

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
