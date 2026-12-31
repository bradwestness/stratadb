//! Background workers for dynamically mounted `Full`-profile partitions (archive uploading,
//! SST folding & compaction, local journal reclamation, commit heartbeat broadcast, and
//! passive replica read-view replay).

mod archive;
mod fold_compact;
mod replica_sync;

pub(crate) use fold_compact::run_dynamic_full_maintenance_once;
pub(crate) use replica_sync::sync_dynamic_replicas_once;

use std::sync::Arc;

use strata_substrate::Env;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::grpc::{ServerContext, wait_for_shutdown};

/// Spawns the multi-partition `Full`-profile background runtime covering every dynamically
/// mounted `Full` partition (owned and passive) in `ctx.partitions`.
pub(super) fn spawn_dynamic_full_task(
    ctx: Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Option<JoinHandle<()>> {
    ctx.env.log_device()?;
    Some(tokio::spawn(async move {
        let archive_fut = archive::run_dynamic_archives(Arc::clone(&ctx), shutdown_rx.clone());
        let maintenance_fut =
            fold_compact::run_dynamic_fold_compact_loop(Arc::clone(&ctx), shutdown_rx.clone());
        let replica_fut =
            replica_sync::run_dynamic_replica_sync_loop(Arc::clone(&ctx), shutdown_rx.clone());
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => {}
            () = async {
                tokio::join!(archive_fut, maintenance_fut, replica_fut);
            } => {}
        }
    }))
}
