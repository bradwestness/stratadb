//! Periodic `cluster/nodes/{node_id}` liveness renewal task for [`crate::RunningNode`].

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use strata_node::coord::{LivenessRenewer, NodeCapabilities};
use strata_substrate::Env;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::env::ServerEnv;
use crate::grpc::wait_for_shutdown;

/// Default interval between periodic `cluster/nodes/{node_id}` liveness renewals.
const LIVENESS_RENEW_INTERVAL: Duration = Duration::from_secs(3);

pub(super) fn build_liveness_renewer(
    node_cfg: &strata_node::NodeConfig,
    advertise_addr: &str,
    incarnation: std::num::NonZeroU64,
    partition_id: &str,
    is_stateless: bool,
) -> Result<LivenessRenewer> {
    let mut renewer = LivenessRenewer::new(
        &node_cfg.node_id,
        &node_cfg.zone,
        advertise_addr,
        incarnation.get(),
    )
    .context("construct liveness renewer")?;
    if is_stateless {
        renewer
            .set_capabilities(NodeCapabilities::stateless(0))
            .context("set stateless node capabilities")?;
        renewer.set_oblog_owned([partition_id.to_owned()]);
    }
    Ok(renewer)
}

pub(super) fn spawn_liveness_task(
    env: Arc<ServerEnv>,
    renewer: LivenessRenewer,
    shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    spawn_liveness_task_with_interval(env, renewer, shutdown_rx, LIVENESS_RENEW_INTERVAL)
}

pub(crate) fn spawn_liveness_task_with_interval<E: Env + 'static>(
    env: Arc<E>,
    mut renewer: LivenessRenewer,
    mut shutdown_rx: watch::Receiver<bool>,
    interval: Duration,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                () = tokio::time::sleep(interval) => {}
            }
            if *shutdown_rx.borrow() {
                break;
            }
            let renew_fut = renewer.renew(env.as_ref());
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                res = renew_fut => {
                    if let Err(err) = res {
                        tracing::warn!(error = %err, "periodic node liveness renewal failed");
                    }
                }
            }
        }
    })
}
