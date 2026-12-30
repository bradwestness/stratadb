//! Periodic `cluster/nodes/{node_id}` liveness renewal task for [`crate::RunningNode`],
//! sharing its [`LivenessRenewer`] with [`crate::grpc::ServerContext`] so `DrainNode`
//! publishes `capabilities.draining` immediately without heartbeat sequence races.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use strata_node::coord::{LivenessRenewer, NodeCapabilities};
use strata_substrate::Env;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;

use crate::env::ServerEnv;
use crate::grpc::wait_for_shutdown;
use crate::observability::{ObjectStoreOp, ServerMetrics};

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
    renewer: Arc<Mutex<LivenessRenewer>>,
    shutdown_rx: watch::Receiver<bool>,
    metrics: Arc<ServerMetrics>,
) -> JoinHandle<()> {
    spawn_shared_liveness_task_with_interval(
        env,
        renewer,
        shutdown_rx,
        LIVENESS_RENEW_INTERVAL,
        Some(metrics),
    )
}

#[cfg(test)]
pub(crate) fn spawn_liveness_task_with_interval<E: Env + 'static>(
    env: Arc<E>,
    renewer: LivenessRenewer,
    shutdown_rx: watch::Receiver<bool>,
    interval: Duration,
) -> JoinHandle<()> {
    spawn_shared_liveness_task_with_interval(
        env,
        Arc::new(Mutex::new(renewer)),
        shutdown_rx,
        interval,
        None,
    )
}

fn spawn_shared_liveness_task_with_interval<E: Env + 'static>(
    env: Arc<E>,
    renewer: Arc<Mutex<LivenessRenewer>>,
    mut shutdown_rx: watch::Receiver<bool>,
    interval: Duration,
    metrics: Option<Arc<ServerMetrics>>,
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
            let started = Instant::now();
            let renew_fut = async {
                let mut guard = renewer.lock().await;
                guard.renew(env.as_ref()).await
            };
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                res = renew_fut => {
                    if let Some(ref m) = metrics {
                        m.record_object_store_op(ObjectStoreOp::Put, started.elapsed(), res.is_ok());
                    }
                    if let Err(err) = res {
                        tracing::warn!(error = %err, "periodic node liveness renewal failed");
                    }
                }
            }
        }
    })
}
