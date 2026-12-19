//! Live single-partition node runtime: binds the TCP/HTTP2 gRPC listener, serves
//! `PeerReplication`, `StrataData`, and `StrataAdmin`, runs periodic object-store liveness
//! renewal, activates owner `PartitionDocumentStore`, and handles graceful shutdown.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use rand::RngCore;
use strata_node::coord::{
    CoordError, LivenessRenewer, PartitionHead, create_head, load_head, reserve_boot_incarnation,
};
use strata_node::repl::ReplicaState;
use strata_proto::peer_codec::validate_identifier;
use strata_substrate::{Clock, Env, VersionToken};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;

use crate::archive_runtime;
use crate::config::{NetworkConfig, ServerConfig};
use crate::env::{ConfiguredLogDevice, ServerEnv, boot_node};
use crate::grpc::{ServerContext, build_grpc_router, wait_for_shutdown};
use crate::protected_takeover::TakeoverPolicy;

mod base_adoption;
mod compaction_runtime;
mod fold_runtime;
mod owner_startup;
mod replica_reads;
use owner_startup::{activate_starting_owner, spawn_partition_task};
pub(crate) use owner_startup::{install_activated_store, owner_recovery_unavailable};

/// Default interval between periodic `cluster/nodes/{node_id}` liveness renewals.
const LIVENESS_RENEW_INTERVAL: Duration = Duration::from_secs(3);

/// Maximum time [`RunningNode::shutdown`] waits for in-flight HTTP/2 streams (including
/// flow-control-stalled clients) to drain after `GOAWAY` before aborting the server task.
const GRACEFUL_SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Handle to a running `strata-node` instance serving live HTTP/2 gRPC traffic.
pub struct RunningNode {
    local_addr: SocketAddr,
    ctx: Arc<ServerContext>,
    server_task: Option<JoinHandle<Result<(), tonic::transport::Error>>>,
    liveness_task: Option<JoinHandle<()>>,
    partition_task: Option<JoinHandle<Result<()>>>,
    bootstrap_archive_task: Option<JoinHandle<Result<()>>>,
}

impl RunningNode {
    /// Boots substrate adapters, binds the gRPC listener, publishes initial liveness,
    /// activates the owner [`strata_node::doc::PartitionDocumentStore`] for its partition,
    /// and marks the node ready. The partition worker completes protected recovery or
    /// an outstanding startup archive receipt before marking a pending owner ready.
    pub async fn start(cfg: ServerConfig) -> Result<Self> {
        validate_network_identifiers(&cfg.network)?;
        let listener = TcpListener::bind(&cfg.network.listen_addr)
            .await
            .with_context(|| format!("bind gRPC listener on {}", cfg.network.listen_addr))?;
        Self::start_with_listener(cfg, listener).await
    }

    /// Boots substrate adapters and serves live gRPC traffic on an already-bound [`TcpListener`].
    ///
    /// Object-store-only bootstrap steps (`ensure_partition_head`, boot incarnation allocation,
    /// and initial liveness renewal) complete *before* spawning the gRPC server so incoming peer
    /// `Probe`/`Append` RPCs queue cleanly in the kernel listen backlog and cannot mutate
    /// `ReplicaState` before the DUR-003 non-empty-journal check finishes.
    pub async fn start_with_listener(cfg: ServerConfig, listener: TcpListener) -> Result<Self> {
        validate_network_identifiers(&cfg.network)?;
        let takeover = TakeoverPolicy::configured(&cfg)?;
        let local_addr = listener.local_addr().context("query bound local_addr")?;
        let advertise_addr = cfg
            .network
            .advertise_addr
            .clone()
            .unwrap_or_else(|| format!("http://{local_addr}"));

        let node = boot_node(&cfg)?;
        let (node_cfg, mut env) = node.into_parts();

        let replica = match env.log_device() {
            Some(log) => Some(open_runtime_replica(&cfg.network.partition_id, log).await?),
            None => None,
        };

        let partition_head = if let Some(replica_state) = replica.as_ref() {
            Some(
                ensure_partition_head(
                    &env,
                    &node_cfg.node_id,
                    &cfg.network,
                    replica_state.as_ref(),
                )
                .await?,
            )
        } else {
            None
        };

        let incarnation =
            reserve_boot_incarnation(env.primary_store(), &node_cfg.node_id, env.clock().wall())
                .await
                .context("reserve boot incarnation")?;
        let mut renewer = LivenessRenewer::new(
            &node_cfg.node_id,
            &node_cfg.zone,
            &advertise_addr,
            incarnation.get(),
        )
        .context("construct liveness renewer")?;
        let _ = renewer
            .renew(&env)
            .await
            .context("publish initial node liveness")?;
        env.set_local_identity(node_cfg.node_id.clone(), incarnation);

        let mut ctx = ServerContext::new(
            node_cfg.node_id.clone(),
            node_cfg.zone.clone(),
            advertise_addr,
            cfg.network.partition_id.clone(),
            cfg.network.namespace.clone(),
            cfg.network.keyspace.clone(),
            Arc::new(env),
            replica,
        );
        ctx.require_degraded_archive = cfg.network.require_degraded_archive;
        ctx.shared_only_a5 = cfg.network.shared_only_a5;
        replica_reads::configure(&mut ctx, partition_head.as_ref().map(|(head, _)| head))?;
        if cfg.network.stages_a5() {
            ctx.staged_a5 = takeover.as_ref().map(TakeoverPolicy::streams).cloned();
        }
        let bootstrap_archive = archive_runtime::prepare_bootstrap(
            &mut ctx,
            partition_head.as_ref().map(|(head, _)| head),
        )
        .await?;
        let ctx = Arc::new(ctx);

        let liveness_task =
            spawn_liveness_task(Arc::clone(&ctx.env), renewer, ctx.subscribe_shutdown());
        let server_task = spawn_grpc_server(listener, &ctx, ctx.subscribe_shutdown());
        let bootstrap_archive_task = bootstrap_archive.map(|archive| archive.spawn(&ctx));

        Self {
            local_addr,
            ctx,
            server_task: Some(server_task),
            liveness_task: Some(liveness_task),
            partition_task: None,
            bootstrap_archive_task,
        }
        .complete_startup(partition_head, takeover, cfg.network.group_depth)
        .await
    }

    async fn complete_startup(
        mut self,
        head: Option<(PartitionHead, VersionToken)>,
        takeover: Option<TakeoverPolicy>,
        group_depth: Option<usize>,
    ) -> Result<Self> {
        let result = activate_starting_owner(&self.ctx, head, takeover.as_ref(), group_depth).await;
        let startup = match result {
            Ok(startup) => startup,
            Err(err) => {
                let _ = self.shutdown().await;
                return Err(err);
            }
        };
        self.ctx.set_ready(startup.is_ready());
        self.partition_task = Some(spawn_partition_task(
            &self.ctx,
            takeover,
            group_depth,
            startup,
        ));
        Ok(self)
    }

    /// Returns the actual socket address bound by the gRPC server.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Returns the HTTP/2 endpoint URI (`http://<local_addr>`) for connecting gRPC clients.
    #[must_use]
    pub fn endpoint_uri(&self) -> String {
        format!("http://{}", self.local_addr)
    }

    /// Returns the shared [`ServerContext`] mounted in all gRPC services.
    #[must_use]
    pub const fn context(&self) -> &Arc<ServerContext> {
        &self.ctx
    }

    /// Returns the node's [`ServerEnv`] (e.g., to dynamically update peer addresses).
    #[must_use]
    pub fn env(&self) -> &Arc<ServerEnv> {
        &self.ctx.env
    }

    /// Gracefully stops background tasks, drains the gRPC listener (bounding stalled HTTP/2
    /// streams so shutdown cannot deadlock), and waits for all tracked streaming RPC tasks to
    /// finish before releasing the local journal lock.
    pub async fn shutdown(mut self) -> Result<()> {
        self.ctx.set_ready(false);
        self.ctx.trigger_shutdown();
        if let Some(task) = self.liveness_task.take() {
            let _ = task.await;
        }
        let partition_result = if let Some(task) = self.partition_task.take() {
            task.await
                .context("join partition task")
                .and_then(|result| result)
        } else {
            Ok(())
        };
        let bootstrap_result = if let Some(task) = self.bootstrap_archive_task.take() {
            task.await
                .context("join bootstrap archive task")
                .and_then(|result| result)
        } else {
            Ok(())
        };
        let server_res = if let Some(mut task) = self.server_task.take() {
            if let Ok(join_res) =
                tokio::time::timeout(GRACEFUL_SHUTDOWN_DRAIN_TIMEOUT, &mut task).await
            {
                Some(
                    join_res
                        .context("join gRPC server task")?
                        .context("gRPC server exited with error"),
                )
            } else {
                tracing::warn!(
                    timeout_secs = GRACEFUL_SHUTDOWN_DRAIN_TIMEOUT.as_secs(),
                    "gRPC graceful drain timed out with stalled client connections; aborting listener"
                );
                task.abort();
                let _ = task.await;
                None
            }
        } else {
            None
        };
        // Once the HTTP/2 listener has exited or exceeded the graceful drain window,
        // force-cancel any remaining stalled in-flight mutations so `drain_rpcs()` and
        // `FormattedJournal` lock release remain strictly bounded.
        self.ctx.trigger_force_cancel();
        self.ctx.drain_rpcs().await;
        // Drained mutations can advance the commit index after the periodic sender stops.
        replica_reads::flush_final_commit(&self.ctx).await;
        bootstrap_result?;
        partition_result?;
        if let Some(res) = server_res {
            res?;
        }
        Ok(())
    }
}

impl Drop for RunningNode {
    fn drop(&mut self) {
        self.ctx.set_ready(false);
        self.ctx.trigger_shutdown();
        self.ctx.trigger_force_cancel();
        if let Some(task) = self.liveness_task.take() {
            task.abort();
        }
        if let Some(task) = self.partition_task.take() {
            task.abort();
        }
        if let Some(task) = self.bootstrap_archive_task.take() {
            task.abort();
        }
        if let Some(task) = self.server_task.take() {
            task.abort();
        }
    }
}

fn validate_network_identifiers(network: &NetworkConfig) -> Result<()> {
    validate_identifier("partition_id", &network.partition_id)
        .context("invalid network.partition_id")?;
    validate_identifier("namespace", &network.namespace).context("invalid network.namespace")?;
    validate_identifier("keyspace", &network.keyspace).context("invalid network.keyspace")?;
    if let Some(owner) = &network.initial_owner {
        validate_identifier("initial_owner", owner).context("invalid network.initial_owner")?;
    }
    for replica in &network.replicas {
        validate_identifier("replicas", replica).context("invalid network.replicas entry")?;
    }
    Ok(())
}

fn spawn_grpc_server(
    listener: TcpListener,
    ctx: &Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<Result<(), tonic::transport::Error>> {
    let incoming = TcpListenerStream::new(listener);
    let router = build_grpc_router(ctx);
    tokio::spawn(async move {
        router
            .serve_with_incoming_shutdown(incoming, async move {
                wait_for_shutdown(&mut shutdown_rx).await;
            })
            .await
    })
}

fn spawn_liveness_task(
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

async fn open_runtime_replica(
    partition_id: &str,
    log: &ConfiguredLogDevice,
) -> Result<Arc<ReplicaState>> {
    let replica = ReplicaState::open(partition_id, log)
        .await
        .context("open partition replica state")?;
    let base = replica.replay_base().await;
    anyhow::ensure!(
        base.position.0 == 0,
        "server startup requires document and metadata history through journal replay base ({}, {})",
        base.position.0,
        base.epoch.0
    );
    Ok(Arc::new(replica))
}

async fn ensure_partition_head(
    env: &ServerEnv,
    node_id: &str,
    network: &NetworkConfig,
    replica: &ReplicaState,
) -> Result<(PartitionHead, VersionToken)> {
    let store = env.primary_store();
    match load_head(store, &network.partition_id).await {
        Ok(existing) => Ok(existing),
        Err(CoordError::HeadNotFound(_)) => {
            let promised = replica.promised_epoch().await;
            let last_point = replica.last_point().await;
            if promised.0 > 0 || last_point.position.0 > 0 {
                anyhow::bail!(
                    "refusing to bootstrap fresh epoch-1 PartitionHead for {:?}: object store head is missing while local journal already has durable state (promised_epoch={}, last_pos={}, last_epoch={})",
                    network.partition_id,
                    promised.0,
                    last_point.position.0,
                    last_point.epoch.0
                );
            }
            let owner = network
                .initial_owner
                .clone()
                .unwrap_or_else(|| node_id.to_owned());
            let mut replicas: BTreeSet<String> = network.replicas.clone();
            replicas.insert(owner.clone());
            let nonce = env.with_rng(RngCore::next_u64);
            let initial = PartitionHead::initial(&network.partition_id, owner, replicas, nonce)
                .context("construct initial PartitionHead")?;
            match create_head(store, &initial).await {
                Ok(token) => Ok((initial, token)),
                Err(CoordError::HeadAlreadyExists(_)) => load_head(store, &network.partition_id)
                    .await
                    .context("reload PartitionHead after concurrent create"),
                Err(err) => Err(err).context("create initial PartitionHead"),
            }
        }
        Err(err) => Err(err).context("load PartitionHead"),
    }
}

#[cfg(all(test, unix))]
mod tests;
