//! Live single-partition node runtime: binds the TCP/HTTP2 gRPC listener, serves
//! `PeerReplication`, `StrataData`, and `StrataAdmin`, runs periodic object-store liveness
//! renewal, activates owner `PartitionDocumentStore`, and handles graceful shutdown.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use strata_node::TierProfile;
use strata_node::coord::{
    LivenessRenewer, NodeCapabilities, PartitionHead, reserve_boot_incarnation,
};
use strata_node::oblog::OblogConfig;
use strata_proto::peer_codec::validate_identifier;
use strata_substrate::{Clock, Env, VersionToken};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::archive_runtime;
use crate::config::{NetworkConfig, ServerConfig};
use crate::env::{ServerEnv, boot_node};
use crate::grpc::{ServerContext, wait_for_shutdown};
use crate::http_gateway::HttpGatewayHandle;
use crate::protected_takeover::TakeoverPolicy;
use crate::security::PreparedSecurity;

mod base_adoption;
mod compaction_runtime;
mod expiry_runtime;
mod fold_runtime;
mod gc_runtime;
mod journal_reclaim;
mod oblog_runtime;
mod owner_startup;
mod partition_startup;
mod replica_reads;
use owner_startup::{activate_starting_owner, spawn_partition_task};
pub(crate) use owner_startup::{owner_recovery_unavailable, try_install_activated_store};
use partition_startup::StartupPartition;
pub use partition_startup::capture_archived_recovery_prefix;
pub(crate) use partition_startup::{ReclaimedStartupTarget, retry_reclaimed_proof};

/// Default interval between periodic `cluster/nodes/{node_id}` liveness renewals.
const LIVENESS_RENEW_INTERVAL: Duration = Duration::from_secs(3);

/// Maximum time [`RunningNode::shutdown`] waits for in-flight HTTP/2 streams (including
/// flow-control-stalled clients) to drain after `GOAWAY` before aborting the server task.
const GRACEFUL_SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Handle to a running `strata-node` instance serving live HTTP/2 gRPC traffic.
pub struct RunningNode {
    local_addr: SocketAddr,
    tls_enabled: bool,
    http_tls: Option<tokio_rustls::TlsAcceptor>,
    ctx: Arc<ServerContext>,
    server_task: Option<JoinHandle<Result<(), tonic::transport::Error>>>,
    liveness_task: Option<JoinHandle<()>>,
    jwks_task: Option<JoinHandle<()>>,
    http_gateway: Option<HttpGatewayHandle>,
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
        Box::pin(Self::start_with_listener(cfg, listener)).await
    }

    /// Boots substrate adapters and serves live gRPC traffic on an already-bound [`TcpListener`].
    ///
    /// Verifies the local journal and resolves its partition head before allocating a boot
    /// incarnation, publishing liveness, or serving peer RPCs on the bound listener.
    pub async fn start_with_listener(cfg: ServerConfig, listener: TcpListener) -> Result<Self> {
        validate_network_identifiers(&cfg.network)?;
        let security =
            Box::new(Box::pin(PreparedSecurity::load(cfg.network.security.as_deref())).await?);
        let tls_enabled = security.grpc_tls.is_some();
        let takeover = TakeoverPolicy::configured(&cfg)?;
        let local_addr = listener.local_addr().context("query bound local_addr")?;
        let advertise_addr = resolve_advertise_addr(&cfg.network, local_addr, tls_enabled);

        let node = boot_node(&cfg)?;
        let (node_cfg, mut env) = node.into_parts();

        let protected_streams = takeover.as_ref().map(TakeoverPolicy::streams);
        let (replica, mut partition_head, reclaimed) =
            StartupPartition::open(&env, &node_cfg.node_id, &cfg.network, protected_streams)
                .await?
                .map_or((None, None, None), |startup| {
                    (Some(startup.replica), Some(startup.head), startup.reclaimed)
                });

        let incarnation =
            reserve_boot_incarnation(env.primary_store(), &node_cfg.node_id, env.clock().wall())
                .await
                .context("reserve boot incarnation")?;
        let is_stateless = matches!(
            node_cfg.default_profile,
            TierProfile::Object | TierProfile::MemoryObject
        ) && replica.is_none();
        let mut renewer = build_liveness_renewer(
            &node_cfg,
            &advertise_addr,
            incarnation,
            &cfg.network.partition_id,
            is_stateless,
        )?;
        env.set_local_identity(node_cfg.node_id.clone(), incarnation);

        let mut ctx = build_server_context(
            &node_cfg,
            &cfg.network,
            advertise_addr,
            env,
            replica,
            protected_streams,
        );
        let bootstrap_archive = archive_runtime::prepare_bootstrap(
            &mut ctx,
            partition_head.as_mut(),
            reclaimed.as_ref(),
        )
        .await?;
        replica_reads::configure(&mut ctx, partition_head.as_ref().map(|(head, _)| head))?;
        Box::pin(crate::grpc::data_service::routing_guard::refresh_keyspace_drop_cache(&ctx)).await;
        let _ = renewer
            .renew(ctx.env.as_ref())
            .await
            .context("publish initial node liveness")?;
        let ctx = Arc::new(ctx);
        let started = Box::pin(security.start_services(listener, &ctx, &cfg.network)).await?;
        let liveness_task =
            spawn_liveness_task(Arc::clone(&ctx.env), renewer, ctx.subscribe_shutdown());
        let bootstrap_archive_task = bootstrap_archive.map(|archive| archive.spawn(&ctx));

        let running = Self {
            local_addr,
            tls_enabled,
            http_tls: started.http_tls,
            ctx,
            server_task: Some(started.server_task),
            liveness_task: Some(liveness_task),
            jwks_task: started.jwks_task,
            http_gateway: started.http_gateway,
            partition_task: None,
            bootstrap_archive_task,
        };
        if is_stateless {
            return running
                .complete_stateless_startup(node_cfg.default_profile, incarnation)
                .await;
        }
        running
            .complete_startup(partition_head, takeover, cfg.network.group_depth)
            .await
    }

    async fn complete_stateless_startup(
        mut self,
        profile: TierProfile,
        incarnation: std::num::NonZeroU64,
    ) -> Result<Self> {
        let task = match oblog_runtime::start_stateless(
            &self.ctx,
            profile,
            incarnation,
            OblogConfig::default(),
        )
        .await
        {
            Ok(task) => task,
            Err(err) => {
                let _ = self.shutdown().await;
                return Err(err);
            }
        };
        self.partition_task = Some(task);
        Ok(self)
    }
}

fn build_liveness_renewer(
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

impl RunningNode {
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

    /// Returns the HTTP/2 endpoint URI (`http://` or `https://<local_addr>`) for gRPC clients.
    #[must_use]
    pub fn endpoint_uri(&self) -> String {
        let scheme = if self.tls_enabled { "https" } else { "http" };
        format!("{scheme}://{}", self.local_addr)
    }

    /// Returns the bound HTTP gateway address when `[network.http_listen_addr]` is enabled.
    #[must_use]
    pub fn http_addr(&self) -> Option<SocketAddr> {
        self.http_gateway
            .as_ref()
            .map(HttpGatewayHandle::local_addr)
    }

    /// Returns the HTTP gateway base URL (`http://` or `https://`) when enabled.
    #[must_use]
    pub fn http_base_url(&self) -> Option<String> {
        self.http_gateway.as_ref().map(HttpGatewayHandle::base_url)
    }

    /// Returns the shared [`ServerContext`] mounted in all gRPC services.
    #[must_use]
    pub const fn context(&self) -> &Arc<ServerContext> {
        &self.ctx
    }

    /// Starts the Connect / HTTP-JSON + SSE gateway and built-in web inspector bound to `listen_addr`,
    /// inheriting the node's configured TLS / mTLS acceptor whenever TLS is enabled.
    pub async fn start_http_gateway(
        &self,
        listen_addr: &str,
    ) -> Result<crate::http_gateway::HttpGatewayHandle> {
        crate::http_gateway::HttpGatewayHandle::start_with_tls(
            listen_addr,
            Arc::clone(&self.ctx),
            self.http_tls.clone(),
        )
        .await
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
        *self.ctx.stateless.write().await = None;
        if let Some(gateway) = self.http_gateway.take() {
            gateway.shutdown().await;
        }
        if let Some(task) = self.jwks_task.take() {
            let _ = task.await;
        }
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
        if let Some(task) = self.jwks_task.take() {
            task.abort();
        }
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

fn resolve_advertise_addr(
    network: &NetworkConfig,
    local_addr: SocketAddr,
    tls_enabled: bool,
) -> String {
    let scheme = if tls_enabled { "https" } else { "http" };
    network
        .advertise_addr
        .clone()
        .unwrap_or_else(|| format!("{scheme}://{local_addr}"))
}

fn build_server_context(
    node_cfg: &strata_node::NodeConfig,
    network: &NetworkConfig,
    advertise_addr: String,
    env: ServerEnv,
    replica: Option<Arc<strata_node::repl::ReplicaState>>,
    protected_streams: Option<&crate::protected_takeover::ProtectedStreams>,
) -> ServerContext {
    let mut ctx = ServerContext::new(
        node_cfg.node_id.clone(),
        node_cfg.zone.clone(),
        advertise_addr,
        network.partition_id.clone(),
        network.namespace.clone(),
        network.keyspace.clone(),
        Arc::new(env),
        replica,
    );
    ctx.require_degraded_archive = network.require_degraded_archive;
    ctx.shared_only_a5 = network.shared_only_a5;
    ctx.staged_a5_journal_reclaim = network.staged_a5_journal_reclaim;
    ctx.cloud_journal_reclaim = network.cloud_journal_reclaim;
    ctx.cloud_journal_reclaim_authority_timeout = Duration::from_secs(u64::from(
        network.cloud_journal_reclaim_authority_timeout_secs.get(),
    ));
    if network.stages_a5() {
        ctx.staged_a5 = protected_streams.cloned();
    }
    ctx
}

#[cfg(test)]
fn spawn_grpc_server(
    listener: TcpListener,
    ctx: &Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<Result<(), tonic::transport::Error>> {
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let router = crate::grpc::build_grpc_router(ctx);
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

#[cfg(all(test, unix))]
mod tests;
