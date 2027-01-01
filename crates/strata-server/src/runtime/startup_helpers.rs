//! Server startup helpers: advertise address resolution, [`ServerContext`] assembly, and
//! background worker task spawning for active nodes.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinHandle;

use crate::config::NetworkConfig;
use crate::env::ServerEnv;
use crate::grpc::ServerContext;

use super::catalog_runtime::{spawn_consumer_cleanup_task, spawn_keyspace_purger_task};
use super::discovery_runtime::spawn_discovery_task;
use super::dr_runtime::spawn_dr_mirror_task;
use super::dynamic_full_runtime::spawn_dynamic_full_task;
use super::elasticity_runtime::spawn_elasticity_task;
use super::expiry_runtime::spawn_stateless_expiry_task;
use super::index_runtime::spawn_index_and_advice_task;
use super::liveness_runtime::spawn_liveness_task;
use super::oblog_runtime::spawn_oblog_fold_task;
use super::repl_runtime::spawn_repl_membership_task;

pub(super) fn spawn_background_tasks(
    ctx: &Arc<ServerContext>,
    shared_renewer: Arc<tokio::sync::Mutex<strata_node::coord::LivenessRenewer>>,
    jwks_task: Option<JoinHandle<()>>,
    group_depth: Option<usize>,
) -> Vec<JoinHandle<()>> {
    let mut bg_tasks = vec![
        spawn_liveness_task(
            Arc::clone(&ctx.env),
            shared_renewer,
            ctx.subscribe_shutdown(),
            Arc::clone(&ctx.metrics),
        ),
        spawn_keyspace_purger_task(Arc::clone(ctx), ctx.subscribe_shutdown()),
        spawn_consumer_cleanup_task(Arc::clone(ctx), ctx.subscribe_shutdown()),
        spawn_index_and_advice_task(Arc::clone(ctx), ctx.subscribe_shutdown()),
        spawn_discovery_task(Arc::clone(ctx), ctx.subscribe_shutdown()),
        spawn_oblog_fold_task(Arc::clone(ctx), ctx.subscribe_shutdown()),
        spawn_elasticity_task(Arc::clone(ctx), ctx.subscribe_shutdown()),
        crate::grpc::admin_service::access_ops::spawn_rbac_sync_task(
            Arc::clone(ctx),
            ctx.subscribe_shutdown(),
        ),
    ];
    if ctx.replica.is_none() {
        bg_tasks.push(spawn_stateless_expiry_task(
            Arc::clone(ctx),
            ctx.subscribe_shutdown(),
        ));
    }
    if let Some(jwks) = jwks_task {
        bg_tasks.push(jwks);
    }
    if let Some(dr) = spawn_dr_mirror_task(Arc::clone(ctx), ctx.subscribe_shutdown()) {
        bg_tasks.push(dr);
    }
    if let Some(repl) =
        spawn_repl_membership_task(Arc::clone(ctx), group_depth, ctx.subscribe_shutdown())
    {
        bg_tasks.push(repl);
    }
    if let Some(dyn_full) = spawn_dynamic_full_task(Arc::clone(ctx), ctx.subscribe_shutdown()) {
        bg_tasks.push(dyn_full);
    }
    bg_tasks
}

pub(super) fn resolve_advertise_addr(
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

pub(super) fn build_server_context(
    node_cfg: &strata_node::NodeConfig,
    network: &NetworkConfig,
    advertise_addr: String,
    env: ServerEnv,
    replica: Option<Arc<strata_node::repl::ReplicaState>>,
    protected_streams: Option<&crate::protected_takeover::ProtectedStreams>,
    log_cfg: Option<&crate::config::LogDeviceConfig>,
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
    if let Some(log) = log_cfg
        && log.adapter != crate::config::LogAdapterKind::Memory
        && !log.path.as_os_str().is_empty()
    {
        ctx.metrics.host_stats.set_disk_path(log.path.clone());
    }
    ctx.require_degraded_archive = network.require_degraded_archive;
    ctx.enable_auto_membership = network.enable_auto_membership;
    ctx.web_ui = network.web_ui;
    ctx.cors_allowed_origins
        .clone_from(&network.cors_allowed_origins);
    ctx.configured_group_depth = network.group_depth;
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
