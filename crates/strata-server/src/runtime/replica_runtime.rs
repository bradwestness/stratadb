//! Strictly read-only cross-region standby replica runtime (`[dr].role = "read-replica"`).
//!
//! Boots without opening a local write journal, without allocating a boot incarnation, and
//! without publishing node liveness (`cluster/nodes/*`), ensuring zero writes to Region B's
//! mirrored bucket so the replica can run with read-only object-store credentials.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result};
use strata_host::{TonicPeerTransport, TonicTransportConfig};
use strata_node::dr::{ReplicaSyncReport, StandbyReadReplica, StandbyReplicaConfig};
use strata_substrate::{Clock, Env};
use tokio::net::TcpListener;
use tokio::sync::{RwLock, watch};
use tokio::task::JoinHandle;

use crate::config::{DrRole, ServerConfig};
use crate::env::{ServerEnv, build_primary_store};
use crate::grpc::{ServerContext, wait_for_shutdown};
use crate::observability::ObjectStoreOp;
use crate::security::PreparedSecurity;

use super::RunningNode;

/// Starts a read-only cross-region standby replica serving local `EVENTUAL` reads from a
/// mirrored object-store bucket without ever issuing any write to that bucket.
pub(super) async fn start_read_replica(
    cfg: ServerConfig,
    listener: TcpListener,
    security: Box<PreparedSecurity>,
    local_addr: SocketAddr,
    advertise_addr: String,
    tls_enabled: bool,
) -> Result<RunningNode> {
    cfg.dr.validate()?;
    if let Some(sec) = &cfg.network.security {
        sec.validate()?;
    }
    let primary = build_primary_store(&cfg.substrate.primary, cfg.network.security.as_deref())
        .context("open read-replica mirrored object store")?;
    let transport = TonicPeerTransport::new(TonicTransportConfig::default());
    let env = ServerEnv::new(primary, None, transport);

    let replica_cfg = StandbyReplicaConfig {
        partition_id: cfg.network.partition_id.clone(),
        generation: cfg.dr.generation.get(),
        default_max_staleness_ms: cfg.dr.default_max_staleness_ms,
        active_region_hint: cfg.dr.active_region_endpoint.clone(),
    };
    let replica = Arc::new(RwLock::new(StandbyReadReplica::new(replica_cfg)));

    let mut ctx = ServerContext::new(
        cfg.node.node_id.clone(),
        cfg.node.zone.clone(),
        advertise_addr,
        cfg.network.partition_id.clone(),
        cfg.network.namespace.clone(),
        cfg.network.keyspace.clone(),
        Arc::new(env),
        None,
    );
    ctx.web_ui = cfg.network.web_ui;
    ctx.cors_allowed_origins
        .clone_from(&cfg.network.cors_allowed_origins);
    ctx.dr_config = cfg.dr.clone();
    ctx.read_replica = Some(replica);
    ctx.metrics.dr.set_role(DrRole::ReadReplica);

    if let Err(err) = sync_read_replica_once(&ctx).await {
        tracing::warn!(
            error = %err,
            partition = %ctx.partition_id,
            "initial cross-region read-replica sync failed; will retry on poll interval"
        );
    }

    let ctx = Arc::new(ctx);
    let started = Box::pin(security.start_services(listener, &ctx, &cfg.network)).await?;
    let mut bg_tasks = Vec::with_capacity(2);
    if let Some(jwks) = started.jwks_task {
        bg_tasks.push(jwks);
    }
    bg_tasks.push(spawn_replica_poll_task(
        Arc::clone(&ctx),
        ctx.subscribe_shutdown(),
    ));
    bg_tasks.push(
        crate::grpc::admin_service::access_ops::spawn_rbac_sync_task(
            Arc::clone(&ctx),
            ctx.subscribe_shutdown(),
        ),
    );
    if let Some(witness_task) = super::witness_runtime::start_replica_witness_task(
        &ctx,
        cfg.network.security.as_deref(),
        ctx.subscribe_shutdown(),
    )? {
        bg_tasks.push(witness_task);
    }
    ctx.set_ready(true);

    Ok(RunningNode {
        local_addr,
        tls_enabled,
        http_tls: started.http_tls,
        ctx,
        server_task: Some(started.server_task),
        bg_tasks,
        http_gateway: started.http_gateway,
        partition_task: None,
        bootstrap_archive_task: None,
    })
}

/// Runs one read-only sync pass on the node's [`StandbyReadReplica`], fetching mirrored objects
/// completely outside the write lock so local readers are never blocked on object-store I/O.
pub(crate) async fn sync_read_replica_once(
    ctx: &ServerContext,
) -> Result<Option<ReplicaSyncReport>> {
    let Some(replica_lock) = ctx.read_replica.as_ref() else {
        return Ok(None);
    };
    let cursor = {
        let replica = replica_lock.read().await;
        replica.sync_cursor()
    };
    let start = Instant::now();
    let res = StandbyReadReplica::fetch_delta(&cursor, ctx.env.primary_store()).await;
    ctx.metrics
        .record_object_store_op(ObjectStoreOp::List, start.elapsed(), res.is_ok());
    let delta = res?;
    let now_us = ctx.env.clock().wall().0;
    let (report, status) = if delta.is_empty() {
        let replica = replica_lock.read().await;
        let status = replica.status(now_us);
        let report = ReplicaSyncReport {
            applied_position: status.applied_position,
            applied_hlc_us: status.applied_hlc_us,
            replication_lag_us: status.replication_lag_us,
            ..ReplicaSyncReport::default()
        };
        (report, status)
    } else {
        let mut replica = replica_lock.write().await;
        let report = replica.apply_delta(delta, now_us);
        let status = replica.status(now_us);
        (report, status)
    };
    ctx.metrics.dr.record_replica_sync(
        status.replication_lag_us,
        status.applied_position.0,
        status.applied_epoch.0,
    );
    Ok(Some(report))
}

fn spawn_replica_poll_task(
    ctx: Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let poll_interval = ctx.dr_config.replica_poll_interval();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                () = tokio::time::sleep(poll_interval) => {}
            }
            if *shutdown_rx.borrow() {
                break;
            }
            let step = sync_read_replica_once(&ctx);
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                res = step => {
                    if let Err(err) = res {
                        tracing::warn!(error = %err, "cross-region read-replica poll failed");
                    }
                }
            }
        }
    })
}
