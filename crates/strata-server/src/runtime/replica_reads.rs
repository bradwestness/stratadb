//! Maintains the replica's read view independently of point requests and owner takeover.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use futures::future::join_all;
use strata_node::{TierProfile, coord::PartitionHead, doc::ReplicaDocumentView};
use strata_proto::peer::v1::{HeartbeatRequest, heartbeat_response};
use strata_proto::peer_codec::log_point_to_proto;
use strata_substrate::{Clock, Env, LogDevice};

use crate::grpc::{ServerContext, wait_for_shutdown};

const APPLY_INTERVAL: Duration = Duration::from_millis(50);
const APPLY_RETRY: Duration = Duration::from_secs(1);
const BASE_REFRESH_INTERVAL: Duration = Duration::from_secs(5);
const INITIAL_BASE_BUDGET: Duration = Duration::from_secs(10);
const COMMIT_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(50);
const FINAL_HEARTBEAT_BUDGET: Duration = Duration::from_secs(1);
const DROP_CACHE_REFRESH_INTERVAL: Duration = Duration::from_secs(1);

pub(super) fn configure(ctx: &mut ServerContext, head: Option<&PartitionHead>) -> Result<()> {
    let Some(head) = head.filter(|head| head.tier_profile == TierProfile::Full) else {
        return Ok(());
    };
    let generation = NonZeroU64::new(head.generation).context("zero replica generation")?;
    let replica = ctx
        .replica
        .as_ref()
        .context("missing full-profile replica")?;
    ctx.replica_documents = Some(ReplicaDocumentView::new(generation, Arc::clone(replica))?);
    Ok(())
}

pub(super) async fn run(ctx: &ServerContext) -> Result<()> {
    if ctx.replica.is_none() {
        return Ok(());
    }
    let mut shutdown = ctx.subscribe_shutdown();
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => {}
        () = async {
            tokio::join!(
                follow(ctx),
                broadcast_commits(ctx),
                refresh_drop_cache(ctx),
            );
        } => {}
    }
    Ok(())
}

async fn follow(ctx: &ServerContext) {
    let (Some(view), Some(log)) = (&ctx.replica_documents, ctx.env.log_device()) else {
        return;
    };
    loop {
        wait_for_role(ctx, false).await;
        tokio::select! {
            biased;
            () = wait_for_role(ctx, true) => {}
            () = follow_replica(ctx, view, log) => {}
        }
    }
}

async fn wait_for_role(ctx: &ServerContext, owner: bool) {
    loop {
        let serves_locally = ctx
            .owner_route()
            .and_then(|owner| owner.serving_epoch())
            .is_some();
        if serves_locally == owner {
            return;
        }
        ctx.env.clock().sleep(APPLY_INTERVAL).await;
    }
}

async fn follow_replica(ctx: &ServerContext, view: &ReplicaDocumentView, log: &impl LogDevice) {
    loop {
        let delay = match view.has_committed_prefix(log).await {
            Ok(true) => break,
            Ok(false) => APPLY_INTERVAL,
            Err(error) => {
                tracing::warn!(%error, partition = %ctx.partition_id, "replica journal reconciliation will retry");
                APPLY_RETRY
            }
        };
        ctx.env.clock().sleep(delay).await;
    }
    // Prefer the covered base before allocating historical overlay state. A
    // slow initial verification may fall back to the bounded journal overlay.
    tokio::select! {
        biased;
        () = ctx.env.clock().sleep(INITIAL_BASE_BUDGET) => {}
        () = refresh_base(ctx, view, log) => {}
    }
    tokio::select! {
        biased;
        () = apply(ctx, view, log) => {}
        () = refresh_bases(ctx, view, log) => {}
    }
}

async fn apply(ctx: &ServerContext, view: &ReplicaDocumentView, log: &impl LogDevice) {
    loop {
        let delay = match view.apply_page(log).await {
            Ok(true) => {
                tokio::task::yield_now().await;
                continue;
            }
            Ok(false) => APPLY_INTERVAL,
            Err(error) => {
                tracing::warn!(%error, partition = %ctx.partition_id, "replica document replay will retry");
                APPLY_RETRY
            }
        };
        ctx.env.clock().sleep(delay).await;
    }
}

async fn refresh_bases(ctx: &ServerContext, view: &ReplicaDocumentView, log: &impl LogDevice) {
    loop {
        ctx.env.clock().sleep(BASE_REFRESH_INTERVAL).await;
        refresh_base(ctx, view, log).await;
    }
}

async fn refresh_base(ctx: &ServerContext, view: &ReplicaDocumentView, log: &impl LogDevice) {
    if let Err(error) = view.refresh_base(log, ctx.env.as_ref()).await {
        tracing::warn!(%error, partition = %ctx.partition_id, "replica SST refresh will retry");
    }
}

async fn broadcast_commits(ctx: &ServerContext) {
    loop {
        broadcast_commit(ctx).await;
        ctx.env.clock().sleep(COMMIT_HEARTBEAT_INTERVAL).await;
    }
}

pub(super) async fn flush_final_commit(ctx: &ServerContext) {
    if tokio::time::timeout(FINAL_HEARTBEAT_BUDGET, broadcast_commit(ctx))
        .await
        .is_err()
    {
        tracing::warn!(partition = %ctx.partition_id, "final commit heartbeat timed out");
    }
}

async fn broadcast_commit(ctx: &ServerContext) {
    if let Some((peers, heartbeat)) = committed_heartbeat(ctx) {
        join_all(
            peers
                .iter()
                .map(|peer| send_heartbeat(ctx, peer, heartbeat.clone())),
        )
        .await;
    }
}

fn committed_heartbeat(ctx: &ServerContext) -> Option<(Arc<[String]>, HeartbeatRequest)> {
    let (epoch, point, peers) = ctx.owner_route()?.heartbeat()?;
    let request = HeartbeatRequest {
        partition_id: ctx.partition_id.clone(),
        owner_node_id: ctx.node_id.clone(),
        epoch: epoch.0,
        commit_point: Some(log_point_to_proto(point)),
        wall_clock_us: ctx.env.clock().wall().0,
    };
    Some((peers, request))
}

async fn refresh_drop_cache(ctx: &ServerContext) {
    loop {
        ctx.env.clock().sleep(DROP_CACHE_REFRESH_INTERVAL).await;
        crate::grpc::data_service::routing_guard::refresh_keyspace_drop_cache(ctx).await;
    }
}

async fn send_heartbeat(ctx: &ServerContext, peer: &str, request: HeartbeatRequest) {
    if let Ok(response) = ctx.env.transport().heartbeat(peer, request).await
        && let Some(heartbeat_response::Result::Ack(ack)) = response.result
    {
        ctx.record_external_wall(ack.wall_clock_us, ctx.env.clock().now());
    }
}
