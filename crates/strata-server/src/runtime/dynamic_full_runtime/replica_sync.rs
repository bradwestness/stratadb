//! Dynamic `Full`-profile commit-heartbeat broadcasting and passive replica read-view replay.

use std::sync::Arc;
use std::time::Duration;

use futures::future::join_all;
use strata_proto::peer::v1::{HeartbeatRequest, heartbeat_response};
use strata_proto::peer_codec::log_point_to_proto;
use strata_substrate::{Clock, Env};
use tokio::sync::watch;

use crate::grpc::{ServerContext, wait_for_shutdown};

const SYNC_INTERVAL: Duration = Duration::from_millis(50);
const BASE_REFRESH_EVERY_TICKS: u64 = 100;

pub(super) async fn run_dynamic_replica_sync_loop(
    ctx: Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut tick: u64 = 0;
    loop {
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => break,
            () = ctx.env.clock().sleep(SYNC_INTERVAL) => {}
        }
        if *shutdown_rx.borrow() {
            break;
        }
        tick = tick.wrapping_add(1);
        sync_dynamic_replicas_once(&ctx, tick.is_multiple_of(BASE_REFRESH_EVERY_TICKS)).await;
    }
}

/// Runs one commit-heartbeat broadcast across all owned dynamic `Full` partitions and applies
/// committed log entries into `ReplicaDocumentView` for all passive dynamic `Full` replicas.
pub(crate) async fn sync_dynamic_replicas_once(ctx: &ServerContext, refresh_sst_base: bool) {
    broadcast_dynamic_owner_heartbeats(ctx).await;
    apply_passive_replica_views(ctx, refresh_sst_base).await;
}

async fn broadcast_dynamic_owner_heartbeats(ctx: &ServerContext) {
    let owned = ctx.partitions.list_all_active().await;
    for part in owned {
        if part.partition_id == ctx.partition_id {
            continue;
        }
        let Some(progress) = part.full_owner_progress() else {
            continue;
        };
        let Some((epoch, point, peers)) = progress.borrow().heartbeat() else {
            continue;
        };
        if peers.is_empty() {
            continue;
        }
        let req = HeartbeatRequest {
            partition_id: part.partition_id.clone(),
            owner_node_id: ctx.node_id.clone(),
            epoch: epoch.0,
            commit_point: Some(log_point_to_proto(point)),
            wall_clock_us: ctx.env.clock().wall().0,
        };
        join_all(
            peers
                .iter()
                .map(|peer| send_dynamic_heartbeat(ctx, peer, req.clone())),
        )
        .await;
    }
}

async fn send_dynamic_heartbeat(ctx: &ServerContext, peer: &str, request: HeartbeatRequest) {
    if ctx.is_peer_cut(peer) {
        return;
    }
    if let Ok(resp) = ctx.env.transport().heartbeat(peer, request).await
        && let Some(heartbeat_response::Result::Ack(ack)) = resp.result
    {
        ctx.record_external_wall(ack.wall_clock_us, ctx.env.clock().now());
    }
}

async fn apply_passive_replica_views(ctx: &ServerContext, refresh_sst_base: bool) {
    let passives = ctx.partitions.list_all_passive().await;
    for passive in passives {
        let Some(log) = passive.env.log_device() else {
            continue;
        };
        if refresh_sst_base {
            let _ = passive.view.refresh_base(log, passive.env.as_ref()).await;
        }
        let Ok(true) = passive.view.has_committed_prefix(log).await else {
            continue;
        };
        for _ in 0..8 {
            match passive.view.apply_page(log).await {
                Ok(true) => {}
                Ok(false) | Err(_) => break,
            }
        }
    }
}
