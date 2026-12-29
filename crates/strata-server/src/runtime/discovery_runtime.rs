//! Zero-seed peer discovery runtime polling `cluster/nodes/*` and keeping
//! [`crate::env::ServerEnv`]'s peer transport directory synchronized dynamically.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use strata_node::coord::{DEFAULT_LIVENESS_EXPIRY, LivenessRecord};
use strata_node::ops::{DiscoveredPeer, PeerDiscovery};
use strata_substrate::{Clock, Env};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::grpc::{ServerContext, wait_for_shutdown};

const DISCOVERY_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Persistent per-node zero-seed discovery state shared across periodic ticks and control-plane
/// RPCs so monotonic `unchanged_since` liveness expiry persists across calls.
pub(crate) struct PeerDiscoveryState {
    discovery: PeerDiscovery,
    applied_peers: BTreeSet<String>,
}

impl Default for PeerDiscoveryState {
    fn default() -> Self {
        Self {
            discovery: PeerDiscovery::new(DEFAULT_LIVENESS_EXPIRY),
            applied_peers: BTreeSet::new(),
        }
    }
}

/// Spawns the periodic zero-seed peer discovery worker.
pub(super) fn spawn_discovery_task(
    ctx: Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            let step = refresh_peers_once(&ctx);
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                res = step => {
                    if let Err(err) = res {
                        tracing::debug!(error = %err, "zero-seed peer discovery poll failed");
                    }
                }
            }
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                () = tokio::time::sleep(DISCOVERY_POLL_INTERVAL) => {}
            }
        }
    })
}

/// Performs one synchronous zero-seed discovery pass using the persistent tracker, updating
/// `ctx.env`'s peer endpoint directory for live non-cut peers and removing expired peers.
pub(crate) async fn refresh_peers_once(ctx: &ServerContext) -> Result<usize> {
    let mut state = ctx.peer_discovery.lock().await;
    poll_and_apply(ctx, &mut state).await
}

/// Discovers all currently live peers from `cluster/nodes/*` (including `ctx.node_id` itself)
/// using the persistent monotonic liveness tracker.
pub(crate) async fn discover_live_peers(ctx: &ServerContext) -> Result<Vec<DiscoveredPeer>> {
    let mut state = ctx.peer_discovery.lock().await;
    let _ = state
        .discovery
        .refresh(ctx.env.primary_store(), ctx.env.clock())
        .await?;
    Ok(state.discovery.live_peers(ctx.env.clock().now()))
}

/// Polls `cluster/nodes/*` into a `node_id -> LivenessRecord` map of currently live peers using
/// the persistent monotonic liveness tracker.
pub(crate) async fn poll_live_records(
    ctx: &ServerContext,
) -> Result<BTreeMap<String, LivenessRecord>> {
    let mut state = ctx.peer_discovery.lock().await;
    let _ = state
        .discovery
        .refresh(ctx.env.primary_store(), ctx.env.clock())
        .await?;
    Ok(state.discovery.live_records(ctx.env.clock().now()))
}

async fn poll_and_apply(ctx: &ServerContext, state: &mut PeerDiscoveryState) -> Result<usize> {
    let _ = state
        .discovery
        .refresh(ctx.env.primary_store(), ctx.env.clock())
        .await?;
    let now = ctx.env.clock().now();
    let endpoints = state.discovery.live_endpoint_map(now);
    let mut next_applied = BTreeSet::new();
    let mut updated = 0usize;
    for (peer_id, addr) in endpoints {
        if peer_id == ctx.node_id || addr.is_empty() {
            continue;
        }
        if ctx.is_peer_cut(&peer_id) {
            let _ = ctx.env.remove_peer(&peer_id);
            continue;
        }
        if ctx.env.set_peer_addr(peer_id.clone(), &addr).is_ok() {
            next_applied.insert(peer_id);
            updated += 1;
        }
    }
    for peer in state.discovery.snapshot(now) {
        if !peer.live && peer.node_id != ctx.node_id {
            let _ = ctx.env.remove_peer(&peer.node_id);
        }
    }
    for stale_id in state.applied_peers.difference(&next_applied) {
        let _ = ctx.env.remove_peer(stale_id);
    }
    state.applied_peers = next_applied;
    Ok(updated)
}
