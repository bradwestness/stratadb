//! Zero-seed peer discovery runtime polling `cluster/nodes/*` and keeping
//! [`crate::env::ServerEnv`]'s peer transport directory synchronized dynamically.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use anyhow::Result;
use strata_node::coord::{DEFAULT_LIVENESS_EXPIRY, LivenessRecord};
use strata_node::ops::{DiscoveredPeer, PeerDiscovery};
use strata_substrate::{Clock, Env};
use tokio::sync::{Mutex as AsyncMutex, watch};
use tokio::task::JoinHandle;

use crate::grpc::{ServerContext, wait_for_shutdown};

const DISCOVERY_POLL_INTERVAL: Duration = Duration::from_secs(1);

struct PeerDiscoveryInner {
    discovery: PeerDiscovery,
    applied_peers: BTreeSet<String>,
}

/// Persistent per-node zero-seed discovery state shared across periodic ticks and control-plane
/// RPCs so monotonic `unchanged_since` liveness expiry persists across calls, plus a non-blocking
/// cached snapshot for `/metrics` and `/v1/console/cluster`.
pub(crate) struct PeerDiscoveryState {
    inner: AsyncMutex<PeerDiscoveryInner>,
    cached: StdMutex<Vec<DiscoveredPeer>>,
    cached_records: StdMutex<BTreeMap<String, LivenessRecord>>,
}

impl Default for PeerDiscoveryState {
    fn default() -> Self {
        Self {
            inner: AsyncMutex::new(PeerDiscoveryInner {
                discovery: PeerDiscovery::new(DEFAULT_LIVENESS_EXPIRY),
                applied_peers: BTreeSet::new(),
            }),
            cached: StdMutex::new(Vec::new()),
            cached_records: StdMutex::new(BTreeMap::new()),
        }
    }
}

impl PeerDiscoveryState {
    /// Returns the most recently discovered cluster node list without blocking on object storage.
    #[must_use]
    pub(crate) fn snapshot(&self) -> Vec<DiscoveredPeer> {
        self.cached.lock().map_or_default(|guard| guard.clone())
    }

    /// Resolves the last observed availability zone for `node_id` without blocking.
    #[must_use]
    pub(crate) fn node_zone(&self, node_id: &str) -> Option<String> {
        if let Ok(guard) = self.cached.lock()
            && let Some(peer) = guard.iter().find(|p| p.node_id == node_id)
        {
            return Some(peer.zone.clone());
        }
        None
    }

    /// Returns live, non-draining warm followers `(node_id, advertise_addr, zone)` advertising
    /// `partition_id` in their `LivenessRecord.warm_following` list.
    #[must_use]
    pub(crate) fn warm_followers_for(&self, partition_id: &str) -> Vec<(String, String, String)> {
        let Ok(guard) = self.cached_records.lock() else {
            return Vec::new();
        };
        guard
            .values()
            .filter(|rec| {
                !rec.capabilities.draining
                    && !rec.advertise_addr.is_empty()
                    && rec.warm_following.iter().any(|p| p == partition_id)
            })
            .map(|rec| {
                (
                    rec.node_id.clone(),
                    rec.advertise_addr.clone(),
                    rec.zone.clone(),
                )
            })
            .collect()
    }

    fn update_snapshot(
        &self,
        peers: Vec<DiscoveredPeer>,
        records: BTreeMap<String, LivenessRecord>,
    ) {
        if let Ok(mut guard) = self.cached.lock() {
            *guard = peers;
        }
        if let Ok(mut guard) = self.cached_records.lock() {
            *guard = records;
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
    crate::grpc::admin_service::dr_ops::refresh_region_freeze_gate(ctx).await;
    let mut state = ctx.peer_discovery.inner.lock().await;
    poll_and_apply(ctx, &mut state).await
}

/// Discovers all currently live peers from `cluster/nodes/*` (including `ctx.node_id` itself)
/// using the persistent monotonic liveness tracker.
pub(crate) async fn discover_live_peers(ctx: &ServerContext) -> Result<Vec<DiscoveredPeer>> {
    let mut state = ctx.peer_discovery.inner.lock().await;
    let _ = state
        .discovery
        .refresh(ctx.env.primary_store(), ctx.env.clock())
        .await?;
    let now = ctx.env.clock().now();
    ctx.peer_discovery.update_snapshot(
        state.discovery.snapshot(now),
        state.discovery.live_records(now),
    );
    Ok(state.discovery.live_peers(now))
}

/// Polls `cluster/nodes/*` into a `node_id -> LivenessRecord` map of currently live peers using
/// the persistent monotonic liveness tracker.
pub(crate) async fn poll_live_records(
    ctx: &ServerContext,
) -> Result<BTreeMap<String, LivenessRecord>> {
    let mut state = ctx.peer_discovery.inner.lock().await;
    let _ = state
        .discovery
        .refresh(ctx.env.primary_store(), ctx.env.clock())
        .await?;
    let now = ctx.env.clock().now();
    let records = state.discovery.live_records(now);
    ctx.peer_discovery
        .update_snapshot(state.discovery.snapshot(now), records.clone());
    Ok(records)
}

async fn poll_and_apply(ctx: &ServerContext, state: &mut PeerDiscoveryInner) -> Result<usize> {
    let _ = state
        .discovery
        .refresh(ctx.env.primary_store(), ctx.env.clock())
        .await?;
    let now = ctx.env.clock().now();
    let snapshot = state.discovery.snapshot(now);
    let records = state.discovery.live_records(now);
    ctx.peer_discovery
        .update_snapshot(snapshot.clone(), records);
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
    for peer in snapshot {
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
