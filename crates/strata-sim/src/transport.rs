//! Deterministic in-process peer RPC transport modeling symmetric/asymmetric partitions,
//! zone cuts, variable latency/reordering, message drops, duplication, and stream breaks.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use serde::{Deserialize, Serialize};
use strata_substrate::{Clock, Transport, TransportError};
use tokio::sync::Notify;

use crate::clock::SimClock;
use crate::object_store::{next_unit_f64, sample_delay};

/// Boxed future returned by [`PeerHandler::handle`].
pub type PeerResponseFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Bytes, TransportError>> + Send + 'a>>;

/// Object-safe peer RPC handler registered by each simulated node on [`SimNetwork`].
pub trait PeerHandler: Send + Sync {
    /// Handles an incoming peer RPC from `from_node`.
    fn handle(&self, from_node: &str, method: &str, payload: Bytes) -> PeerResponseFuture<'_>;
}

/// Fault-injection knobs for [`SimNetwork`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct NetworkFaults {
    /// Minimum one-way message latency in milliseconds.
    #[serde(default)]
    pub min_delay_ms: u64,
    /// Maximum one-way message latency in milliseconds (variance induces reordering).
    #[serde(default)]
    pub max_delay_ms: u64,
    /// Probability (`0.0..=1.0`) that an outbound request is dropped before delivery.
    #[serde(default)]
    pub drop_prob: f64,
    /// Probability (`0.0..=1.0`) that a delivered request is duplicated before the normal call.
    #[serde(default)]
    pub duplicate_prob: f64,
    /// Probability (`0.0..=1.0`) that the response stream breaks after the handler executes.
    #[serde(default)]
    pub stream_break_prob: f64,
}

struct RegisteredPeer {
    zone: String,
    online: bool,
    incarnation: u64,
    handler: Option<Arc<dyn PeerHandler>>,
    clock: Option<SimClock>,
}

struct NetworkState {
    peers: BTreeMap<String, RegisteredPeer>,
    partitioned_links: BTreeSet<(String, String)>,
    cut_zones: BTreeSet<String>,
    faults: NetworkFaults,
    rng: SmallRng,
}

/// Shared deterministic cluster network fabric connecting [`SimTransport`] endpoints.
pub struct SimNetwork {
    state: Mutex<NetworkState>,
    state_notify: Notify,
}

impl SimNetwork {
    /// Creates a new simulated network fabric seeded by `seed`.
    #[must_use]
    pub fn new(seed: u64) -> Self {
        Self {
            state: Mutex::new(NetworkState {
                peers: BTreeMap::new(),
                partitioned_links: BTreeSet::new(),
                cut_zones: BTreeSet::new(),
                faults: NetworkFaults::default(),
                rng: SmallRng::seed_from_u64(seed),
            }),
            state_notify: Notify::new(),
        }
    }

    /// Registers a simulated node in `zone` with an optional incoming RPC handler.
    pub fn register_node(
        &self,
        node_id: impl Into<String>,
        zone: impl Into<String>,
        handler: Option<Arc<dyn PeerHandler>>,
    ) {
        if let Ok(mut guard) = self.state.lock() {
            guard.peers.insert(
                node_id.into(),
                RegisteredPeer {
                    zone: zone.into(),
                    online: true,
                    incarnation: 0,
                    handler,
                    clock: None,
                },
            );
        }
    }

    /// Attaches a [`SimClock`] to an already-registered node so incoming RPCs honor its VM pauses.
    pub fn set_clock(&self, node_id: &str, clock: SimClock) {
        if let Ok(mut guard) = self.state.lock()
            && let Some(peer) = guard.peers.get_mut(node_id)
        {
            peer.clock = Some(clock);
        }
    }

    /// Attaches or replaces the RPC handler for an already-registered node.
    pub fn set_handler(&self, node_id: &str, handler: Arc<dyn PeerHandler>) {
        if let Ok(mut guard) = self.state.lock()
            && let Some(peer) = guard.peers.get_mut(node_id)
        {
            peer.handler = Some(handler);
        }
    }

    /// Marks a node offline (process crash) or back online (restart).
    pub fn set_node_online(&self, node_id: &str, online: bool) {
        if let Ok(mut guard) = self.state.lock()
            && let Some(peer) = guard.peers.get_mut(node_id)
        {
            peer.online = online;
            if !online {
                peer.incarnation = peer.incarnation.saturating_add(1);
            }
        }
        if !online {
            self.state_notify.notify_waiters();
        }
    }

    /// Updates active network-wide fault-injection parameters.
    pub fn set_faults(&self, faults: NetworkFaults) {
        if let Ok(mut guard) = self.state.lock() {
            guard.faults = faults;
        }
    }

    /// Injects an asymmetric directed partition dropping traffic from `from` to `to`.
    pub fn partition_link(&self, from: impl Into<String>, to: impl Into<String>) {
        if let Ok(mut guard) = self.state.lock() {
            guard.partitioned_links.insert((from.into(), to.into()));
        }
    }

    /// Heals a directed partition from `from` to `to`.
    pub fn heal_link(&self, from: &str, to: &str) {
        if let Ok(mut guard) = self.state.lock() {
            guard
                .partitioned_links
                .remove(&(from.to_owned(), to.to_owned()));
        }
    }

    /// Injects a symmetric network partition between `a` and `b`.
    pub fn partition_pair(&self, a: &str, b: &str) {
        self.partition_link(a, b);
        self.partition_link(b, a);
    }

    /// Heals a symmetric network partition between `a` and `b`.
    pub fn heal_pair(&self, a: &str, b: &str) {
        self.heal_link(a, b);
        self.heal_link(b, a);
    }

    /// Isolates an entire availability zone from all other zones (intra-zone traffic stays intact).
    pub fn cut_zone(&self, zone: impl Into<String>) {
        if let Ok(mut guard) = self.state.lock() {
            guard.cut_zones.insert(zone.into());
        }
    }

    /// Restores connectivity for a previously cut availability zone.
    pub fn heal_zone(&self, zone: &str) {
        if let Ok(mut guard) = self.state.lock() {
            guard.cut_zones.remove(zone);
        }
    }

    /// Clears all partitions, zone cuts, and network faults.
    pub fn heal_all(&self) {
        if let Ok(mut guard) = self.state.lock() {
            guard.partitioned_links.clear();
            guard.cut_zones.clear();
            guard.faults = NetworkFaults::default();
        }
    }

    /// Creates a [`SimTransport`] endpoint for `node_id` and attaches `clock` to the registered peer.
    #[must_use]
    pub fn transport_for(
        self: &Arc<Self>,
        node_id: impl Into<String>,
        clock: SimClock,
    ) -> SimTransport {
        let node_id = node_id.into();
        self.set_clock(&node_id, clock.clone());
        SimTransport {
            node_id,
            network: Arc::clone(self),
            clock,
        }
    }

    fn check_link_and_sample_outbound(
        &self,
        from: &str,
        to: &str,
    ) -> Result<(Duration, bool, bool, (u64, u64)), TransportError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|e| TransportError::Protocol(format!("sim network lock poisoned: {e}")))?;
        let incarnations = ensure_reachable(&guard, from, to, None)?;
        let faults = guard.faults;
        let delay = sample_delay(&mut guard.rng, faults.min_delay_ms, faults.max_delay_ms);
        let dropped = faults.drop_prob > 0.0 && next_unit_f64(&mut guard.rng) < faults.drop_prob;
        let duplicate =
            faults.duplicate_prob > 0.0 && next_unit_f64(&mut guard.rng) < faults.duplicate_prob;
        Ok((delay, dropped, duplicate, incarnations))
    }

    fn verify_peers_alive(
        &self,
        from: &str,
        to: &str,
        expected: (u64, u64),
    ) -> Result<(), TransportError> {
        let guard = self
            .state
            .lock()
            .map_err(|e| TransportError::Protocol(format!("sim network lock poisoned: {e}")))?;
        ensure_peers_alive(&guard, from, to, Some(expected)).map(|_| ())
    }

    fn resolve_handler(
        &self,
        from: &str,
        to: &str,
        expected: (u64, u64),
    ) -> Result<(Arc<dyn PeerHandler>, Option<SimClock>), TransportError> {
        let guard = self
            .state
            .lock()
            .map_err(|e| TransportError::Protocol(format!("sim network lock poisoned: {e}")))?;
        ensure_reachable(&guard, from, to, Some(expected))?;
        let peer = guard
            .peers
            .get(to)
            .ok_or_else(|| TransportError::Unreachable(format!("unknown peer {to}")))?;
        let handler = peer
            .handler
            .clone()
            .ok_or_else(|| TransportError::Unreachable(format!("peer {to} has no RPC handler")))?;
        Ok((handler, peer.clock.clone()))
    }

    fn check_return_and_sample(
        &self,
        from: &str,
        to: &str,
        incarnations: (u64, u64),
    ) -> Result<(Duration, bool), TransportError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|e| TransportError::Protocol(format!("sim network lock poisoned: {e}")))?;
        ensure_reachable(&guard, to, from, Some((incarnations.1, incarnations.0)))?;
        let faults = guard.faults;
        let delay = sample_delay(&mut guard.rng, faults.min_delay_ms, faults.max_delay_ms);
        let broken = faults.stream_break_prob > 0.0
            && next_unit_f64(&mut guard.rng) < faults.stream_break_prob;
        Ok((delay, broken))
    }

    fn verify_return_reachable(
        &self,
        from: &str,
        to: &str,
        incarnations: (u64, u64),
    ) -> Result<(), TransportError> {
        let guard = self
            .state
            .lock()
            .map_err(|e| TransportError::Protocol(format!("sim network lock poisoned: {e}")))?;
        ensure_reachable(&guard, to, from, Some((incarnations.1, incarnations.0))).map(|_| ())
    }
}

fn ensure_peers_alive(
    state: &NetworkState,
    from: &str,
    to: &str,
    expected: Option<(u64, u64)>,
) -> Result<(u64, u64), TransportError> {
    let src = state
        .peers
        .get(from)
        .ok_or_else(|| TransportError::Unreachable(format!("unknown source node {from}")))?;
    if !src.online {
        return Err(TransportError::Unreachable(format!(
            "source node {from} is offline"
        )));
    }
    let dst = state
        .peers
        .get(to)
        .ok_or_else(|| TransportError::Unreachable(format!("unknown peer {to}")))?;
    if !dst.online {
        return Err(TransportError::Unreachable(format!("peer {to} is offline")));
    }
    if let Some((exp_src, exp_dst)) = expected {
        if src.incarnation != exp_src {
            return Err(TransportError::Unreachable(format!(
                "source node {from} restarted during in-flight RPC"
            )));
        }
        if dst.incarnation != exp_dst {
            return Err(TransportError::Unreachable(format!(
                "peer {to} restarted during in-flight RPC"
            )));
        }
    }
    Ok((src.incarnation, dst.incarnation))
}

fn ensure_reachable(
    state: &NetworkState,
    from: &str,
    to: &str,
    expected: Option<(u64, u64)>,
) -> Result<(u64, u64), TransportError> {
    let incarnations = ensure_peers_alive(state, from, to, expected)?;
    if state
        .partitioned_links
        .contains(&(from.to_owned(), to.to_owned()))
    {
        return Err(TransportError::Unreachable(format!(
            "link {from} -> {to} is partitioned"
        )));
    }
    let src_zone = &state.peers[from].zone;
    let dst_zone = &state.peers[to].zone;
    if src_zone != dst_zone
        && (state.cut_zones.contains(src_zone) || state.cut_zones.contains(dst_zone))
    {
        return Err(TransportError::Unreachable(format!(
            "zone cut blocks traffic between {from} ({src_zone}) and {to} ({dst_zone})"
        )));
    }
    Ok(incarnations)
}

/// Per-node [`Transport`] implementation backed by [`SimNetwork`].
#[derive(Clone)]
pub struct SimTransport {
    node_id: String,
    network: Arc<SimNetwork>,
    clock: SimClock,
}

impl SimTransport {
    pub(crate) fn node_id(&self) -> &str {
        &self.node_id
    }

    async fn race_peer_crash<F, T>(
        &self,
        fut: F,
        peer_id: &str,
        incarnations: (u64, u64),
    ) -> Result<T, TransportError>
    where
        F: Future<Output = T>,
    {
        tokio::pin!(fut);
        loop {
            let notified = self.network.state_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            self.network
                .verify_peers_alive(&self.node_id, peer_id, incarnations)?;
            tokio::select! {
                biased;
                () = &mut notified => {
                    self.network
                        .verify_peers_alive(&self.node_id, peer_id, incarnations)?;
                }
                output = &mut fut => {
                    self.network
                        .verify_peers_alive(&self.node_id, peer_id, incarnations)?;
                    return Ok(output);
                }
            }
        }
    }

    async fn wait_clock_or_crash(
        &self,
        clock: &SimClock,
        delay: Duration,
        peer_id: &str,
        incarnations: (u64, u64),
    ) -> Result<(), TransportError> {
        if delay.is_zero() && !clock.is_paused() {
            return Ok(());
        }
        self.race_peer_crash(clock.sleep(delay), peer_id, incarnations)
            .await
    }

    async fn invoke_handler_or_crash(
        &self,
        handler: &Arc<dyn PeerHandler>,
        peer_id: &str,
        method: &str,
        payload: Bytes,
        incarnations: (u64, u64),
    ) -> Result<Bytes, TransportError> {
        let handle_fut = handler.handle(&self.node_id, method, payload);
        self.race_peer_crash(handle_fut, peer_id, incarnations)
            .await?
    }

    async fn resolve_ready_handler(
        &self,
        peer_id: &str,
        incarnations: (u64, u64),
    ) -> Result<Arc<dyn PeerHandler>, TransportError> {
        loop {
            let (handler, peer_clock) =
                self.network
                    .resolve_handler(&self.node_id, peer_id, incarnations)?;
            if let Some(callee_clock) = peer_clock
                && callee_clock.is_paused()
            {
                self.wait_clock_or_crash(&callee_clock, Duration::ZERO, peer_id, incarnations)
                    .await?;
                continue;
            }
            return Ok(handler);
        }
    }
}

impl Transport for SimTransport {
    async fn call(
        &self,
        peer_id: &str,
        method: &str,
        payload: Bytes,
    ) -> Result<Bytes, TransportError> {
        let (out_delay, dropped, duplicate, incarnations) = self
            .network
            .check_link_and_sample_outbound(&self.node_id, peer_id)?;
        self.wait_clock_or_crash(&self.clock, out_delay, peer_id, incarnations)
            .await?;
        if dropped {
            return Err(TransportError::Timeout);
        }

        if duplicate {
            let dup_handler = self.resolve_ready_handler(peer_id, incarnations).await?;
            let dup_fut = dup_handler.handle(&self.node_id, method, payload.clone());
            let _ = self.race_peer_crash(dup_fut, peer_id, incarnations).await?;
        }
        let handler = self.resolve_ready_handler(peer_id, incarnations).await?;
        let response = self
            .invoke_handler_or_crash(&handler, peer_id, method, payload, incarnations)
            .await?;

        let (ret_delay, stream_broken) =
            self.network
                .check_return_and_sample(&self.node_id, peer_id, incarnations)?;
        self.wait_clock_or_crash(&self.clock, ret_delay, peer_id, incarnations)
            .await?;
        self.network
            .verify_return_reachable(&self.node_id, peer_id, incarnations)?;
        if stream_broken {
            return Err(TransportError::Timeout);
        }
        Ok(response)
    }
}
