//! Zero-seed peer discovery from object-store liveness records (`cluster/nodes/{node_id}`).

use std::collections::BTreeMap;
use std::time::Duration;

use strata_substrate::{Clock, MonoTime, ObjectStore};

use crate::TierProfile;
use crate::coord::{DEFAULT_LIVENESS_EXPIRY, LivenessTracker, NodeCapabilities};

use super::OpsError;

/// Snapshot of one cluster peer discovered purely via object-store liveness (`advertise_addr`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveredPeer {
    pub node_id: String,
    pub zone: String,
    pub advertise_addr: String,
    pub incarnation: u64,
    pub heartbeat_seq: u64,
    pub capabilities: NodeCapabilities,
    pub live: bool,
    pub owned_partitions: usize,
}

impl DiscoveredPeer {
    /// Returns `true` if this peer is live, not draining, and supports `profile`.
    #[must_use]
    pub fn is_eligible_for(&self, profile: TierProfile) -> bool {
        self.live && !self.capabilities.draining && self.capabilities.supports_profile(profile)
    }
}

/// Zero-seed peer discovery engine backed by [`LivenessTracker`] and `ObjectStore`.
///
/// Nodes discover all peers strictly by polling `cluster/nodes/*` and reading each peer's
/// advertised `advertise_addr`, `zone`, `capabilities`, and monotonic liveness state with zero
/// static seed configuration.
pub struct PeerDiscovery {
    tracker: LivenessTracker,
    last_poll: MonoTime,
}

impl Default for PeerDiscovery {
    fn default() -> Self {
        Self::new(DEFAULT_LIVENESS_EXPIRY)
    }
}

impl PeerDiscovery {
    /// Creates a new zero-seed discovery tracker with the given liveness expiry window.
    #[must_use]
    pub fn new(expiry: Duration) -> Self {
        Self {
            tracker: LivenessTracker::new(expiry),
            last_poll: MonoTime(0),
        }
    }

    /// Polls `cluster/nodes/*` from `store` and refreshes liveness state using monotonic `clock`.
    pub async fn refresh<S: ObjectStore, C: Clock>(
        &mut self,
        store: &S,
        clock: &C,
    ) -> Result<usize, OpsError> {
        let live = self.tracker.poll_all(store, clock).await?;
        self.last_poll = clock.now();
        Ok(live.len())
    }

    /// Returns all discovered peers in deterministic `node_id` order, annotated with live status
    /// at `now` and observed owned-partition counts.
    #[must_use]
    pub fn snapshot(&self, now: MonoTime) -> Vec<DiscoveredPeer> {
        let mut peers = Vec::new();
        for (node_id, observed) in self.tracker.peers() {
            let live = !self.tracker.is_expired(node_id, now);
            let rec = &observed.record;
            let owned_partitions = rec.degraded_owned.len() + rec.oblog_owned.len();
            peers.push(DiscoveredPeer {
                node_id: rec.node_id.clone(),
                zone: rec.zone.clone(),
                advertise_addr: rec.advertise_addr.clone(),
                incarnation: rec.incarnation,
                heartbeat_seq: rec.heartbeat_seq,
                capabilities: rec.capabilities.clone(),
                live,
                owned_partitions,
            });
        }
        peers
    }

    /// Returns only peers considered live at `now`.
    #[must_use]
    pub fn live_peers(&self, now: MonoTime) -> Vec<DiscoveredPeer> {
        self.snapshot(now).into_iter().filter(|p| p.live).collect()
    }

    /// Returns live peer [`crate::coord::LivenessRecord`]s keyed by `node_id` at `now`.
    #[must_use]
    pub fn live_records(&self, now: MonoTime) -> BTreeMap<String, crate::coord::LivenessRecord> {
        self.tracker.live_peers(now)
    }

    /// Builds a deterministic `node_id -> advertise_addr` endpoint directory for all live peers.
    #[must_use]
    pub fn live_endpoint_map(&self, now: MonoTime) -> BTreeMap<String, String> {
        self.live_peers(now)
            .into_iter()
            .map(|p| (p.node_id, p.advertise_addr))
            .collect()
    }

    /// Resolves `advertise_addr` for `node_id` if known and live at `now`.
    #[must_use]
    pub fn live_addr(&self, node_id: &str, now: MonoTime) -> Option<String> {
        if self.tracker.is_expired(node_id, now) {
            return None;
        }
        self.tracker
            .peer(node_id)
            .map(|p| p.record.advertise_addr.clone())
    }

    /// Returns the monotonic timestamp of the most recent successful [`Self::refresh`].
    #[must_use]
    pub const fn last_poll(&self) -> MonoTime {
        self.last_poll
    }
}
