//! Monotonic-clock peer liveness discovery and expiry tracking (`specs/protocol.md` §5.1).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use strata_substrate::{Clock, MonoTime, ObjectStore, StoreError, VersionToken};

use super::error::{CoordError, MAX_COORD_JSON_BYTES, coord_read_range, validate_segment_id};
use super::liveness::{DEFAULT_LIVENESS_EXPIRY, LivenessRecord, liveness_path, liveness_prefix};

/// Snapshot of a peer's observed liveness state tracked purely on the observer's monotonic clock.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedPeer {
    pub record: LivenessRecord,
    pub token: VersionToken,
    pub unchanged_since: MonoTime,
}

/// Monotonic-clock peer liveness observer immune to wall-clock jumps (`Skew` profile).
#[derive(Clone, Debug)]
pub struct LivenessTracker {
    expiry_window_ns: u64,
    peers: BTreeMap<String, ObservedPeer>,
}

impl Default for LivenessTracker {
    fn default() -> Self {
        Self::new(DEFAULT_LIVENESS_EXPIRY)
    }
}

impl LivenessTracker {
    /// Creates a tracker declaring peers expired once unchanged for at least `expiry_window`.
    #[must_use]
    pub fn new(expiry_window: Duration) -> Self {
        let expiry_window_ns = u64::try_from(expiry_window.as_nanos()).unwrap_or(u64::MAX);
        Self {
            expiry_window_ns,
            peers: BTreeMap::new(),
        }
    }

    /// Records a freshly read `(record, token)` observed at monotonic time `now`.
    ///
    /// Ignores regressed `(incarnation, heartbeat_seq)` observations so stale or zombie
    /// records cannot reset `unchanged_since` or clobber newer metadata.
    pub fn observe(&mut self, record: LivenessRecord, token: VersionToken, now: MonoTime) {
        if let Some(prev) = self.peers.get(&record.node_id) {
            let incoming_ver = (record.incarnation, record.heartbeat_seq);
            let prev_ver = (prev.record.incarnation, prev.record.heartbeat_seq);
            if incoming_ver < prev_ver {
                return;
            }
            let changed = incoming_ver > prev_ver || (prev.token != token && prev.record != record);
            let unchanged_since = if changed { now } else { prev.unchanged_since };
            self.peers.insert(
                record.node_id.clone(),
                ObservedPeer {
                    record,
                    token,
                    unchanged_since,
                },
            );
            return;
        }
        self.peers.insert(
            record.node_id.clone(),
            ObservedPeer {
                record,
                token,
                unchanged_since: now,
            },
        );
    }

    /// Returns the last observed state for `node_id` (even if currently expired), if any.
    #[must_use]
    pub fn peer(&self, node_id: &str) -> Option<&ObservedPeer> {
        self.peers.get(node_id)
    }

    /// Removes a node whose liveness object was deleted or not found.
    pub fn mark_missing(&mut self, node_id: &str) {
        self.peers.remove(node_id);
    }

    /// Returns `true` if `node_id` is missing or its liveness record has remained unchanged
    /// for at least `expiry_window` on the observer's monotonic clock.
    #[must_use]
    pub fn is_expired(&self, node_id: &str, now: MonoTime) -> bool {
        let Some(peer) = self.peers.get(node_id) else {
            return true;
        };
        now.0.saturating_sub(peer.unchanged_since.0) >= self.expiry_window_ns
    }

    /// Returns all currently non-expired peers in deterministic `node_id` order.
    #[must_use]
    pub fn live_peers(&self, now: MonoTime) -> BTreeMap<String, LivenessRecord> {
        self.peers
            .iter()
            .filter(|(id, _)| !self.is_expired(id, now))
            .map(|(id, peer)| (id.clone(), peer.record.clone()))
            .collect()
    }

    /// Polls `cluster/nodes/*` from `store` and updates monotonic observations using `clock`.
    pub async fn poll_all<S: ObjectStore, C: Clock>(
        &mut self,
        store: &S,
        clock: &C,
    ) -> Result<BTreeMap<String, LivenessRecord>, CoordError> {
        let prefix = liveness_prefix()?;
        let check_time = clock.now();
        let metas = store.list(Some(&prefix), None).await?;
        let mut seen = BTreeSet::new();
        for meta in metas {
            let Some(node_id) = meta.path.as_str().strip_prefix("cluster/nodes/") else {
                continue;
            };
            if validate_segment_id(node_id).is_err() {
                continue;
            }
            if meta.size > MAX_COORD_JSON_BYTES as u64 {
                self.mark_missing(node_id);
                continue;
            }
            if let Some(prev) = self.peers.get(node_id)
                && prev.token == meta.token
            {
                seen.insert(node_id.to_owned());
                continue;
            }
            match store.get(&meta.path, Some(coord_read_range())).await {
                Ok(obj) => match LivenessRecord::from_json_bytes(&obj.bytes) {
                    Ok(record) if record.node_id == node_id => {
                        let observed_at = clock.now();
                        seen.insert(node_id.to_owned());
                        self.observe(record, obj.token, observed_at);
                    }
                    Ok(_) | Err(CoordError::Codec(_)) => {
                        self.mark_missing(node_id);
                    }
                    Err(err) => return Err(err),
                },
                Err(StoreError::NotFound(_)) => {
                    self.mark_missing(node_id);
                }
                Err(err) => return Err(CoordError::Store(err)),
            }
        }
        self.peers.retain(|id, _| seen.contains(id));
        Ok(self.live_peers(check_time))
    }

    /// Polls a single node's liveness record directly (`head` fast-path + bounded `get` on change).
    pub async fn poll_node<S: ObjectStore, C: Clock>(
        &mut self,
        store: &S,
        node_id: &str,
        clock: &C,
    ) -> Result<bool, CoordError> {
        let path = liveness_path(node_id)?;
        let check_time = clock.now();
        match store.head(&path).await {
            Ok(meta) => {
                if meta.size > MAX_COORD_JSON_BYTES as u64 {
                    return Err(CoordError::Codec(format!(
                        "liveness record for {node_id:?} exceeds {MAX_COORD_JSON_BYTES} bytes"
                    )));
                }
                if let Some(prev) = self.peers.get(node_id)
                    && prev.token == meta.token
                {
                    return Ok(!self.is_expired(node_id, check_time));
                }
                let obj = match store.get(&path, Some(coord_read_range())).await {
                    Ok(obj) => obj,
                    Err(StoreError::NotFound(_)) => {
                        self.mark_missing(node_id);
                        return Ok(false);
                    }
                    Err(err) => return Err(CoordError::Store(err)),
                };
                let record = LivenessRecord::from_json_bytes(&obj.bytes)?;
                if record.node_id != node_id {
                    return Err(CoordError::Codec(format!(
                        "liveness record node_id {:?} does not match path {node_id:?}",
                        record.node_id
                    )));
                }
                let observed_at = clock.now();
                self.observe(record, obj.token, observed_at);
                Ok(!self.is_expired(node_id, check_time))
            }
            Err(StoreError::NotFound(_)) => {
                self.mark_missing(node_id);
                Ok(false)
            }
            Err(err) => Err(CoordError::Store(err)),
        }
    }

    /// Refreshes liveness and returns the observed incarnation if it is still live.
    pub(super) async fn poll_live_incarnation<S: ObjectStore, C: Clock>(
        &mut self,
        store: &S,
        node_id: &str,
        clock: &C,
    ) -> Result<Option<u64>, CoordError> {
        if !self.poll_node(store, node_id, clock).await? {
            return Ok(None);
        }
        Ok(self.peer(node_id).map(|peer| peer.record.incarnation))
    }
}
