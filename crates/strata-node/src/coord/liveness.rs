//! Object-store node liveness records (`cluster/nodes/{node_id}`), conditional renewal,
//! peer discovery, and monotonic-clock expiry tracking.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bytes::Bytes;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use strata_substrate::{
    Clock, Env, MonoTime, ObjectPath, ObjectStore, PutMode, StoreError, VersionToken,
};

use super::error::{
    CoordError, MAX_COORD_JSON_BYTES, coord_read_range, parse_coord_path, validate_advertise_addr,
    validate_segment_id,
};

/// Default owner liveness expiry window observed by peers (`docs/design.md`: 15 s).
pub const DEFAULT_LIVENESS_EXPIRY: Duration = Duration::from_secs(15);

/// Object-store path for a node's liveness record (`cluster/nodes/{node_id}`).
pub fn liveness_path(node_id: &str) -> Result<ObjectPath, CoordError> {
    validate_segment_id(node_id)?;
    parse_coord_path(format!("cluster/nodes/{node_id}"))
}

/// Prefix listing all node liveness records (`cluster/nodes`).
pub(crate) fn liveness_prefix() -> Result<ObjectPath, CoordError> {
    parse_coord_path("cluster/nodes".to_owned())
}

/// Node heartbeat record stored at `cluster/nodes/{node_id}`.
///
/// `heartbeat_seq` strictly increments on every renewal so every conditional CAS write
/// produces distinct bytes and a fresh [`VersionToken`] (`OS3`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LivenessRecord {
    pub node_id: String,
    pub zone: String,
    pub advertise_addr: String,
    pub incarnation: u64,
    pub heartbeat_seq: u64,
    /// Per-attempt deterministic nonce to disambiguate `StoreError::Indeterminate` writes.
    pub write_nonce: u64,
    /// Informational wall-clock timestamp only (never used for expiry decisions).
    pub wall_us: u64,
}

impl LivenessRecord {
    /// Serializes this liveness record as JSON bytes with bounded payload size.
    pub fn to_json_bytes(&self) -> Result<Bytes, CoordError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self)
            .map_err(|e| CoordError::Codec(format!("encode liveness record: {e}")))?;
        if bytes.len() > MAX_COORD_JSON_BYTES {
            return Err(CoordError::Codec(format!(
                "liveness record exceeds {MAX_COORD_JSON_BYTES} bytes"
            )));
        }
        Ok(Bytes::from(bytes))
    }

    /// Parses and validates a JSON liveness record with bounded payload size.
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self, CoordError> {
        if bytes.len() > MAX_COORD_JSON_BYTES {
            return Err(CoordError::Codec(format!(
                "liveness record exceeds {MAX_COORD_JSON_BYTES} bytes"
            )));
        }
        let rec: Self = serde_json::from_slice(bytes)
            .map_err(|e| CoordError::Codec(format!("decode liveness record: {e}")))?;
        rec.validate()?;
        Ok(rec)
    }

    /// Validates identifier, endpoint address, and sequence invariants.
    pub fn validate(&self) -> Result<(), CoordError> {
        validate_segment_id(&self.node_id)?;
        validate_segment_id(&self.zone)?;
        validate_advertise_addr(&self.advertise_addr)?;
        if self.heartbeat_seq == 0 {
            return Err(CoordError::Codec(
                "liveness heartbeat_seq must be >= 1".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Per-node conditional renewal driver for `cluster/nodes/{node_id}`.
#[derive(Clone, Debug)]
pub struct LivenessRenewer {
    node_id: String,
    zone: String,
    advertise_addr: String,
    incarnation: u64,
    heartbeat_seq: u64,
    last_token: Option<VersionToken>,
}

impl LivenessRenewer {
    /// Creates a new renewer for `node_id` in `zone` with boot `incarnation`.
    pub fn new(
        node_id: impl Into<String>,
        zone: impl Into<String>,
        advertise_addr: impl Into<String>,
        incarnation: u64,
    ) -> Result<Self, CoordError> {
        let node_id = node_id.into();
        let zone = zone.into();
        let advertise_addr = advertise_addr.into();
        validate_segment_id(&node_id)?;
        validate_segment_id(&zone)?;
        validate_advertise_addr(&advertise_addr)?;
        Ok(Self {
            node_id,
            zone,
            advertise_addr,
            incarnation,
            heartbeat_seq: 0,
            last_token: None,
        })
    }

    /// Returns the last confirmed [`VersionToken`] of this node's liveness record.
    #[must_use]
    pub fn last_token(&self) -> Option<&VersionToken> {
        self.last_token.as_ref()
    }

    /// Returns the latest committed heartbeat sequence number.
    #[must_use]
    pub const fn heartbeat_seq(&self) -> u64 {
        self.heartbeat_seq
    }

    /// Renews this node's liveness record via conditional create/update (`OS1`/`OS2`/`OS3`),
    /// resolving `AlreadyExists`, `Precondition`, and `Indeterminate` outcomes safely.
    pub async fn renew<E: Env>(&mut self, env: &E) -> Result<VersionToken, CoordError> {
        let path = liveness_path(&self.node_id)?;
        let store = env.primary_store();
        let wall_us = env.clock().wall().0;

        for attempt in 0..2_u8 {
            let next_seq = self
                .heartbeat_seq
                .checked_add(1)
                .ok_or_else(|| CoordError::Codec("heartbeat_seq overflow".to_owned()))?;
            let write_nonce = env.with_rng(RngCore::next_u64);
            let record = LivenessRecord {
                node_id: self.node_id.clone(),
                zone: self.zone.clone(),
                advertise_addr: self.advertise_addr.clone(),
                incarnation: self.incarnation,
                heartbeat_seq: next_seq,
                write_nonce,
                wall_us,
            };
            let body = record.to_json_bytes()?;
            let mode = match &self.last_token {
                Some(tok) => PutMode::Update(tok.clone()),
                None => PutMode::Create,
            };

            match store.put(&path, body, mode).await {
                Ok(stored) => {
                    self.heartbeat_seq = next_seq;
                    self.last_token = Some(stored.token.clone());
                    return Ok(stored.token);
                }
                Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) if attempt == 0 => {
                    self.sync_from_store(store, &path).await?;
                }
                Err(StoreError::Indeterminate(msg)) => {
                    return self.resolve_indeterminate(store, &path, &record, msg).await;
                }
                Err(err) => return Err(CoordError::Store(err)),
            }
        }

        Err(CoordError::AmbiguousWrite(format!(
            "liveness renewal CAS contention persisted for {}",
            self.node_id
        )))
    }

    async fn sync_from_store<S: ObjectStore>(
        &mut self,
        store: &S,
        path: &ObjectPath,
    ) -> Result<(), CoordError> {
        match store.get(path, Some(coord_read_range())).await {
            Ok(obj) => {
                let existing = LivenessRecord::from_json_bytes(&obj.bytes)?;
                self.check_existing_ownership(&existing)?;
                if existing.incarnation == self.incarnation {
                    self.heartbeat_seq = self.heartbeat_seq.max(existing.heartbeat_seq);
                }
                self.last_token = Some(obj.token);
                Ok(())
            }
            Err(StoreError::NotFound(_)) => {
                self.last_token = None;
                Ok(())
            }
            Err(err) => Err(CoordError::Store(err)),
        }
    }

    async fn resolve_indeterminate<S: ObjectStore>(
        &mut self,
        store: &S,
        path: &ObjectPath,
        attempted: &LivenessRecord,
        msg: String,
    ) -> Result<VersionToken, CoordError> {
        let obj = store
            .get(path, Some(coord_read_range()))
            .await
            .map_err(|_| CoordError::AmbiguousWrite(msg.clone()))?;
        let current = LivenessRecord::from_json_bytes(&obj.bytes)?;
        self.check_existing_ownership(&current)?;
        if current == *attempted {
            self.heartbeat_seq = attempted.heartbeat_seq;
            self.last_token = Some(obj.token.clone());
            return Ok(obj.token);
        }
        if current.incarnation == self.incarnation {
            self.heartbeat_seq = self.heartbeat_seq.max(current.heartbeat_seq);
        }
        self.last_token = Some(obj.token);
        Err(CoordError::AmbiguousWrite(msg))
    }

    fn check_existing_ownership(&self, existing: &LivenessRecord) -> Result<(), CoordError> {
        if existing.node_id != self.node_id {
            return Err(CoordError::Codec(format!(
                "liveness record node_id {:?} does not match {:?}",
                existing.node_id, self.node_id
            )));
        }
        if existing.incarnation > self.incarnation {
            return Err(CoordError::InvalidTransition(format!(
                "liveness incarnation {} for {:?} superseded by incarnation {}",
                self.incarnation, self.node_id, existing.incarnation
            )));
        }
        Ok(())
    }
}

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
    ///
    /// Samples `check_time` before listing (so a VM pause during RPC cannot falsely expire
    /// unchanged peers) and stamps each newly downloaded record with `clock.now()` after
    /// `store.get` completes (so fresh observations are never backdated). Individual corrupt,
    /// oversized, or mismatched peer records are skipped instead of aborting cluster discovery.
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
            // Fast path: if token is unchanged from last poll, skip downloading the body.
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
                    Ok(_) | Err(CoordError::Codec(_) | CoordError::InvalidId { .. }) => {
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
        // Drop entries that disappeared from the bucket listing.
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
                let obj = store.get(&path, Some(coord_read_range())).await?;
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
}
