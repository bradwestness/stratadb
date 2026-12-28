//! Monotonic-clock peer liveness discovery and expiry tracking (`specs/protocol.md` §5.1).

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use strata_substrate::{
    Clock, MonoTime, ObjectPath, ObjectStore, PutMode, StoreError, VersionToken,
};

use super::error::{CoordError, MAX_COORD_JSON_BYTES, validate_segment_id};
use super::liveness::{DEFAULT_LIVENESS_EXPIRY, LivenessRecord, liveness_path, liveness_prefix};
use super::liveness_state::{self, LivenessState};

pub(crate) enum BootRetirement {
    Live,
    Confirmed,
    Pending(RetirementCas),
}

pub(crate) struct RetirementCas {
    pub(super) intent: RetirementIntent,
    state: LivenessState,
}

impl RetirementCas {
    /// A conflict or ambiguous response can authorize sealing only through durable readback.
    pub(crate) async fn confirm<S: ObjectStore>(mut self, store: &S) -> Result<bool, CoordError> {
        let intent = self.intent;
        let path = liveness_path(&intent.node_id)?;
        if !crate::sst::manifest::boot_fence::fence_retirement(
            store,
            &intent.node_id,
            intent.expected.as_ref(),
            |boot| self.state.supersedes(boot),
        )
        .await?
        {
            return intent.is_retired(store, &path).await;
        }
        match store
            .put(&path, self.state.encode()?, intent.put_mode())
            .await
        {
            Ok(_) => Ok(true),
            Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => {
                intent.is_retired(store, &path).await
            }
            Err(StoreError::Indeterminate(message)) => {
                if intent.is_retired(store, &path).await? {
                    return Ok(true);
                }
                Err(CoordError::AmbiguousWrite(message))
            }
            Err(err) => Err(err.into()),
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub(super) struct RetirementIntent {
    node_id: String,
    incarnation: NonZeroU64,
    expected: Option<VersionToken>,
}

impl RetirementIntent {
    fn put_mode(&self) -> PutMode {
        self.expected
            .clone()
            .map_or(PutMode::Create, PutMode::Update)
    }

    async fn is_retired(
        &self,
        store: &impl ObjectStore,
        path: &ObjectPath,
    ) -> Result<bool, CoordError> {
        Ok(liveness_state::read(store, &self.node_id, path)
            .await?
            .is_some_and(|(state, _)| state.supersedes(self.incarnation.get())))
    }

    /// A competing head writer can proceed once the retirement's exact CAS
    /// precondition has been consumed by retirement, renewal, or cancellation.
    /// An archive slot create requires a separate reservation on the head.
    pub(super) async fn cancel(&self, store: &impl ObjectStore) -> Result<(), CoordError> {
        let path = liveness_path(&self.node_id)?;
        let state = match liveness_state::read(store, &self.node_id, &path).await? {
            Some((state, token)) if self.expected.as_ref() == Some(&token) => Some(state),
            None if self.expected.is_none() => None,
            _ => return Ok(()),
        };
        let bytes = LivenessState::cancel_retirement(state, &self.node_id)?.encode()?;
        match store.put(&path, bytes, self.put_mode()).await {
            Ok(_) | Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => Ok(()),
            // Leave the intent visible on uncertain outcomes. A retry rechecks
            // the precondition even if the cancellation response was lost.
            Err(err) => Err(err.into()),
        }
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

    /// Returns all currently tracked peers in deterministic `node_id` order.
    #[must_use]
    pub const fn peers(&self) -> &BTreeMap<String, ObservedPeer> {
        &self.peers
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
            match liveness_state::read(store, node_id, &meta.path).await {
                Ok(Some((state, token))) => {
                    self.observe_state(node_id, &state, token, clock.now());
                    if state.heartbeat().is_some() {
                        seen.insert(node_id.to_owned());
                    }
                }
                Ok(None) | Err(CoordError::Codec(_)) => {}
                Err(err) => return Err(err),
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
                match liveness_state::read(store, node_id, &path).await? {
                    Some((state, token)) => self.observe_state(node_id, &state, token, clock.now()),
                    None => self.mark_missing(node_id),
                }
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

    fn observe_state(
        &mut self,
        node_id: &str,
        state: &LivenessState,
        token: VersionToken,
        now: MonoTime,
    ) {
        if let Some(heartbeat) = state.heartbeat() {
            if self
                .peer(node_id)
                .is_some_and(|peer| state.supersedes(peer.record.incarnation))
            {
                self.mark_missing(node_id);
            }
            self.observe(heartbeat.record.clone(), token, now);
        } else {
            self.mark_missing(node_id);
        }
    }

    /// Observes the exact object version that a retirement CAS would replace.
    pub(crate) async fn prepare_retirement<S: ObjectStore, C: Clock>(
        &mut self,
        store: &S,
        node_id: &str,
        incarnation: u64,
        clock: &C,
    ) -> Result<BootRetirement, CoordError> {
        let path = liveness_path(node_id)?;
        let current = liveness_state::read(store, node_id, &path).await?;
        let (state, expected) = if let Some((state, token)) = current {
            let now = clock.now();
            self.observe_state(node_id, &state, token.clone(), now);
            if state
                .heartbeat()
                .is_some_and(|heartbeat| heartbeat.record.incarnation == incarnation)
                && (!self.is_expired(node_id, now)
                    || self.peer(node_id).is_none_or(|peer| peer.token != token))
            {
                return Ok(BootRetirement::Live);
            }
            if state.supersedes(incarnation) {
                return Ok(BootRetirement::Confirmed);
            }
            (Some(state), Some(token))
        } else {
            self.mark_missing(node_id);
            (None, None)
        };
        let incarnation = NonZeroU64::new(incarnation)
            .ok_or_else(|| CoordError::Codec("zero liveness retirement incarnation".into()))?;
        Ok(BootRetirement::Pending(RetirementCas {
            intent: RetirementIntent {
                node_id: node_id.to_owned(),
                incarnation,
                expected,
            },
            state: LivenessState::retire(state, node_id, incarnation.get()),
        }))
    }
}
