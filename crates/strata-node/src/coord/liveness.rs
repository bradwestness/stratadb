//! Object-store node liveness records (`cluster/nodes/{node_id}`) and conditional renewal.

use std::num::NonZeroU64;
use std::time::Duration;

use bytes::Bytes;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use strata_substrate::{Clock, Env, ObjectPath, ObjectStore, PutMode, StoreError, VersionToken};

use crate::object_io::MetadataIo;

use super::error::{
    CoordError, MAX_COORD_JSON_BYTES, coord_read_range, map_decode_validation_err,
    parse_coord_path, validate_advertise_addr, validate_segment_id,
};
use super::liveness_state::{Heartbeat, LivenessState};
pub use super::liveness_tracker::{LivenessTracker, ObservedPeer};
use super::metadata::{
    MAX_OWNED_LIST_LEN, NodeCapabilities, cap_owned_partition_list, monotonic_timestamp_ms,
};

/// Maximum warm-followed partition IDs advertised in a single `LivenessRecord`.
pub const MAX_WARM_FOLLOWING_LEN: usize = 64;

/// Default owner liveness expiry window observed by peers (`docs/design.md`: 15 s).
pub const DEFAULT_LIVENESS_EXPIRY: Duration = Duration::from_secs(15);

/// Object-store path for a node's liveness record (`cluster/nodes/{node_id}`).
pub fn liveness_path(node_id: &str) -> Result<ObjectPath, CoordError> {
    validate_segment_id(node_id)?;
    parse_coord_path(format!("cluster/nodes/{node_id}"))
}

pub(crate) async fn require_current_boot(
    store: &impl ObjectStore,
    node_id: &str,
    boot: NonZeroU64,
) -> Result<(), CoordError> {
    current_boot_token(store, node_id, boot.get(), MetadataIo::Direct).await?;
    Ok(())
}

pub(crate) async fn current_boot_token(
    store: &impl ObjectStore,
    node_id: &str,
    boot: u64,
    mode: MetadataIo,
) -> Result<Option<VersionToken>, CoordError> {
    let path = liveness_path(node_id)?;
    match super::liveness_state::read_with_mode(store, node_id, &path, mode).await? {
        Some((state, _)) if state.supersedes(boot) => Err(CoordError::SupersededBoot {
            node_id: node_id.to_owned(),
            boot,
        }),
        Some((_, token)) => Ok(Some(token)),
        None => Ok(None),
    }
}

/// Reads the previous boot incarnation from `cluster/nodes/{node_id}`, returning `0` when
/// absent and falling back to best-effort JSON inspection of `incarnation`/`node_epoch` when
/// the stored object is corrupted so restart incarnation allocation stays strictly monotonic.
pub async fn read_previous_liveness_incarnation<S: ObjectStore>(
    store: &S,
    node_id: &str,
) -> Result<u64, CoordError> {
    let path = liveness_path(node_id)?;
    match store.get(&path, Some(coord_read_range())).await {
        Ok(obj) => match LivenessState::decode(node_id, &obj.bytes) {
            Ok(state) => Ok(state.retired_through().max(
                state
                    .heartbeat()
                    .map_or(0, |heartbeat| heartbeat.record.incarnation),
            )),
            Err(CoordError::Codec(_)) => {
                let hints = inspect_corrupt_liveness_hints(&obj.bytes);
                Ok(hints.incarnation.unwrap_or(0).max(hints.retired_through))
            }
            Err(err) => Err(err),
        },
        Err(StoreError::NotFound(_)) => Ok(0),
        Err(err) => Err(CoordError::Store(err)),
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct CorruptLivenessHints {
    incarnation: Option<u64>,
    retired_through: u64,
    renewed_at_ms: Option<u64>,
}

fn inspect_corrupt_liveness_hints(bytes: &[u8]) -> CorruptLivenessHints {
    if bytes.len() > MAX_COORD_JSON_BYTES {
        return CorruptLivenessHints::default();
    }
    let Ok(serde_json::Value::Object(map)) = serde_json::from_slice::<serde_json::Value>(bytes)
    else {
        return CorruptLivenessHints::default();
    };
    let incarnation = map
        .get("incarnation")
        .and_then(serde_json::Value::as_u64)
        .into_iter()
        .chain(map.get("node_epoch").and_then(serde_json::Value::as_u64))
        .max();
    let renewed_at_ms = map.get("renewed_at_ms").and_then(serde_json::Value::as_u64);
    CorruptLivenessHints {
        incarnation,
        retired_through: map
            .get("retired_through")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0),
        renewed_at_ms,
    }
}

/// Prefix listing all node liveness records (`cluster/nodes`).
pub(crate) fn liveness_prefix() -> Result<ObjectPath, CoordError> {
    parse_coord_path("cluster/nodes".to_owned())
}

/// Node heartbeat record stored at `cluster/nodes/{node_id}`.
///
/// `heartbeat_seq` and `renewed_at_ms` strictly increment on every renewal so every conditional
/// CAS write produces distinct bytes and a fresh [`VersionToken`] (`OS3`). Unknown JSON fields
/// are ignored on deserialize for rolling-upgrade forward compatibility.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LivenessRecord {
    pub node_id: String,
    pub zone: String,
    pub advertise_addr: String,
    #[serde(alias = "node_epoch")]
    pub incarnation: u64,
    pub heartbeat_seq: u64,
    /// Per-attempt deterministic nonce to disambiguate `StoreError::Indeterminate` writes.
    pub write_nonce: u64,
    /// Informational wall-clock timestamp only (never used for expiry decisions).
    pub wall_us: u64,
    /// Monotonic millisecond renewal timestamp (`max(prev + 1, wall_ms)`).
    #[serde(default)]
    pub renewed_at_ms: u64,
    /// Node storage & tier-profile capabilities for placement decisions.
    #[serde(default)]
    pub capabilities: NodeCapabilities,
    /// Degraded RF-1 partitions owned by this node (capped at [`MAX_OWNED_LIST_LEN`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub degraded_owned: Vec<String>,
    #[serde(default)]
    pub degraded_owned_truncated: bool,
    /// `object` / `memory-object` partitions owned by this node (capped at [`MAX_OWNED_LIST_LEN`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub oblog_owned: Vec<String>,
    #[serde(default)]
    pub oblog_owned_truncated: bool,
    /// Remote `memory-object` partitions this node currently warm-follows via `Follow` (`O2`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warm_following: Vec<String>,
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
        rec.validate().map_err(map_decode_validation_err)?;
        Ok(rec)
    }

    /// Validates identifier, endpoint address, capabilities, owned-list bounds, and sequence invariants.
    pub fn validate(&self) -> Result<(), CoordError> {
        validate_segment_id(&self.node_id)?;
        validate_segment_id(&self.zone)?;
        validate_advertise_addr(&self.advertise_addr)?;
        if self.heartbeat_seq == 0 {
            return Err(CoordError::Codec(
                "liveness heartbeat_seq must be >= 1".to_owned(),
            ));
        }
        self.capabilities.validate()?;
        if self.degraded_owned.len() > MAX_OWNED_LIST_LEN {
            return Err(CoordError::Codec(format!(
                "degraded_owned exceeds bound {MAX_OWNED_LIST_LEN}"
            )));
        }
        if self.oblog_owned.len() > MAX_OWNED_LIST_LEN {
            return Err(CoordError::Codec(format!(
                "oblog_owned exceeds bound {MAX_OWNED_LIST_LEN}"
            )));
        }
        if self.warm_following.len() > MAX_WARM_FOLLOWING_LEN {
            return Err(CoordError::Codec(format!(
                "warm_following exceeds bound {MAX_WARM_FOLLOWING_LEN}"
            )));
        }
        for pid in self
            .degraded_owned
            .iter()
            .chain(&self.oblog_owned)
            .chain(&self.warm_following)
        {
            validate_segment_id(pid)?;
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
    last_renewed_at_ms: u64,
    capabilities: NodeCapabilities,
    degraded_owned: Vec<String>,
    degraded_owned_truncated: bool,
    oblog_owned: Vec<String>,
    oblog_owned_truncated: bool,
    warm_following: Vec<String>,
    last_token: Option<VersionToken>,
    retired_through: u64,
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
            last_renewed_at_ms: 0,
            capabilities: NodeCapabilities::default(),
            degraded_owned: Vec::new(),
            degraded_owned_truncated: false,
            oblog_owned: Vec::new(),
            oblog_owned_truncated: false,
            warm_following: Vec::new(),
            last_token: None,
            retired_through: 0,
        })
    }

    /// Updates advertised node capabilities included in subsequent liveness renewals.
    pub fn set_capabilities(&mut self, capabilities: NodeCapabilities) -> Result<(), CoordError> {
        capabilities.validate()?;
        self.capabilities = capabilities;
        Ok(())
    }

    /// Marks or clears this node's draining state for subsequent liveness renewals.
    pub const fn set_draining(&mut self, draining: bool) {
        self.capabilities.draining = draining;
    }

    /// Returns whether this renewer is currently configured to advertise `draining = true`.
    #[must_use]
    pub const fn is_draining(&self) -> bool {
        self.capabilities.draining
    }

    /// Updates the capped list of degraded RF-1 partitions owned by this node (`true` if changed).
    pub fn set_degraded_owned(&mut self, ids: impl IntoIterator<Item = String>) -> bool {
        let (list, truncated) = cap_owned_partition_list(ids);
        let changed = self.degraded_owned != list || self.degraded_owned_truncated != truncated;
        self.degraded_owned = list;
        self.degraded_owned_truncated = truncated;
        changed
    }

    /// Updates the capped list of `object`/`memory-object` partitions owned by this node.
    pub fn set_oblog_owned(&mut self, ids: impl IntoIterator<Item = String>) {
        let (list, truncated) = cap_owned_partition_list(ids);
        self.oblog_owned = list;
        self.oblog_owned_truncated = truncated;
    }

    /// Updates the capped list of remote `memory-object` partitions warm-followed (`true` if changed).
    pub fn set_warm_following(&mut self, ids: impl IntoIterator<Item = String>) -> bool {
        let mut sorted: Vec<String> = ids.into_iter().collect();
        sorted.sort();
        sorted.dedup();
        sorted.truncate(MAX_WARM_FOLLOWING_LEN);
        let changed = self.warm_following != sorted;
        self.warm_following = sorted;
        changed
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
        if self.heartbeat_seq == 0 {
            crate::sst::manifest::boot_fence::fence_older_boots(
                store,
                &self.node_id,
                self.incarnation,
            )
            .await?;
        }
        let wall_us = env.clock().wall().0;

        for attempt in 0..2_u8 {
            let next_seq = self
                .heartbeat_seq
                .checked_add(1)
                .ok_or_else(|| CoordError::Codec("heartbeat_seq overflow".to_owned()))?;
            let write_nonce = env.with_rng(RngCore::next_u64);
            let renewed_at_ms = monotonic_timestamp_ms(self.last_renewed_at_ms, wall_us);
            let record = LivenessRecord {
                node_id: self.node_id.clone(),
                zone: self.zone.clone(),
                advertise_addr: self.advertise_addr.clone(),
                incarnation: self.incarnation,
                heartbeat_seq: next_seq,
                write_nonce,
                wall_us,
                renewed_at_ms,
                capabilities: self.capabilities.clone(),
                degraded_owned: self.degraded_owned.clone(),
                degraded_owned_truncated: self.degraded_owned_truncated,
                oblog_owned: self.oblog_owned.clone(),
                oblog_owned_truncated: self.oblog_owned_truncated,
                warm_following: self.warm_following.clone(),
            };
            let mut state = LivenessState::Heartbeat(Box::new(Heartbeat {
                record,
                retired_through: NonZeroU64::new(self.retired_through),
                fence_cancellations: None,
            }));
            let mode = match &self.last_token {
                Some(tok) => PutMode::Update(tok.clone()),
                None => PutMode::Create,
            };

            match store.put(&path, state.encode()?, mode).await {
                Ok(stored) => {
                    self.heartbeat_seq = next_seq;
                    self.last_renewed_at_ms = renewed_at_ms;
                    self.last_token = Some(stored.token.clone());
                    return Ok(stored.token);
                }
                Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) if attempt == 0 => {
                    self.sync_from_store(store, &path).await?;
                }
                Err(StoreError::Indeterminate(msg)) => {
                    return self.resolve_indeterminate(store, &path, &state, msg).await;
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
            Ok(obj) => match LivenessState::decode(&self.node_id, &obj.bytes) {
                Ok(existing) => self.adopt_state(&existing, obj.token),
                Err(CoordError::Codec(_)) if self.heartbeat_seq == 0 => {
                    self.recover_corrupt_boot_object(&obj.bytes, obj.token)
                }
                Err(err) => Err(err),
            },
            Err(StoreError::NotFound(_)) => {
                self.last_token = None;
                Ok(())
            }
            Err(err) => Err(CoordError::Store(err)),
        }
    }

    fn recover_corrupt_boot_object(
        &mut self,
        bytes: &[u8],
        token: VersionToken,
    ) -> Result<(), CoordError> {
        let hints = inspect_corrupt_liveness_hints(bytes);
        if hints.retired_through != 0 && self.incarnation <= hints.retired_through {
            return Err(self.superseded_error());
        }
        if let Some(existing_incarnation) = hints.incarnation
            && existing_incarnation > self.incarnation
        {
            return Err(CoordError::InvalidTransition(format!(
                "liveness incarnation {} for {:?} superseded by incarnation {}",
                self.incarnation, self.node_id, existing_incarnation
            )));
        }
        if let Some(renewed_at_ms) = hints.renewed_at_ms {
            self.last_renewed_at_ms = self.last_renewed_at_ms.max(renewed_at_ms);
        }
        self.last_token = Some(token);
        self.retired_through = self.retired_through.max(hints.retired_through);
        Ok(())
    }

    async fn resolve_indeterminate<S: ObjectStore>(
        &mut self,
        store: &S,
        path: &ObjectPath,
        attempted: &LivenessState,
        msg: String,
    ) -> Result<VersionToken, CoordError> {
        let obj = store
            .get(path, Some(coord_read_range()))
            .await
            .map_err(|_| CoordError::AmbiguousWrite(msg.clone()))?;
        let current = LivenessState::decode(&self.node_id, &obj.bytes)?;
        self.adopt_state(&current, obj.token.clone())?;
        if current.heartbeat() == attempted.heartbeat() {
            return Ok(obj.token);
        }
        Err(CoordError::AmbiguousWrite(msg))
    }

    fn adopt_state(
        &mut self,
        state: &LivenessState,
        token: VersionToken,
    ) -> Result<(), CoordError> {
        if state.supersedes(self.incarnation) {
            return Err(self.superseded_error());
        }
        if let Some(heartbeat) = state.heartbeat() {
            let record = &heartbeat.record;
            if record.incarnation == self.incarnation {
                self.heartbeat_seq = self.heartbeat_seq.max(record.heartbeat_seq);
            }
            self.last_renewed_at_ms = self.last_renewed_at_ms.max(record.renewed_at_ms);
        }
        self.retired_through = self.retired_through.max(state.retired_through());
        self.last_token = Some(token);
        Ok(())
    }

    fn superseded_error(&self) -> CoordError {
        CoordError::InvalidTransition(format!(
            "liveness incarnation {} for {:?} has been superseded",
            self.incarnation, self.node_id
        ))
    }
}
