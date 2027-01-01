//! 3rd-region [`ObjectStore`] CAS witness-lease engine for split-brain-free automated DR failover.
//!
//! Safety invariant (zero split-brain):
//! - The active primary tracks a local monotonic deadline computed **before** submitting each
//!   witness lease CAS (`attempt_mono + ttl - safety_margin`). If renewal fails or stalls past
//!   that deadline, the primary immediately trips its local write fence (`REGION_FROZEN`).
//! - Standby regions use [`WitnessStandbyObserver`] (`witness_takeover.rs`) enforcing a pure
//!   local monotonic dwell window (`ttl_us + takeover_grace_us` since first sighting).

use std::num::NonZeroU64;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::{
    Clock, MonoTime, ObjectPath, ObjectStore, PutMode, StoreError, VersionToken, WallTime,
};

use crate::coord::error::validate_segment_id;

use super::DrError;
use super::orchestrator_io::validate_non_empty;

pub use super::witness_takeover::{
    WitnessStandbyObserver, WitnessTakeoverOutcome, WitnessTakeoverRequest,
    try_takeover_expired_witness_lease,
};

/// Canonical object-store path storing the cluster's 3rd-region DR witness lease.
pub const DR_WITNESS_LEASE_PATH: &str = "dr/lease.json";

const MAX_WITNESS_LEASE_BYTES: usize = 64 * 1024;

/// Durable 3rd-region witness lease persisted at `dr/lease.json` via CAS.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WitnessLease {
    pub active_region_id: String,
    pub generation: u64,
    pub holder_node_id: String,
    pub lease_epoch: u64,
    pub renewed_at_us: u64,
    pub expires_at_us: u64,
    #[serde(default)]
    pub ttl_us: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_region_endpoint: Option<String>,
}

impl WitnessLease {
    /// Effective lease TTL in microseconds (falls back to `expires_at_us - renewed_at_us` for
    /// legacy leases that did not stamp `ttl_us`).
    #[must_use]
    pub const fn effective_ttl_us(&self) -> u64 {
        if self.ttl_us > 0 {
            self.ttl_us
        } else {
            self.expires_at_us.saturating_sub(self.renewed_at_us)
        }
    }
}

/// Witness lease snapshot including its CAS [`VersionToken`] and optional witness `server_time`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WitnessLeaseSnapshot {
    pub lease: WitnessLease,
    pub token: VersionToken,
    pub server_time: Option<WallTime>,
}

/// Configuration for an active region's [`WitnessLeaseGuard`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WitnessLeaseConfig {
    pub region_id: String,
    pub holder_node_id: String,
    pub ttl_us: u64,
    pub safety_margin_us: u64,
    pub active_region_endpoint: Option<String>,
}

impl WitnessLeaseConfig {
    /// Validates non-empty identifiers and ensures `safety_margin_us < ttl_us`.
    pub fn validate(&self) -> Result<(), DrError> {
        validate_non_empty("region_id", &self.region_id)?;
        validate_segment_id(&self.holder_node_id)?;
        if self.ttl_us == 0 {
            return Err(DrError::InvalidOrchestration(
                "witness ttl_us must be > 0".to_owned(),
            ));
        }
        if self.safety_margin_us >= self.ttl_us {
            return Err(DrError::InvalidOrchestration(
                "witness safety_margin_us must be < ttl_us".to_owned(),
            ));
        }
        Ok(())
    }

    /// Safe local write window in nanoseconds (`(ttl_us - safety_margin_us) * 1_000`).
    #[must_use]
    pub const fn usable_window_ns(&self) -> u64 {
        self.ttl_us
            .saturating_sub(self.safety_margin_us)
            .saturating_mul(1_000)
    }
}

/// Outcome of an active region attempting to acquire or renew `dr/lease.json`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WitnessRenewOutcome {
    /// Lease acquired or renewed; local write fencing deadline was extended.
    Acquired(WitnessLease),
    /// Another region or higher generation already owns the witness lease; primary must fence!
    Superseded(WitnessLease),
    /// Concurrent CAS contention; primary did not extend its deadline and must retry or fence.
    Contended,
}

/// Local monotonic witness-lease guard held by an active primary node.
#[derive(Clone, Debug)]
pub struct WitnessLeaseGuard {
    cfg: WitnessLeaseConfig,
    held: bool,
    generation: u64,
    lease_epoch: u64,
    local_fence_deadline_ns: u64,
}

impl WitnessLeaseGuard {
    /// Creates an initially unheld guard; writes remain fenced until the first confirmed lease CAS.
    pub fn new(cfg: WitnessLeaseConfig) -> Result<Self, DrError> {
        cfg.validate()?;
        Ok(Self {
            cfg,
            held: false,
            generation: 0,
            lease_epoch: 0,
            local_fence_deadline_ns: 0,
        })
    }

    /// Returns `true` strictly while the local monotonic clock has not reached the pre-expiry fence.
    #[must_use]
    pub const fn is_write_safe(&self, now: MonoTime) -> bool {
        self.held && now.0 < self.local_fence_deadline_ns
    }

    /// Returns remaining safe write microseconds before local fencing trips (`0` when fenced).
    #[must_use]
    pub const fn remaining_us(&self, now: MonoTime) -> u64 {
        if !self.held {
            return 0;
        }
        self.local_fence_deadline_ns.saturating_sub(now.0) / 1_000
    }

    /// Returns the last confirmed witness lease epoch (`0` before first acquisition).
    #[must_use]
    pub const fn lease_epoch(&self) -> u64 {
        self.lease_epoch
    }

    /// Forces the local guard into fenced state immediately.
    pub const fn revoke_local(&mut self) {
        self.held = false;
        self.local_fence_deadline_ns = 0;
    }

    /// Attempts to acquire (if absent) or renew `dr/lease.json` via CAS on `witness_store`.
    pub async fn acquire_or_renew<S: ObjectStore, C: Clock>(
        &mut self,
        witness_store: &S,
        clock: &C,
        current_generation: NonZeroU64,
    ) -> Result<WitnessRenewOutcome, DrError> {
        let attempt_mono = clock.now();
        let existing = load_witness_lease_snapshot(witness_store).await?;
        let now_us = clock.wall().0;

        let (next_lease, mode) = match existing {
            None => (
                WitnessLease {
                    active_region_id: self.cfg.region_id.clone(),
                    generation: current_generation.get(),
                    holder_node_id: self.cfg.holder_node_id.clone(),
                    lease_epoch: 1,
                    renewed_at_us: now_us,
                    expires_at_us: now_us.saturating_add(self.cfg.ttl_us),
                    ttl_us: self.cfg.ttl_us,
                    active_region_endpoint: self.cfg.active_region_endpoint.clone(),
                },
                PutMode::Create,
            ),
            Some(snap) => {
                let prev = snap.lease;
                let same_owner = prev.active_region_id == self.cfg.region_id
                    && prev.generation == current_generation.get();
                if !same_owner {
                    self.revoke_local();
                    return Ok(WitnessRenewOutcome::Superseded(prev));
                }
                let next = WitnessLease {
                    active_region_id: self.cfg.region_id.clone(),
                    generation: current_generation.get(),
                    holder_node_id: self.cfg.holder_node_id.clone(),
                    lease_epoch: prev.lease_epoch.saturating_add(1),
                    renewed_at_us: now_us,
                    expires_at_us: now_us.saturating_add(self.cfg.ttl_us),
                    ttl_us: self.cfg.ttl_us,
                    active_region_endpoint: self.cfg.active_region_endpoint.clone(),
                };
                (next, PutMode::Update(snap.token))
            }
        };

        let path = witness_lease_path()?;
        let body = encode_witness_lease(&next_lease)?;
        match witness_store.put(&path, body, mode).await {
            Ok(_) => {
                self.record_acquired(&next_lease, attempt_mono);
                Ok(WitnessRenewOutcome::Acquired(next_lease))
            }
            Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => {
                Ok(WitnessRenewOutcome::Contended)
            }
            Err(err @ StoreError::Indeterminate(_)) => {
                if let Some(after) = load_witness_lease_snapshot_for_readback(witness_store).await?
                    && after.lease == next_lease
                {
                    self.record_acquired(&next_lease, attempt_mono);
                    return Ok(WitnessRenewOutcome::Acquired(next_lease));
                }
                Err(DrError::Store(err))
            }
            Err(err) => Err(DrError::Store(err)),
        }
    }

    const fn record_acquired(&mut self, lease: &WitnessLease, attempt_mono: MonoTime) {
        self.held = true;
        self.generation = lease.generation;
        self.lease_epoch = lease.lease_epoch;
        self.local_fence_deadline_ns = attempt_mono.0.saturating_add(self.cfg.usable_window_ns());
    }
}

/// Loads `dr/lease.json` and its CAS [`VersionToken`] from `witness_store` using a bounded read.
pub async fn load_witness_lease<S: ObjectStore>(
    witness_store: &S,
) -> Result<Option<(WitnessLease, VersionToken)>, DrError> {
    Ok(load_witness_lease_snapshot(witness_store)
        .await?
        .map(|s| (s.lease, s.token)))
}

/// Loads `dr/lease.json`, its [`VersionToken`], and the witness store's optional `server_time`.
pub async fn load_witness_lease_snapshot<S: ObjectStore>(
    witness_store: &S,
) -> Result<Option<WitnessLeaseSnapshot>, DrError> {
    load_witness_lease_inner(witness_store, false).await
}

pub(super) async fn load_witness_lease_snapshot_for_readback<S: ObjectStore>(
    witness_store: &S,
) -> Result<Option<WitnessLeaseSnapshot>, DrError> {
    load_witness_lease_inner(witness_store, true).await
}

async fn load_witness_lease_inner<S: ObjectStore>(
    witness_store: &S,
    for_readback: bool,
) -> Result<Option<WitnessLeaseSnapshot>, DrError> {
    let path = witness_lease_path()?;
    let range = Some(0..MAX_WITNESS_LEASE_BYTES as u64 + 1);
    let res = if for_readback {
        witness_store.get_for_readback(&path, range).await
    } else {
        witness_store.get(&path, range).await
    };
    let obj = match res {
        Ok(obj) => obj,
        Err(StoreError::NotFound(_)) => return Ok(None),
        Err(err) => return Err(DrError::Store(err)),
    };
    if obj.bytes.len() > MAX_WITNESS_LEASE_BYTES {
        return Err(DrError::InvalidOrchestration(format!(
            "{DR_WITNESS_LEASE_PATH} exceeds {MAX_WITNESS_LEASE_BYTES} bytes"
        )));
    }
    let lease: WitnessLease = serde_json::from_slice(&obj.bytes).map_err(|e| {
        DrError::InvalidOrchestration(format!("decode {DR_WITNESS_LEASE_PATH}: {e}"))
    })?;
    Ok(Some(WitnessLeaseSnapshot {
        lease,
        token: obj.token,
        server_time: obj.server_time,
    }))
}

pub(super) fn witness_lease_path() -> Result<ObjectPath, DrError> {
    ObjectPath::parse(DR_WITNESS_LEASE_PATH).map_err(|e| DrError::InvalidPath(e.to_string()))
}

pub(super) fn encode_witness_lease(lease: &WitnessLease) -> Result<Bytes, DrError> {
    serde_json::to_vec(lease)
        .map(Bytes::from)
        .map_err(|e| DrError::InvalidOrchestration(format!("encode {DR_WITNESS_LEASE_PATH}: {e}")))
}
