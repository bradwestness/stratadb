//! 3rd-region [`ObjectStore`] CAS witness-lease engine for split-brain-free automated DR failover.
//!
//! Safety invariant (zero split-brain):
//! - The active primary tracks a local monotonic deadline computed **before** submitting each
//!   witness lease CAS (`attempt_mono + ttl - safety_margin`). If renewal fails or stalls past
//!   that deadline, the primary immediately trips its local write fence (`REGION_FROZEN`) strictly
//!   *before* `expires_at_us + takeover_grace_us` elapses.
//! - Standby regions may only claim `dr/lease.json` via strict `PutMode::Update(token)` CAS after
//!   `now_wall_us > lease.expires_at_us + takeover_grace_us`. If multiple standbys race, at most
//!   one wins the CAS and proceeds to [`promote_region`].

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::{
    Clock, MonoTime, ObjectPath, ObjectStore, PutMode, StoreError, VersionToken,
};

use crate::coord::error::validate_segment_id;
use crate::ops::AuditActor;

use super::DrError;
use super::orchestrator::{PromoteRegionReport, PromoteRegionRequest, promote_region};
use super::orchestrator_io::validate_non_empty;
use super::state::{RegionState, load_region_dr_state};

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_region_endpoint: Option<String>,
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

    /// Returns remaining safe write microseconds before local fencing trips (`0` when unfenced/expired).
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
    ///
    /// Captures `clock.now()` **before** network I/O so any in-flight stall reduces the local
    /// write window instead of risking overlap with a standby takeover.
    pub async fn acquire_or_renew<S: ObjectStore, C: Clock>(
        &mut self,
        witness_store: &S,
        clock: &C,
        current_generation: NonZeroU64,
    ) -> Result<WitnessRenewOutcome, DrError> {
        let attempt_mono = clock.now();
        let existing = load_witness_lease(witness_store).await?;
        let now_wall_us = clock.wall().0;

        let (next_lease, mode) = match existing {
            None => (
                WitnessLease {
                    active_region_id: self.cfg.region_id.clone(),
                    generation: current_generation.get(),
                    holder_node_id: self.cfg.holder_node_id.clone(),
                    lease_epoch: 1,
                    renewed_at_us: now_wall_us,
                    expires_at_us: now_wall_us.saturating_add(self.cfg.ttl_us),
                    active_region_endpoint: self.cfg.active_region_endpoint.clone(),
                },
                PutMode::Create,
            ),
            Some((prev, tok)) => {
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
                    renewed_at_us: now_wall_us,
                    expires_at_us: now_wall_us.saturating_add(self.cfg.ttl_us),
                    active_region_endpoint: self.cfg.active_region_endpoint.clone(),
                };
                (next, PutMode::Update(tok))
            }
        };

        let path = witness_lease_path()?;
        let body = encode_witness_lease(&next_lease)?;
        match witness_store.put(&path, body, mode).await {
            Ok(_) => {
                self.held = true;
                self.generation = next_lease.generation;
                self.lease_epoch = next_lease.lease_epoch;
                self.local_fence_deadline_ns =
                    attempt_mono.0.saturating_add(self.cfg.usable_window_ns());
                Ok(WitnessRenewOutcome::Acquired(next_lease))
            }
            Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => {
                Ok(WitnessRenewOutcome::Contended)
            }
            Err(err) => Err(DrError::Store(err)),
        }
    }
}

/// Request parameters for standby automated witness takeover (`try_takeover_expired_witness_lease`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WitnessTakeoverRequest {
    pub standby_region_id: String,
    pub target_owner_node_id: String,
    pub new_replicas: BTreeSet<String>,
    pub active_region_endpoint: Option<String>,
    pub ttl_us: u64,
    pub takeover_grace_us: u64,
    pub reason: String,
}

/// Outcome of a standby checking and attempting CAS takeover of an expired witness lease.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WitnessTakeoverOutcome {
    /// No witness lease exists yet on the 3rd-region witness store.
    NoLeasePresent,
    /// Current primary's lease has not yet expired past `takeover_grace_us`.
    LeaseStillValid {
        active_region_id: String,
        generation: u64,
        remaining_us: u64,
    },
    /// This standby region already owns the active witness lease.
    AlreadyOwner(WitnessLease),
    /// Another standby won the CAS takeover race or the primary renewed just in time.
    LostRace,
    /// This standby won the exclusive CAS lease for `generation + 1` and promoted its bucket!
    Promoted {
        lease: WitnessLease,
        promotion: PromoteRegionReport,
    },
}

/// Checks `dr/lease.json` on `witness_store`; if the active primary's lease has expired past
/// `req.takeover_grace_us`, atomically CAS-claims `dr/lease.json` for `generation + 1` and
/// invokes [`promote_region`] on `standby_store`.
pub async fn try_takeover_expired_witness_lease<W: ObjectStore, S: ObjectStore, C: Clock>(
    witness_store: &W,
    standby_store: &S,
    clock: &C,
    req: &WitnessTakeoverRequest,
    actor: AuditActor,
) -> Result<WitnessTakeoverOutcome, DrError> {
    validate_takeover_request(req)?;
    let Some((prev, tok)) = load_witness_lease(witness_store).await? else {
        return Ok(WitnessTakeoverOutcome::NoLeasePresent);
    };
    if prev.active_region_id == req.standby_region_id {
        return resume_owned_witness_promotion(standby_store, clock, req, prev, actor).await;
    }
    let now_wall_us = clock.wall().0;
    let expiry_cut_us = prev.expires_at_us.saturating_add(req.takeover_grace_us);
    if now_wall_us <= expiry_cut_us {
        return Ok(WitnessTakeoverOutcome::LeaseStillValid {
            active_region_id: prev.active_region_id,
            generation: prev.generation,
            remaining_us: expiry_cut_us.saturating_sub(now_wall_us),
        });
    }

    let prev_gen = NonZeroU64::new(prev.generation)
        .ok_or_else(|| DrError::InvalidOrchestration("witness lease generation is 0".to_owned()))?;
    let next_lease = build_takeover_lease(&prev, req, now_wall_us);
    if !cas_claim_witness_lease(witness_store, tok, &next_lease).await? {
        return Ok(WitnessTakeoverOutcome::LostRace);
    }

    let promotion = run_witness_promotion(standby_store, clock, req, prev_gen, actor).await?;
    Ok(WitnessTakeoverOutcome::Promoted {
        lease: next_lease,
        promotion,
    })
}

fn validate_takeover_request(req: &WitnessTakeoverRequest) -> Result<(), DrError> {
    validate_non_empty("standby_region_id", &req.standby_region_id)?;
    validate_segment_id(&req.target_owner_node_id)?;
    validate_non_empty("reason", &req.reason)?;
    if req.ttl_us == 0 {
        return Err(DrError::InvalidOrchestration(
            "witness ttl_us must be > 0".to_owned(),
        ));
    }
    Ok(())
}

async fn resume_owned_witness_promotion<S: ObjectStore, C: Clock>(
    standby_store: &S,
    clock: &C,
    req: &WitnessTakeoverRequest,
    prev: WitnessLease,
    actor: AuditActor,
) -> Result<WitnessTakeoverOutcome, DrError> {
    let already_promoted = matches!(
        load_region_dr_state(standby_store).await?,
        Some((st, _)) if st.role == RegionState::Active && st.generation >= prev.generation
    );
    if already_promoted || prev.generation <= 1 {
        return Ok(WitnessTakeoverOutcome::AlreadyOwner(prev));
    }
    let prev_gen = NonZeroU64::new(prev.generation - 1).unwrap_or(NonZeroU64::MIN);
    let promotion = run_witness_promotion(standby_store, clock, req, prev_gen, actor).await?;
    Ok(WitnessTakeoverOutcome::Promoted {
        lease: prev,
        promotion,
    })
}

fn build_takeover_lease(
    prev: &WitnessLease,
    req: &WitnessTakeoverRequest,
    now_wall_us: u64,
) -> WitnessLease {
    WitnessLease {
        active_region_id: req.standby_region_id.clone(),
        generation: prev.generation.saturating_add(1),
        holder_node_id: req.target_owner_node_id.clone(),
        lease_epoch: prev.lease_epoch.saturating_add(1),
        renewed_at_us: now_wall_us,
        expires_at_us: now_wall_us.saturating_add(req.ttl_us),
        active_region_endpoint: req.active_region_endpoint.clone(),
    }
}

async fn cas_claim_witness_lease<W: ObjectStore>(
    witness_store: &W,
    tok: VersionToken,
    next_lease: &WitnessLease,
) -> Result<bool, DrError> {
    let path = witness_lease_path()?;
    let body = encode_witness_lease(next_lease)?;
    match witness_store.put(&path, body, PutMode::Update(tok)).await {
        Ok(_) => Ok(true),
        Err(StoreError::Precondition(_) | StoreError::AlreadyExists(_)) => Ok(false),
        Err(err) => Err(DrError::Store(err)),
    }
}

async fn run_witness_promotion<S: ObjectStore, C: Clock>(
    standby_store: &S,
    clock: &C,
    req: &WitnessTakeoverRequest,
    prev_gen: NonZeroU64,
    actor: AuditActor,
) -> Result<PromoteRegionReport, DrError> {
    let mut replicas = req.new_replicas.clone();
    replicas.insert(req.target_owner_node_id.clone());
    promote_region(
        standby_store,
        &PromoteRegionRequest {
            region_id: req.standby_region_id.clone(),
            current_generation: prev_gen,
            target_owner_node_id: req.target_owner_node_id.clone(),
            new_replicas: replicas,
            active_region_endpoint: req.active_region_endpoint.clone(),
            reason: req.reason.clone(),
            dry_run: false,
        },
        clock,
        actor,
    )
    .await
}

/// Loads `dr/lease.json` and its CAS [`VersionToken`] from `witness_store`.
pub async fn load_witness_lease<S: ObjectStore>(
    witness_store: &S,
) -> Result<Option<(WitnessLease, VersionToken)>, DrError> {
    let path = witness_lease_path()?;
    let obj = match witness_store.get(&path, None).await {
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
    Ok(Some((lease, obj.token)))
}

fn witness_lease_path() -> Result<ObjectPath, DrError> {
    ObjectPath::parse(DR_WITNESS_LEASE_PATH).map_err(|e| DrError::InvalidPath(e.to_string()))
}

fn encode_witness_lease(lease: &WitnessLease) -> Result<Bytes, DrError> {
    serde_json::to_vec(lease)
        .map(Bytes::from)
        .map_err(|e| DrError::InvalidOrchestration(format!("encode {DR_WITNESS_LEASE_PATH}: {e}")))
}
