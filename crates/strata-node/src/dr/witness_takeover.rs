//! Standby 3rd-region witness takeover engine (`WitnessStandbyObserver` and
//! `try_takeover_expired_witness_lease`) with monotonic cross-region skew immunity.

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use strata_substrate::{Clock, MonoTime, ObjectStore, PutMode, StoreError, VersionToken};

use crate::coord::error::validate_segment_id;
use crate::ops::AuditActor;

use super::DrError;
use super::orchestrator::{PromoteRegionReport, PromoteRegionRequest, promote_region};
use super::orchestrator_io::validate_non_empty;
use super::state::{RegionState, load_region_dr_state};
use super::witness::{
    WitnessLease, WitnessLeaseSnapshot, encode_witness_lease, load_witness_lease_snapshot,
    load_witness_lease_snapshot_for_readback, witness_lease_path,
};

/// Request parameters for standby automated witness takeover.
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
    NoLeasePresent,
    LeaseStillValid {
        active_region_id: String,
        generation: u64,
        remaining_us: u64,
    },
    AlreadyOwner(WitnessLease),
    LostRace,
    Promoted {
        lease: WitnessLease,
        promotion: PromoteRegionReport,
    },
}

/// Monotonic standby witness observer immune to arbitrary cross-region wall-clock skew.
///
/// Tracks the first local [`MonoTime`] at which the standby observed a given unchanged
/// `(active_region_id, generation, lease_epoch, token)` and refuses takeover until the lease
/// has remained unchanged for at least `effective_ttl_us + takeover_grace_us` on the standby's
/// own monotonic clock (falling back to `fallback_ttl_us` if a legacy lease reports `0` TTL).
#[derive(Clone, Debug, Default)]
pub struct WitnessStandbyObserver {
    observed_key: Option<(String, u64, u64, VersionToken)>,
    first_seen_mono: Option<MonoTime>,
}

impl WitnessStandbyObserver {
    /// Creates a fresh standby witness observer.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            observed_key: None,
            first_seen_mono: None,
        }
    }

    /// Observes `snap` at local monotonic time `now_mono` and returns remaining monotonic wait
    /// microseconds before the lease can be considered expired (`0` when dwell has elapsed).
    pub fn observe_remaining_us(
        &mut self,
        snap: &WitnessLeaseSnapshot,
        fallback_ttl_us: u64,
        takeover_grace_us: u64,
        now_mono: MonoTime,
    ) -> u64 {
        let key = (
            snap.lease.active_region_id.clone(),
            snap.lease.generation,
            snap.lease.lease_epoch,
            snap.token.clone(),
        );
        if self.observed_key.as_ref() != Some(&key) {
            self.observed_key = Some(key);
            self.first_seen_mono = Some(now_mono);
        }
        let first = self.first_seen_mono.unwrap_or(now_mono);
        let elapsed_us = now_mono.0.saturating_sub(first.0) / 1_000;
        let ttl_us = match snap.lease.effective_ttl_us() {
            0 => fallback_ttl_us,
            v => v,
        };
        let required_us = ttl_us.saturating_add(takeover_grace_us);
        required_us.saturating_sub(elapsed_us)
    }

    /// Skew-proof standby takeover check using purely local monotonic dwell observation
    /// (`ttl_us + takeover_grace_us` unchanged since first sighting of `(lease_epoch, token)`)
    /// followed by atomic CAS claim and standby promotion.
    ///
    /// Immune to arbitrary cross-region wall-clock skew and never depends on object-store
    /// `last_modified` timestamps advancing between reads.
    pub async fn try_takeover<W: ObjectStore, S: ObjectStore, C: Clock>(
        &mut self,
        witness_store: &W,
        standby_store: &S,
        clock: &C,
        req: &WitnessTakeoverRequest,
        actor: AuditActor,
    ) -> Result<WitnessTakeoverOutcome, DrError> {
        validate_takeover_request(req)?;
        let Some(snap) = load_witness_lease_snapshot(witness_store).await? else {
            self.observed_key = None;
            self.first_seen_mono = None;
            return Ok(WitnessTakeoverOutcome::NoLeasePresent);
        };
        if snap.lease.active_region_id == req.standby_region_id {
            return resume_owned_witness_promotion(standby_store, clock, req, snap.lease, actor)
                .await;
        }
        let remaining_us =
            self.observe_remaining_us(&snap, req.ttl_us, req.takeover_grace_us, clock.now());
        if remaining_us > 0 {
            return Ok(WitnessTakeoverOutcome::LeaseStillValid {
                active_region_id: snap.lease.active_region_id,
                generation: snap.lease.generation,
                remaining_us,
            });
        }
        let now_us = clock.wall().0;
        claim_and_promote(
            witness_store,
            standby_store,
            clock,
            req,
            snap,
            now_us,
            actor,
        )
        .await
    }
}

/// One-shot standby witness takeover check evaluating `clock.wall()` against
/// `expires_at_us + takeover_grace_us` with bounded reads and `StoreError::Indeterminate`
/// readback recovery.
///
/// Long-running standby controllers should use [`WitnessStandbyObserver::try_takeover`] for
/// complete cross-region wall-clock skew immunity.
pub async fn try_takeover_expired_witness_lease<W: ObjectStore, S: ObjectStore, C: Clock>(
    witness_store: &W,
    standby_store: &S,
    clock: &C,
    req: &WitnessTakeoverRequest,
    actor: AuditActor,
) -> Result<WitnessTakeoverOutcome, DrError> {
    validate_takeover_request(req)?;
    let Some(snap) = load_witness_lease_snapshot(witness_store).await? else {
        return Ok(WitnessTakeoverOutcome::NoLeasePresent);
    };
    if snap.lease.active_region_id == req.standby_region_id {
        return resume_owned_witness_promotion(standby_store, clock, req, snap.lease, actor).await;
    }
    let now_us = clock.wall().0;
    let expiry_cut_us = snap
        .lease
        .expires_at_us
        .saturating_add(req.takeover_grace_us);
    if now_us <= expiry_cut_us {
        return Ok(WitnessTakeoverOutcome::LeaseStillValid {
            active_region_id: snap.lease.active_region_id,
            generation: snap.lease.generation,
            remaining_us: expiry_cut_us.saturating_sub(now_us),
        });
    }
    claim_and_promote(
        witness_store,
        standby_store,
        clock,
        req,
        snap,
        now_us,
        actor,
    )
    .await
}

async fn claim_and_promote<W: ObjectStore, S: ObjectStore, C: Clock>(
    witness_store: &W,
    standby_store: &S,
    clock: &C,
    req: &WitnessTakeoverRequest,
    snap: WitnessLeaseSnapshot,
    now_us: u64,
    actor: AuditActor,
) -> Result<WitnessTakeoverOutcome, DrError> {
    let prev_gen = NonZeroU64::new(snap.lease.generation)
        .ok_or_else(|| DrError::InvalidOrchestration("witness lease generation is 0".to_owned()))?;
    let next_lease = build_takeover_lease(&snap.lease, req, now_us);
    if !cas_claim_witness_lease(witness_store, snap.token, &next_lease).await? {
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
    now_us: u64,
) -> WitnessLease {
    WitnessLease {
        active_region_id: req.standby_region_id.clone(),
        generation: prev.generation.saturating_add(1),
        holder_node_id: req.target_owner_node_id.clone(),
        lease_epoch: prev.lease_epoch.saturating_add(1),
        renewed_at_us: now_us,
        expires_at_us: now_us.saturating_add(req.ttl_us),
        ttl_us: req.ttl_us,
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
        Err(err @ StoreError::Indeterminate(_)) => {
            if let Some(after) = load_witness_lease_snapshot_for_readback(witness_store).await?
                && &after.lease == next_lease
            {
                return Ok(true);
            }
            Err(DrError::Store(err))
        }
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
