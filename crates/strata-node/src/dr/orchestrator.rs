//! Active-passive DR failover & RPO-0 switchover orchestration engine:
//! - [`freeze_region`]: fences an active region against new writes via CAS `dr/state.json`
//! - [`promote_region`]: bumps `gen-{g} -> gen-{g+1}`, materializes promoted partition bases/heads/schemas
//! - [`execute_switchover`]: planned RPO-0 switchover (`freeze -> drain mirror -> promote -> demote old active`)

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use strata_substrate::{Clock, LogPosition, ObjectPath, ObjectStore};

use crate::coord::PartitionHead;
use crate::coord::error::validate_segment_id;
use crate::ops::{AuditAction, AuditActor};

use super::DrError;
use super::materialize::{MaterializeParams, materialize_promoted_partition};
use super::mirror::DualUploadMirror;
use super::orchestrator_io::{
    DrAuditEvent, discover_promotion_targets, drain_primary_to_standby, promote_access_policies,
    promote_schemas, record_dr_audit, validate_non_empty,
};
use super::replica::{StandbyReadReplica, StandbyReplicaConfig};
use super::state::{
    RegionDrState, RegionState, advance_cluster_generation, load_region_dr_state,
    save_region_dr_state_cas,
};

/// Summary returned by [`freeze_region`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FreezeRegionReport {
    pub region_id: String,
    pub generation: u64,
    pub frozen_at_us: u64,
    pub already_frozen: bool,
    pub audit_path: String,
}

/// Request parameters for [`promote_region`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromoteRegionRequest {
    pub region_id: String,
    pub current_generation: NonZeroU64,
    pub target_owner_node_id: String,
    pub new_replicas: BTreeSet<String>,
    pub active_region_endpoint: Option<String>,
    pub reason: String,
    pub dry_run: bool,
}

/// Summary returned by [`promote_region`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromoteRegionReport {
    pub region_id: String,
    pub previous_generation: u64,
    pub new_generation: u64,
    pub promoted_partitions: usize,
    pub promoted_schemas: usize,
    pub materialized_documents: usize,
    pub applied_position: LogPosition,
    pub dry_run: bool,
    pub audit_path: String,
}

/// Request parameters for [`execute_switchover`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SwitchoverRequest {
    pub old_region_id: String,
    pub new_region_id: String,
    pub current_generation: NonZeroU64,
    pub new_owner_node_id: String,
    pub new_replicas: BTreeSet<String>,
    pub new_active_region_endpoint: Option<String>,
    pub reason: String,
    pub dry_run: bool,
}

/// Summary returned by [`execute_switchover`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SwitchoverReport {
    pub freeze: Option<FreezeRegionReport>,
    pub drained_objects: usize,
    pub promotion: PromoteRegionReport,
    pub old_region_demoted: bool,
    pub audit_path: String,
}

/// Fences a region against new writes by CAS-updating `dr/state.json` to [`RegionState::Frozen`]
/// and recording an immutable [`AuditAction::FreezeRegion`] entry.
pub async fn freeze_region<S: ObjectStore>(
    store: &S,
    region_id: &str,
    current_generation: NonZeroU64,
    timestamp_us: u64,
    actor: AuditActor,
    reason: &str,
) -> Result<FreezeRegionReport, DrError> {
    validate_non_empty("region_id", region_id)?;
    validate_non_empty("reason", reason)?;
    let existing = load_region_dr_state(store).await?;
    let (generation, frozen_at_us, already_frozen) = match existing {
        Some((prev, _)) if prev.role == RegionState::Frozen => (
            prev.generation,
            prev.frozen_at_us.unwrap_or(timestamp_us),
            true,
        ),
        Some((prev, token)) => {
            let gen_num = prev.generation.max(current_generation.get());
            let next = RegionDrState {
                region_id: region_id.to_owned(),
                role: RegionState::Frozen,
                generation: gen_num,
                frozen_at_us: Some(timestamp_us),
                promoted_at_us: prev.promoted_at_us,
                active_region_endpoint: prev.active_region_endpoint,
                reason: reason.to_owned(),
            };
            let _ = save_region_dr_state_cas(store, &next, Some(&token)).await?;
            (gen_num, timestamp_us, false)
        }
        None => {
            let gen_num = current_generation.get();
            let next = RegionDrState {
                region_id: region_id.to_owned(),
                role: RegionState::Frozen,
                generation: gen_num,
                frozen_at_us: Some(timestamp_us),
                promoted_at_us: None,
                active_region_endpoint: None,
                reason: reason.to_owned(),
            };
            let _ = save_region_dr_state_cas(store, &next, None).await?;
            (gen_num, timestamp_us, false)
        }
    };

    let mut details = BTreeMap::new();
    details.insert("region_id".to_owned(), region_id.to_owned());
    details.insert("already_frozen".to_owned(), already_frozen.to_string());
    let audit_path = record_dr_audit(
        store,
        DrAuditEvent {
            generation,
            timestamp_us,
            nonce: 10,
            actor,
            action: AuditAction::FreezeRegion,
            target: region_id,
            reason,
            outcome: if already_frozen {
                "already-frozen"
            } else {
                "frozen"
            },
            details,
        },
    )
    .await?;

    Ok(FreezeRegionReport {
        region_id: region_id.to_owned(),
        generation,
        frozen_at_us,
        already_frozen,
        audit_path,
    })
}

/// Promotes a standby region bucket from `current_generation` to `current_generation + 1`,
/// materializing promoted partition heads, schemas, bootstrap `STSG` segments, and `SstManifest`
/// bases, advancing `cluster/generation.json`, and marking `dr/state.json` `Active`.
pub async fn promote_region<S: ObjectStore, C: Clock>(
    standby_store: &S,
    req: &PromoteRegionRequest,
    clock: &C,
    actor: AuditActor,
) -> Result<PromoteRegionReport, DrError> {
    validate_promote_request(req)?;
    let prev_gen = req.current_generation.get();
    let new_gen = NonZeroU64::new(prev_gen.saturating_add(1))
        .ok_or_else(|| DrError::InvalidOrchestration("generation overflow".to_owned()))?;
    let existing_state = load_region_dr_state(standby_store).await?;
    check_not_already_promoted(existing_state.as_ref().map(|(s, _)| s), new_gen.get())?;

    let discovered = discover_promotion_targets(standby_store, prev_gen).await?;
    let now_us = clock.wall().0;
    let (materialized_docs, max_applied_pos) = materialize_all_partitions(
        standby_store,
        &discovered.heads,
        req,
        new_gen,
        clock,
        now_us,
    )
    .await?;

    if !req.dry_run {
        promote_schemas(standby_store, &discovered.schemas, new_gen).await?;
        promote_access_policies(standby_store, &discovered.access, new_gen).await?;
        advance_cluster_generation(standby_store, new_gen.get(), &req.region_id, now_us).await?;
        let next_state = RegionDrState {
            region_id: req.region_id.clone(),
            role: RegionState::Active,
            generation: new_gen.get(),
            frozen_at_us: None,
            promoted_at_us: Some(now_us),
            active_region_endpoint: req.active_region_endpoint.clone(),
            reason: req.reason.clone(),
        };
        let tok = existing_state.as_ref().map(|(_, t)| t);
        let _ = save_region_dr_state_cas(standby_store, &next_state, tok).await?;
    }

    let audit_path = record_promote_audit(
        standby_store,
        req,
        &PromoteAuditCounts {
            prev_gen,
            new_gen: new_gen.get(),
            partitions: discovered.heads.len(),
            schemas: discovered.schemas.len(),
            materialized_docs,
            now_us,
        },
        actor,
    )
    .await?;

    Ok(PromoteRegionReport {
        region_id: req.region_id.clone(),
        previous_generation: prev_gen,
        new_generation: new_gen.get(),
        promoted_partitions: discovered.heads.len(),
        promoted_schemas: discovered.schemas.len(),
        materialized_documents: materialized_docs,
        applied_position: max_applied_pos,
        dry_run: req.dry_run,
        audit_path,
    })
}

/// Orchestrates a planned RPO-0 switchover from `primary_store` (Region A) to `standby_store`
/// (Region B): freezes Region A, drains all remaining mirror objects until pending == 0,
/// promotes Region B to `gen-{g+1}`, and demotes Region A to `ReadReplica` on `gen-{g+1}`.
pub async fn execute_switchover<P: ObjectStore, S: ObjectStore, C: Clock>(
    primary_store: &P,
    standby_store: &S,
    mirror: &mut DualUploadMirror,
    req: &SwitchoverRequest,
    clock: &C,
    actor: AuditActor,
) -> Result<SwitchoverReport, DrError> {
    validate_non_empty("old_region_id", &req.old_region_id)?;
    validate_non_empty("new_region_id", &req.new_region_id)?;
    validate_non_empty("reason", &req.reason)?;

    let now_us = clock.wall().0;
    let freeze = if req.dry_run {
        None
    } else {
        Some(
            freeze_region(
                primary_store,
                &req.old_region_id,
                req.current_generation,
                now_us,
                actor.clone(),
                &req.reason,
            )
            .await?,
        )
    };
    let drained_objects = if req.dry_run {
        0
    } else {
        drain_primary_to_standby(primary_store, standby_store, mirror).await?
    };

    let promo_req = PromoteRegionRequest {
        region_id: req.new_region_id.clone(),
        current_generation: req.current_generation,
        target_owner_node_id: req.new_owner_node_id.clone(),
        new_replicas: req.new_replicas.clone(),
        active_region_endpoint: req.new_active_region_endpoint.clone(),
        reason: req.reason.clone(),
        dry_run: req.dry_run,
    };
    let promotion = promote_region(standby_store, &promo_req, clock, actor.clone()).await?;
    let old_region_demoted = if req.dry_run {
        false
    } else {
        demote_old_region(primary_store, req, promotion.new_generation, now_us).await?;
        true
    };

    let mut details = BTreeMap::new();
    details.insert("old_region".to_owned(), req.old_region_id.clone());
    details.insert("new_region".to_owned(), req.new_region_id.clone());
    details.insert("drained_objects".to_owned(), drained_objects.to_string());
    details.insert(
        "new_generation".to_owned(),
        promotion.new_generation.to_string(),
    );
    let audit_gen = if req.dry_run {
        req.current_generation.get()
    } else {
        promotion.new_generation
    };
    let audit_path = record_dr_audit(
        standby_store,
        DrAuditEvent {
            generation: audit_gen,
            timestamp_us: now_us,
            nonce: 12,
            actor,
            action: AuditAction::Switchover,
            target: &format!("{}->{}", req.old_region_id, req.new_region_id),
            reason: &req.reason,
            outcome: if req.dry_run {
                "dry-run"
            } else {
                "switched-over"
            },
            details,
        },
    )
    .await?;

    Ok(SwitchoverReport {
        freeze,
        drained_objects,
        promotion,
        old_region_demoted,
        audit_path,
    })
}

fn validate_promote_request(req: &PromoteRegionRequest) -> Result<(), DrError> {
    validate_non_empty("region_id", &req.region_id)?;
    validate_non_empty("reason", &req.reason)?;
    validate_segment_id(&req.target_owner_node_id)?;
    for member in &req.new_replicas {
        validate_segment_id(member)?;
    }
    Ok(())
}

fn check_not_already_promoted(
    existing: Option<&RegionDrState>,
    new_gen: u64,
) -> Result<(), DrError> {
    if let Some(st) = existing
        && st.generation >= new_gen
        && st.role == RegionState::Active
    {
        return Err(DrError::GenerationConflict {
            current: st.generation,
            requested: new_gen,
        });
    }
    Ok(())
}

async fn materialize_all_partitions<S: ObjectStore, C: Clock>(
    standby_store: &S,
    heads: &BTreeMap<String, (u64, ObjectPath)>,
    req: &PromoteRegionRequest,
    new_gen: NonZeroU64,
    clock: &C,
    now_us: u64,
) -> Result<(usize, LogPosition), DrError> {
    let prev_gen = req.current_generation.get();
    let mut materialized_docs = 0_usize;
    let mut max_applied_pos = LogPosition(0);
    for (pid, (_, head_path)) in heads {
        let mut replica = StandbyReadReplica::new(StandbyReplicaConfig::new(prev_gen, pid));
        let sync = replica.poll_once(standby_store, clock).await?;
        let live_docs = replica.live_documents(now_us);
        max_applied_pos = max_applied_pos.max(sync.applied_position);
        materialized_docs = materialized_docs.saturating_add(live_docs.len());
        if !req.dry_run {
            let obj = standby_store.get(head_path, None).await?;
            let prev_head: PartitionHead = serde_json::from_slice(&obj.bytes).map_err(|e| {
                DrError::InvalidPath(format!("decode head {}: {e}", head_path.as_str()))
            })?;
            if prev_head.generation > prev_gen {
                return Err(DrError::GenerationConflict {
                    current: prev_head.generation,
                    requested: new_gen.get(),
                });
            }
            let _ = materialize_promoted_partition(
                standby_store,
                &MaterializeParams {
                    partition_id: pid,
                    prev_head: &prev_head,
                    new_generation: new_gen,
                    target_owner: &req.target_owner_node_id,
                    new_replicas: &req.new_replicas,
                    live_docs: &live_docs,
                    applied_hlc_us: sync.applied_hlc_us,
                    timestamp_us: now_us,
                },
            )
            .await?;
        }
    }
    Ok((materialized_docs, max_applied_pos))
}

async fn demote_old_region<P: ObjectStore>(
    primary_store: &P,
    req: &SwitchoverRequest,
    new_gen: u64,
    now_us: u64,
) -> Result<(), DrError> {
    let existing_old = load_region_dr_state(primary_store).await?;
    let demoted = RegionDrState {
        region_id: req.old_region_id.clone(),
        role: RegionState::ReadReplica,
        generation: new_gen,
        frozen_at_us: Some(now_us),
        promoted_at_us: None,
        active_region_endpoint: req.new_active_region_endpoint.clone(),
        reason: req.reason.clone(),
    };
    let tok = existing_old.as_ref().map(|(_, t)| t);
    let _ = save_region_dr_state_cas(primary_store, &demoted, tok).await?;
    Ok(())
}

struct PromoteAuditCounts {
    prev_gen: u64,
    new_gen: u64,
    partitions: usize,
    schemas: usize,
    materialized_docs: usize,
    now_us: u64,
}

async fn record_promote_audit<S: ObjectStore>(
    standby_store: &S,
    req: &PromoteRegionRequest,
    counts: &PromoteAuditCounts,
    actor: AuditActor,
) -> Result<String, DrError> {
    let audit_gen = if req.dry_run {
        counts.prev_gen
    } else {
        counts.new_gen
    };
    let mut details = BTreeMap::new();
    details.insert(
        "previous_generation".to_owned(),
        counts.prev_gen.to_string(),
    );
    details.insert("new_generation".to_owned(), counts.new_gen.to_string());
    details.insert("partitions".to_owned(), counts.partitions.to_string());
    details.insert("schemas".to_owned(), counts.schemas.to_string());
    details.insert("documents".to_owned(), counts.materialized_docs.to_string());
    details.insert("dry_run".to_owned(), req.dry_run.to_string());
    record_dr_audit(
        standby_store,
        DrAuditEvent {
            generation: audit_gen,
            timestamp_us: counts.now_us,
            nonce: 11,
            actor,
            action: AuditAction::PromoteRegion,
            target: &req.region_id,
            reason: &req.reason,
            outcome: if req.dry_run { "dry-run" } else { "promoted" },
            details,
        },
    )
    .await
}
