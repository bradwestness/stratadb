//! In-place live tier-profile migrations (`object` <-> `memory-object` <-> `full`, `R1`).
//!
//! Preserves `partition_id`, key range, monotonic versions/epochs, and change-feed cursors:
//! 1. Validate `PROFILE_PREREQUISITES` (e.g. migrating to `Full` requires `>= target_rf`
//!    distinct zones with live, non-draining log-device nodes).
//! 2. Commit [`LogRecord::ProfileSeal`] on the active partition log (point of no return).
//! 3. Fold all committed state through the seal into a durable SST manifest.
//! 4. CAS-update [`PartitionHead`] to the new `tier_profile` at `epoch + 1`.
//!
//! If the owner crashes after step 2, [`roll_forward_profile_switch`] resumes idempotently
//! from the committed `ProfileSeal` record (`R1`).

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use strata_substrate::{Env, LogPosition, VersionToken};

use crate::TierProfile;
use crate::coord::{HeadCasOutcome, PartitionHead, cas_update_head, load_head};
use crate::doc::{DocumentVersion, PartitionDocumentStore};
use crate::oblog::OblogOwner;
use crate::ops::{DiscoveredPeer, PlacementPolicy, plan_initial_placement};
use crate::repl::{LogRecord, ReplicaState};
use crate::sst::manifest::{ManifestScope, ManifestStore};
use crate::sst::{SstBuilder, SstRecord, SstStore};

use super::DrError;

/// Optional deterministic crash points for verifying `R1` crash-recovery roll-forward.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProfileSwitchCrashPoint {
    /// Crash immediately after committing `LogRecord::ProfileSeal` before folding/head CAS.
    AfterProfileSealBeforeFold,
    /// Crash after folding SST manifest but before updating `PartitionHead`.
    AfterFoldBeforeHeadCas,
}

/// Planned deterministic placement for an in-place profile migration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProfileSwitchPlan {
    pub partition_id: String,
    pub from: TierProfile,
    pub to: TierProfile,
    pub target_rf: u8,
    pub target_owner: String,
    pub owner_node_epoch: u64,
    pub target_replicas: BTreeSet<String>,
    pub followers: Vec<String>,
}

/// Completed in-place profile migration summary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProfileSwitchResult {
    pub partition_id: String,
    pub from: TierProfile,
    pub to: TierProfile,
    pub seal_position: Option<LogPosition>,
    pub folded_manifest_version: Option<u64>,
    pub head: PartitionHead,
    pub token: VersionToken,
}

/// Verifies `PROFILE_PREREQUISITES` for migrating a partition to `target_profile` with `target_rf`.
///
/// For [`TierProfile::Full`], requires at least `target_rf` distinct availability zones hosting
/// live, non-draining nodes with local log devices. For stateless profiles, requires at least one
/// live non-draining peer.
pub fn validate_profile_prerequisites(
    peers: &[DiscoveredPeer],
    target_profile: TierProfile,
    target_rf: u8,
) -> Result<Vec<DiscoveredPeer>, DrError> {
    if !(1..=3).contains(&target_rf) {
        return Err(DrError::ProfilePrerequisites {
            target_profile,
            target_rf,
            reason: format!("target_rf {target_rf} must be in 1..=3"),
        });
    }
    let eligible: Vec<DiscoveredPeer> = peers
        .iter()
        .filter(|peer| {
            !peer.capabilities.draining && peer.capabilities.supports_profile(target_profile)
        })
        .cloned()
        .collect();
    if eligible.is_empty() {
        return Err(DrError::ProfilePrerequisites {
            target_profile,
            target_rf,
            reason: "no live non-draining nodes support target profile".to_owned(),
        });
    }
    if target_profile == TierProfile::Full {
        let zones: BTreeSet<&str> = eligible.iter().map(|p| p.zone.as_str()).collect();
        if zones.len() < usize::from(target_rf) {
            return Err(DrError::ProfilePrerequisites {
                target_profile,
                target_rf,
                reason: format!(
                    "need {} distinct zones with log-device nodes, found {}",
                    target_rf,
                    zones.len()
                ),
            });
        }
    }
    Ok(eligible)
}

/// Builds a deterministic [`ProfileSwitchPlan`] for `head` against discovered live `peers`.
pub fn plan_profile_switch(
    head: &PartitionHead,
    peers: &[DiscoveredPeer],
    target_profile: TierProfile,
    target_rf: u8,
) -> Result<ProfileSwitchPlan, DrError> {
    if head.tier_profile == target_profile {
        return Err(DrError::AlreadyOnProfile {
            partition_id: head.partition_id.clone(),
            profile: target_profile,
        });
    }
    let effective_rf = match target_profile {
        TierProfile::Object | TierProfile::MemoryObject => 1,
        TierProfile::Full => target_rf,
    };
    let eligible = validate_profile_prerequisites(peers, target_profile, effective_rf)?;
    let policy = PlacementPolicy {
        target_rf: effective_rf,
        profile: target_profile,
        allow_same_zone_regrow: false,
    };
    let decision = plan_initial_placement(&eligible, &policy)?;
    let owner_node_epoch = eligible
        .iter()
        .find(|p| p.node_id == decision.owner)
        .map_or(0, |p| p.incarnation);
    let followers = if target_profile == TierProfile::MemoryObject {
        eligible
            .iter()
            .filter(|p| p.node_id != decision.owner)
            .map(|p| p.node_id.clone())
            .take(2)
            .collect()
    } else {
        Vec::new()
    };
    Ok(ProfileSwitchPlan {
        partition_id: head.partition_id.clone(),
        from: head.tier_profile,
        to: target_profile,
        target_rf: effective_rf,
        target_owner: decision.owner,
        owner_node_epoch,
        target_replicas: decision.replicas,
        followers,
    })
}

/// Scans `replica`'s committed log for the latest [`LogRecord::ProfileSeal`] entry.
pub async fn find_profile_seal(
    replica: &ReplicaState,
) -> Result<Option<(LogPosition, TierProfile, TierProfile)>, DrError> {
    let commit = replica.commit_index().await;
    let mut pos = LogPosition(1);
    let mut found = None;
    while pos <= commit {
        let entries = replica.entries_from(pos, 256).await;
        if entries.is_empty() {
            break;
        }
        for entry in entries {
            if entry.position > commit {
                break;
            }
            if let LogRecord::ProfileSeal { from, to } = LogRecord::decode(&entry.payload)? {
                found = Some((entry.position, from, to));
            }
            pos = LogPosition(entry.position.0.saturating_add(1));
        }
    }
    Ok(found)
}

/// Executes an in-place profile migration on a live [`PartitionDocumentStore`]:
/// commits `LogRecord::ProfileSeal`, folds state to SST manifest, and CAS-updates `PartitionHead`.
pub async fn execute_profile_switch<E: Env>(
    env: &E,
    store: &mut PartitionDocumentStore,
    plan: &ProfileSwitchPlan,
    crash_after: Option<ProfileSwitchCrashPoint>,
) -> Result<ProfileSwitchResult, DrError> {
    let seal_position = ensure_profile_seal_committed(env, store, plan).await?;
    if crash_after == Some(ProfileSwitchCrashPoint::AfterProfileSealBeforeFold) {
        return Err(DrError::SimulatedCrash(
            ProfileSwitchCrashPoint::AfterProfileSealBeforeFold,
        ));
    }

    let folded_manifest_version = fold_if_dirty(env, store).await?;
    if crash_after == Some(ProfileSwitchCrashPoint::AfterFoldBeforeHeadCas) {
        return Err(DrError::SimulatedCrash(
            ProfileSwitchCrashPoint::AfterFoldBeforeHeadCas,
        ));
    }

    let result =
        publish_profile_head_cas(env, plan, seal_position, folded_manifest_version).await?;
    store.owner_mut().step_down();
    Ok(result)
}

/// Executes an in-place profile migration from a live stateless [`OblogOwner`]:
/// commits `LogRecord::ProfileSeal`, folds committed documents into an SST manifest,
/// CAS-updates `PartitionHead` to `plan.to` at `epoch + 1`, and fences the old owner (`R1`).
pub async fn execute_stateless_profile_switch<E: Env>(
    env: &E,
    owner: &mut OblogOwner,
    plan: &ProfileSwitchPlan,
    crash_after: Option<ProfileSwitchCrashPoint>,
) -> Result<ProfileSwitchResult, DrError> {
    let seal_position = owner.commit_profile_seal(env, plan.from, plan.to).await?;
    if crash_after == Some(ProfileSwitchCrashPoint::AfterProfileSealBeforeFold) {
        return Err(DrError::SimulatedCrash(
            ProfileSwitchCrashPoint::AfterProfileSealBeforeFold,
        ));
    }

    let folded_manifest_version = fold_stateless_owner_to_sst(env, owner).await?;
    if crash_after == Some(ProfileSwitchCrashPoint::AfterFoldBeforeHeadCas) {
        return Err(DrError::SimulatedCrash(
            ProfileSwitchCrashPoint::AfterFoldBeforeHeadCas,
        ));
    }

    let result =
        publish_profile_head_cas(env, plan, Some(seal_position), folded_manifest_version).await?;
    owner.mark_fenced();
    Ok(result)
}

async fn fold_stateless_owner_to_sst<E: Env>(
    env: &E,
    owner: &OblogOwner,
) -> Result<Option<u64>, DrError> {
    if owner.documents().is_empty() {
        return Ok(None);
    }
    let scope = ManifestScope::new(NonZeroU64::MIN, &owner.head().partition_id)?;
    let manifest_store = ManifestStore::new(env, scope.clone())?;
    let writer = manifest_store.fence(owner.head()).await?;
    let reservation = writer.reserve().await?;
    let sst_store = SstStore::new(env, scope);

    let mut builder = SstBuilder::new();
    let mut max_hlc_us = 0_u64;
    for (key, doc) in owner.documents() {
        let hlc = u64::try_from(doc.updated_at_micros).unwrap_or(0);
        max_hlc_us = max_hlc_us.max(hlc);
        builder
            .add(&SstRecord {
                key: key.clone(),
                version: DocumentVersion {
                    epoch: doc.epoch,
                    position: doc.position,
                },
                updated_at_micros: doc.updated_at_micros,
                value: Some(doc.json.clone()),
                expiry: doc.expiry,
            })
            .map_err(crate::doc::FoldError::Encoding)?;
    }
    let table_bytes = builder.finish().map_err(crate::doc::FoldError::Encoding)?;
    let prepared = sst_store
        .prepare(table_bytes)
        .map_err(crate::doc::FoldError::Objects)?;
    let sst_ref = sst_store
        .upload(&prepared)
        .await
        .map_err(crate::doc::FoldError::Objects)?;
    let published = reservation
        .publish(owner.commit_index(), max_hlc_us, vec![vec![sst_ref]])
        .await?;
    Ok(published.manifest.map(|m| m.manifest_version.get()))
}

/// Idempotently completes a profile migration after a crash following `LogRecord::ProfileSeal` (`R1`).
pub async fn roll_forward_profile_switch<E: Env>(
    env: &E,
    store: Option<&mut PartitionDocumentStore>,
    plan: &ProfileSwitchPlan,
    seal_position: Option<LogPosition>,
) -> Result<ProfileSwitchResult, DrError> {
    let (current_head, current_token) = load_head(env.primary_store(), &plan.partition_id).await?;
    if current_head.tier_profile == plan.to {
        return Ok(ProfileSwitchResult {
            partition_id: plan.partition_id.clone(),
            from: plan.from,
            to: plan.to,
            seal_position,
            folded_manifest_version: None,
            head: current_head,
            token: current_token,
        });
    }
    let (folded_manifest_version, doc_store_opt) = match store {
        Some(doc_store) => (fold_if_dirty(env, doc_store).await?, Some(doc_store)),
        None => (None, None),
    };
    let result =
        publish_profile_head_cas(env, plan, seal_position, folded_manifest_version).await?;
    if let Some(doc_store) = doc_store_opt {
        doc_store.owner_mut().step_down();
    }
    Ok(result)
}

async fn ensure_profile_seal_committed<E: Env>(
    env: &E,
    store: &mut PartitionDocumentStore,
    plan: &ProfileSwitchPlan,
) -> Result<Option<LogPosition>, DrError> {
    if env.log_device().is_none() {
        return Ok(None);
    }
    if let Some((pos, from, to)) = find_profile_seal(store.owner().local_replica()).await?
        && from == plan.from
        && to == plan.to
    {
        return Ok(Some(pos));
    }
    let pos = store
        .owner_mut()
        .commit_control_record(
            env,
            LogRecord::ProfileSeal {
                from: plan.from,
                to: plan.to,
            },
        )
        .await?;
    store.sync_applied_log().await?;
    Ok(Some(pos))
}

async fn fold_if_dirty<E: Env>(
    env: &E,
    store: &mut PartitionDocumentStore,
) -> Result<Option<u64>, DrError> {
    let Some(fold) = store.capture_fold() else {
        return Ok(None);
    };
    let published = fold.publish(env).await?;
    Ok(published.and_then(|snap| snap.manifest.map(|m| m.manifest_version.get())))
}

async fn publish_profile_head_cas<E: Env>(
    env: &E,
    plan: &ProfileSwitchPlan,
    seal_position: Option<LogPosition>,
    folded_manifest_version: Option<u64>,
) -> Result<ProfileSwitchResult, DrError> {
    let (head, token) = load_head(env.primary_store(), &plan.partition_id).await?;
    if head.tier_profile == plan.to {
        return Ok(ProfileSwitchResult {
            partition_id: plan.partition_id.clone(),
            from: plan.from,
            to: plan.to,
            seal_position,
            folded_manifest_version,
            head,
            token,
        });
    }
    let next = head.next_switch_profile(
        plan.to,
        plan.target_rf,
        plan.target_owner.clone(),
        plan.owner_node_epoch,
        plan.target_replicas.clone(),
        plan.followers.clone(),
        head.write_nonce.saturating_add(1),
    )?;
    match cas_update_head(env.primary_store(), &token, &next).await? {
        HeadCasOutcome::Committed { head, token } => Ok(ProfileSwitchResult {
            partition_id: plan.partition_id.clone(),
            from: plan.from,
            to: plan.to,
            seal_position,
            folded_manifest_version,
            head,
            token,
        }),
        HeadCasOutcome::Conflict { current, token } if current.tier_profile == plan.to => {
            Ok(ProfileSwitchResult {
                partition_id: plan.partition_id.clone(),
                from: plan.from,
                to: plan.to,
                seal_position,
                folded_manifest_version,
                head: current,
                token,
            })
        }
        HeadCasOutcome::Conflict { .. } => Err(DrError::HeadCasConflict(plan.partition_id.clone())),
    }
}
