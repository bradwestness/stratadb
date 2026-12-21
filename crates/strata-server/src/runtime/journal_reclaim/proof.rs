//! Collects the journal attachment, fold, and archive coverage for a trim candidate.

use std::collections::BTreeMap;

use anyhow::{Context, Result};
use strata_host::PartitionJournal;
use strata_host::journal::shared_segment::JournalTrimGuard;
use strata_node::doc::{CommittedFold, DocumentReplayContext, SealedRecoveryCut};
use strata_node::repl::JournalCutOwner;
use strata_substrate::{LogPoint, SharedPrimaryStore};

use crate::protected_takeover::TakeoverPolicy;

use super::{ReclaimBoundary, ReclaimEnv, VerifiedReclamation};

pub(super) async fn prepare_reclamation<E: SharedPrimaryStore>(
    env: ReclaimEnv<'_, E>,
    log: &PartitionJournal,
    owner: &JournalCutOwner,
    fold: &CommittedFold,
    policy: Option<&TakeoverPolicy>,
    boundary: ReclaimBoundary,
) -> Result<Option<VerifiedReclamation>> {
    let Some(mut guard) = log.capture_trim_guard(owner.head().epoch)? else {
        return Ok(None);
    };
    let applied = fold.applied_point(env.env).await?;
    let slot = log.partition_id();
    let Some(mut plan) = log
        .trimmer()
        .for_live_maintenance()
        .plan_oldest_trim(BTreeMap::from([(slot, applied)]))
        .await?
    else {
        return Ok(None);
    };
    let Some(cut) = plan.bases().partitions().get(&slot).map(|base| base.point) else {
        return Ok(None);
    };
    let staged_barrier = env.allow_staged_barrier
        && owner
            .head()
            .covered_staged_activation_barrier(cut)
            .is_some();
    if cut.position <= guard.replay_anchor().base.point.position
        || !(boundary.permits(cut.position) || staged_barrier)
    {
        return Ok(None);
    }
    let Some(context) = select_fold_cut(owner, env.env, fold, cut, &guard).await? else {
        return Ok(None);
    };
    let frontier = context.expiration_point();
    let mut owner = owner.clone();
    let replay =
        capture_live_replay(context, &mut owner, env, policy, &mut guard, staged_barrier).await?;
    let context = replay.encode();
    if let Err(error) = plan.set_replay_context(slot, cut, &context) {
        owner.discard_unpublished_cut();
        return Err(error.into());
    }

    Ok(Some(VerifiedReclamation {
        owner,
        replay,
        frontier,
        plan,
        guard,
    }))
}

async fn capture_live_replay(
    context: DocumentReplayContext,
    owner: &mut JournalCutOwner,
    env: ReclaimEnv<'_, impl SharedPrimaryStore>,
    policy: Option<&TakeoverPolicy>,
    guard: &mut JournalTrimGuard,
    staged_barrier: bool,
) -> Result<DocumentReplayContext> {
    let captured = if !owner.head().degraded {
        let readback = env
            .proof
            .context("quorum journal reclamation requires object version evidence")?;
        context
            .capture_quorum_archived_cut_with_retention(
                owner,
                readback,
                policy.map(|policy| policy.streams().retention().as_ref()),
            )
            .await?
    } else if staged_barrier {
        let policy = policy.context("staged A5 reclamation requires a protected archive policy")?;
        let readback = env
            .proof
            .context("staged A5 barrier reclamation requires object version evidence")?;
        context
            .capture_staged_archived_cut(owner, env.env, readback, policy.streams().retention())
            .await?
    } else if owner.head().uses_shared_a5() {
        capture_shared_replay(context, owner, env, policy).await?
    } else {
        let classes =
            policy.map_or_else(BTreeMap::new, |policy| policy.historical_classes().clone());
        context
            .capture_archived_cut(owner, env.env, classes)
            .await?
    };
    if let Some(tip) = owner.verified_quorum_tip() {
        guard.require_tip(tip.position);
    }
    Ok(captured.into_live_context(owner, guard.replay_anchor())?)
}

async fn capture_shared_replay(
    context: DocumentReplayContext,
    owner: &mut JournalCutOwner,
    env: ReclaimEnv<'_, impl SharedPrimaryStore>,
    policy: Option<&TakeoverPolicy>,
) -> Result<SealedRecoveryCut> {
    let policy = policy.context("shared A5 reclamation requires a protected archive policy")?;
    let proof = env
        .proof
        .context("shared A5 reclamation requires object version evidence")?;
    let retention = policy.streams().retention();
    if !proof.follows_acknowledgements() {
        return Ok(context
            .capture_shared_archived_cut(owner, proof, retention)
            .await?);
    }
    let (captured, live_gap) = context
        .capture_shared_cut_following_acknowledgements(owner, proof, retention)
        .await?;
    if let Some(path) = live_gap {
        proof.allow_live_gap_to_fill(&path)?;
    }
    Ok(captured)
}

async fn select_fold_cut(
    owner: &JournalCutOwner,
    env: &impl SharedPrimaryStore,
    fold: &CommittedFold,
    cut: LogPoint,
    guard: &JournalTrimGuard,
) -> Result<Option<DocumentReplayContext>> {
    if let Some(pinned) = owner.pinned_replay_for_cut(env, cut).await? {
        return Ok(Some(pinned));
    }
    let context = owner.select_fold_cut(env, cut).await?;
    if context.is_none()
        && fold
            .rebuild_cut_checkpoint(env, cut, guard.replay_anchor())
            .await?
    {
        return Ok(owner.select_fold_cut(env, cut).await?);
    }
    Ok(context)
}
