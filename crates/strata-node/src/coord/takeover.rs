//! Preference-staggered, fenced partition takeover over conditional object-store CAS
//! with durable local `promised_epoch` fencing (`A1`), create-only archive fences (`A6`),
//! and storm-guard protection.

use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::time::Duration;

use rand::RngCore;
use strata_substrate::{Clock, Env, Epoch, LogDevice, ObjectStore, ReplicaMeta, VersionToken};

use super::error::{CoordError, validate_segment_id};
use super::head::{
    ArchiveFenceRef, HeadCasOutcome, PartitionHead, SealedRecoveryAnchor, load_head,
};
pub use super::head_store::place_archive_fence;
use super::head_store::prepare_head_update;
use super::liveness::{LivenessRecord, LivenessTracker};
use super::storm_guard::{StormGuard, is_coord_outage};

mod policy;
mod publish;

pub(crate) use policy::PrecheckFence;
pub(crate) use publish::confirm_takeover_fence;
use publish::publish_claim;

/// Default base stagger interval separating preference tiers during owner takeover.
pub const DEFAULT_BASE_STAGGER: Duration = Duration::from_millis(500);

/// Result of attempting a fenced takeover on a partition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TakeoverOutcome {
    /// This node already owns the partition at `head.epoch`.
    AlreadyOwner {
        head: PartitionHead,
        token: VersionToken,
    },
    /// This node won the CAS for `head.epoch` and is the new degraded RF-1 owner (unactivated).
    Won {
        head: PartitionHead,
        token: VersionToken,
    },
    /// Another node took over while we were staggering before our CAS attempt.
    AlreadyTakenOver {
        current: PartitionHead,
        token: VersionToken,
    },
    /// Another node won the concurrent CAS race at or above our proposed epoch.
    LostRace {
        current: PartitionHead,
        token: VersionToken,
    },
}

/// Computes the deterministic stagger delay for `candidate_node` taking over `head`.
///
/// Preference order (`docs/design.md`):
/// 1. Active non-owner replicas in `head.replicas` (first in lexicographical order: `0 ms`).
/// 2. Registered learners in `head.learners` (`1 * base_stagger + rank * 100 ms`).
/// 3. Live peers in a different zone from the old owner (`2 * base_stagger + rank * 150 ms`).
/// 4. Remaining live peers (`3 * base_stagger + rank * 150 ms`).
///
/// Pass `old_owner_zone` from `tracker.peer(&head.owner)` so expired owners (absent from
/// `live_peers`) still preserve Tier-3 cross-zone preference.
#[must_use]
pub fn stagger_delay_for(
    candidate_node: &str,
    head: &PartitionHead,
    old_owner_zone: Option<&str>,
    live_peers: &BTreeMap<String, LivenessRecord>,
    base_stagger: Duration,
) -> Duration {
    let base_ms = u64::try_from(base_stagger.as_millis()).unwrap_or(500);

    let non_owner_replicas: Vec<&str> = head
        .replicas
        .iter()
        .map(String::as_str)
        .filter(|id| *id != head.owner)
        .collect();
    if let Some(rank) = non_owner_replicas
        .iter()
        .position(|id| *id == candidate_node)
    {
        return Duration::from_millis((rank as u64).saturating_mul(100));
    }

    let learners: Vec<&str> = head.learners.iter().map(String::as_str).collect();
    if let Some(rank) = learners.iter().position(|id| *id == candidate_node) {
        return Duration::from_millis(base_ms.saturating_add((rank as u64).saturating_mul(100)));
    }

    let old_owner_zone =
        old_owner_zone.or_else(|| live_peers.get(&head.owner).map(|r| r.zone.as_str()));
    let mut other_zone_peers = Vec::new();
    let mut same_zone_peers = Vec::new();
    for (id, rec) in live_peers {
        if id == &head.owner || head.replicas.contains(id) || head.learners.contains(id) {
            continue;
        }
        if old_owner_zone.is_some_and(|z| z != rec.zone.as_str()) {
            other_zone_peers.push(id.as_str());
        } else {
            same_zone_peers.push(id.as_str());
        }
    }

    if let Some(rank) = other_zone_peers.iter().position(|id| *id == candidate_node) {
        return Duration::from_millis(
            base_ms
                .saturating_mul(2)
                .saturating_add((rank as u64).saturating_mul(150)),
        );
    }
    let rank = same_zone_peers
        .iter()
        .position(|id| *id == candidate_node)
        .unwrap_or(same_zone_peers.len());
    Duration::from_millis(
        base_ms
            .saturating_mul(3)
            .saturating_add((rank as u64).saturating_mul(150)),
    )
}

/// Durably advances this node's local `ReplicaMeta::promised_epoch` to `target_epoch` (`A1`).
///
/// Rejects attempts to claim a `target_epoch` strictly below the node's durable
/// `promised_epoch` (including if a concurrent task advances `promised_epoch` past
/// `target_epoch` while `save_meta` is in flight).
pub async fn fence_local_promised_epoch<E: Env>(
    env: &E,
    target_epoch: Epoch,
) -> Result<(), CoordError> {
    let Some(log) = env.log_device() else {
        return Ok(());
    };
    let current_meta = log.load_meta().await?.unwrap_or_default();
    let current = current_meta.promised_epoch;
    if current > target_epoch {
        return Err(CoordError::InvalidTransition(format!(
            "cannot fence target_epoch {} below local promised_epoch {}",
            target_epoch.0, current.0
        )));
    }
    if target_epoch > current {
        log.save_meta(&ReplicaMeta {
            promised_epoch: target_epoch,
            min_witness_point: current_meta.min_witness_point,
        })
        .await?;
        let after = log
            .load_meta()
            .await?
            .map_or(Epoch(0), |m| m.promised_epoch);
        if after > target_epoch {
            return Err(CoordError::InvalidTransition(format!(
                "local promised_epoch advanced to {} past target_epoch {}",
                after.0, target_epoch.0
            )));
        }
    }
    Ok(())
}

/// Result of computing an optional post-stagger `A6` archive fence for a reloaded partition head.
pub(crate) enum ComputedArchiveFence<T = ()> {
    Ready(ClaimFences<T>),
    /// Object storage already contains higher-epoch evidence superseding the reloaded head.
    Superseded,
}

pub(crate) struct ClaimFences<T> {
    archive: Option<ArchiveFenceRef>,
    anchor: Option<SealedRecoveryAnchor>,
    readiness: Option<T>,
}

impl<T> ComputedArchiveFence<T> {
    pub(crate) const fn ordinary(archive: Option<ArchiveFenceRef>) -> Self {
        Self::Ready(ClaimFences {
            archive,
            anchor: None,
            readiness: None,
        })
    }

    pub(crate) const fn sealed(
        fence: ArchiveFenceRef,
        anchor: Option<SealedRecoveryAnchor>,
        readiness: T,
    ) -> Self {
        Self::Ready(ClaimFences {
            archive: Some(fence),
            anchor,
            readiness: Some(readiness),
        })
    }
}

async fn fence_claim<E: Env, R: From<CoordError>, T>(
    env: &E,
    proposed: &PartitionHead,
    readiness: Option<&T>,
    fence_sealed: impl AsyncFnOnce(&PartitionHead, &T) -> Result<(), R>,
) -> Result<(), R> {
    if let Some(readiness) = readiness {
        fence_sealed(proposed, readiness).await
    } else {
        Ok(fence_local_promised_epoch(env, proposed.epoch).await?)
    }
}

/// Executes a full preference-staggered, storm-guarded, fenced takeover for `partition_id`.
pub async fn attempt_takeover<E: Env>(
    env: &E,
    self_node_id: &str,
    partition_id: &str,
    tracker: &mut LivenessTracker,
    storm_guard: &mut StormGuard,
    base_stagger: Duration,
    archive_fence: Option<ArchiveFenceRef>,
) -> Result<TakeoverOutcome, CoordError> {
    if let Some(ref fence_ref) = archive_fence {
        validate_segment_id(&fence_ref.survivor_node)?;
    }
    let precheck_fence = PrecheckFence::Static(archive_fence.clone());
    Box::pin(attempt_takeover_inner(
        env,
        self_node_id,
        partition_id,
        tracker,
        storm_guard,
        base_stagger,
        precheck_fence,
        async |_| true,
        async move |_, _, _| Ok(ComputedArchiveFence::ordinary(archive_fence)),
        async |_, &(), _| Ok(()),
        async |_, _, _| Ok(()),
    ))
    .await
}

/// Executes a full preference-staggered, storm-guarded, fenced takeover for `partition_id`,
/// computing any required `A6` archive fence from the reloaded post-stagger head immediately
/// before committing the successor head and placing its fence.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn attempt_takeover_inner<E, R, T>(
    env: &E,
    self_node_id: &str,
    partition_id: &str,
    tracker: &mut LivenessTracker,
    storm_guard: &mut StormGuard,
    base_stagger: Duration,
    precheck_fence: PrecheckFence<'_>,
    intact_barrier: impl AsyncFn(Epoch) -> bool,
    compute_fence: impl AsyncFnOnce(
        &PartitionHead,
        &mut LivenessTracker,
        &mut StormGuard,
    ) -> Result<ComputedArchiveFence<T>, R>,
    fence_sealed: impl AsyncFnOnce(&PartitionHead, &T, &mut StormGuard) -> Result<(), R>,
    before_submit: impl AsyncFnOnce(&PartitionHead, Option<&T>, &mut StormGuard) -> Result<(), R>,
) -> Result<TakeoverOutcome, R>
where
    E: Env,
    R: From<CoordError>,
{
    validate_segment_id(self_node_id)?;
    validate_segment_id(partition_id)?;

    let clock = env.clock();
    let store = env.primary_store();
    let boot = env
        .local_node_epoch(self_node_id)
        .map_or(0, std::num::NonZeroU64::get);
    let can_resume = async |head: &PartitionHead| {
        precheck_fence
            .can_resume(head, self_node_id, boot, &intact_barrier)
            .await
    };
    let (initial_head, initial_token) =
        load_takeover_head(store, partition_id, storm_guard, clock, &precheck_fence).await?;
    if can_resume(&initial_head).await {
        return resume_takeover(store, initial_head, initial_token, storm_guard, clock)
            .await
            .map_err(R::from);
    }
    drop(initial_token);
    precheck_fence.validate_initial_fence(&initial_head)?;

    ensure_owner_expired(store, &initial_head, tracker, storm_guard, clock).await?;

    wait_for_preference(clock, tracker, &initial_head, self_node_id, base_stagger).await;
    let prior_epoch = initial_head.epoch;
    drop(initial_head);

    let (head, token) =
        load_takeover_head(store, partition_id, storm_guard, clock, &precheck_fence).await?;
    let resumable = can_resume(&head).await;
    let (head, token) = match check_owner_or_epoch_advanced(
        head,
        token,
        resumable,
        prior_epoch,
        storm_guard,
        clock,
    ) {
        ControlFlow::Continue(pair) => pair,
        ControlFlow::Break(outcome) => return Ok(outcome),
    };
    ensure_owner_expired(store, &head, tracker, storm_guard, clock).await?;

    let ComputedArchiveFence::Ready(fences) = compute_fence(&head, tracker, storm_guard).await?
    else {
        return resolve_superseded_head(
            store,
            can_resume,
            partition_id,
            head.epoch,
            storm_guard,
            clock,
        )
        .await
        .map_err(R::from);
    };
    if precheck_fence.sealed() {
        ensure_owner_expired(store, &head, tracker, storm_guard, clock).await?;
    }

    let write_nonce = env.with_rng(RngCore::next_u64);
    let mut proposed =
        precheck_fence.propose_successor(&head, self_node_id, boot, write_nonce, fences.archive)?;
    proposed.sealed_recovery_anchor = head
        .sealed_recovery_anchor
        .or_else(|| fences.anchor.map(Box::new));
    Box::pin(publish_claim(
        env,
        &token,
        &proposed,
        storm_guard,
        &precheck_fence,
        async |guard| {
            fence_claim(
                env,
                &proposed,
                fences.readiness.as_ref(),
                async |head, readiness| fence_sealed(head, readiness, guard).await,
            )
            .await
        },
        async |guard| before_submit(&proposed, fences.readiness.as_ref(), guard).await,
    ))
    .await
}

async fn wait_for_preference(
    clock: &impl Clock,
    tracker: &LivenessTracker,
    head: &PartitionHead,
    self_node_id: &str,
    base_stagger: Duration,
) {
    let old_owner_zone = tracker.peer(&head.owner).map(|p| p.record.zone.as_str());
    let live_peers = tracker.live_peers(clock.now());
    let delay = stagger_delay_for(
        self_node_id,
        head,
        old_owner_zone,
        &live_peers,
        base_stagger,
    );
    if !delay.is_zero() {
        clock.sleep(delay).await;
    }
}

async fn resume_takeover<S: ObjectStore, C: Clock>(
    store: &S,
    head: PartitionHead,
    token: VersionToken,
    storm_guard: &mut StormGuard,
    clock: &C,
) -> Result<TakeoverOutcome, CoordError> {
    confirm_takeover_fence(store, &head)
        .await
        .inspect_err(|err| {
            record_if_store_outage(err, storm_guard, clock);
        })?;
    storm_guard.record_store_success(clock.now());
    Ok(TakeoverOutcome::AlreadyOwner { head, token })
}

async fn resolve_superseded_head<S: ObjectStore, C: Clock>(
    store: &S,
    can_resume: impl AsyncFnOnce(&PartitionHead) -> bool,
    partition_id: &str,
    prior_epoch: Epoch,
    storm_guard: &mut StormGuard,
    clock: &C,
) -> Result<TakeoverOutcome, CoordError> {
    let (current, token) = load_head_guarded(store, partition_id, storm_guard, clock).await?;
    current.require_active_state()?;
    let resumable = can_resume(&current).await;
    match check_owner_or_epoch_advanced(current, token, resumable, prior_epoch, storm_guard, clock)
    {
        ControlFlow::Break(outcome) => Ok(outcome),
        ControlFlow::Continue((current, _)) => Err(CoordError::Codec(format!(
            "higher-epoch archive evidence observed for {partition_id:?} while head remains at epoch {}",
            current.epoch.0
        ))),
    }
}

fn check_owner_or_epoch_advanced<C: Clock>(
    head: PartitionHead,
    token: VersionToken,
    can_resume: bool,
    prior_epoch: Epoch,
    storm_guard: &mut StormGuard,
    clock: &C,
) -> ControlFlow<TakeoverOutcome, (PartitionHead, VersionToken)> {
    if can_resume {
        storm_guard.record_store_success(clock.now());
        return ControlFlow::Break(TakeoverOutcome::AlreadyOwner { head, token });
    }
    if head.epoch > prior_epoch {
        storm_guard.record_store_success(clock.now());
        return ControlFlow::Break(TakeoverOutcome::AlreadyTakenOver {
            current: head,
            token,
        });
    }
    ControlFlow::Continue((head, token))
}

async fn load_head_guarded<S: ObjectStore, C: Clock>(
    store: &S,
    partition_id: &str,
    storm_guard: &mut StormGuard,
    clock: &C,
) -> Result<(PartitionHead, VersionToken), CoordError> {
    load_head(store, partition_id).await.inspect_err(|err| {
        record_if_store_outage(err, storm_guard, clock);
    })
}

async fn load_takeover_head<S: ObjectStore, C: Clock>(
    store: &S,
    partition_id: &str,
    storm_guard: &mut StormGuard,
    clock: &C,
    policy: &PrecheckFence<'_>,
) -> Result<(PartitionHead, VersionToken), CoordError> {
    storm_guard.check_allowed(clock.now())?;
    let (head, token) = load_head_guarded(store, partition_id, storm_guard, clock).await?;
    policy.verify_head(&head, &token)?;
    Ok((head, token))
}

async fn ensure_owner_expired<S: ObjectStore, C: Clock>(
    store: &S,
    head: &PartitionHead,
    tracker: &mut LivenessTracker,
    storm_guard: &mut StormGuard,
    clock: &C,
) -> Result<(), CoordError> {
    match tracker
        .poll_live_incarnation(store, &head.owner, clock)
        .await
    {
        Ok(Some(incarnation)) if head.owner_is_live(incarnation) => {
            storm_guard.record_store_success(clock.now());
            Err(CoordError::OwnerStillLive {
                owner: head.owner.clone(),
            })
        }
        Ok(_) => Ok(()),
        Err(err) => {
            record_if_store_outage(&err, storm_guard, clock);
            Err(err)
        }
    }
}

pub(crate) fn record_if_store_outage<C: Clock>(
    err: &CoordError,
    storm_guard: &mut StormGuard,
    clock: &C,
) {
    if is_coord_outage(err) {
        storm_guard.record_store_failure(clock.now());
    }
}
