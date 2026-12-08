//! Preference-staggered, fenced partition takeover over conditional object-store CAS
//! with durable local `promised_epoch` fencing (`A1`), create-only archive fences (`A6`),
//! and storm-guard protection.

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use rand::RngCore;
use serde::Serialize;
use strata_substrate::{
    Clock, Env, Epoch, LogDevice, ObjectStore, PutMode, ReplicaMeta, StoreError, VersionToken,
};

use super::error::{CoordError, MAX_COORD_JSON_BYTES, validate_segment_id};
use super::head::{
    ArchiveFenceRef, HeadCasOutcome, PartitionHead, archive_fence_path, cas_update_head, load_head,
    validate_takeover_fence,
};
use super::liveness::{LivenessRecord, LivenessTracker};
use super::storm_guard::StormGuard;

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

#[derive(Serialize)]
struct ArchiveFenceRecord<'a> {
    survivor_node: &'a str,
    next_seq: u64,
    fenced_by: &'a str,
    epoch: u64,
}

/// Places a create-only archive fence object for a dead degraded RF-1 survivor (`A6`).
pub async fn place_archive_fence<S: ObjectStore>(
    store: &S,
    partition_id: &str,
    fence: &ArchiveFenceRef,
    claimed_by: &str,
    new_epoch: Epoch,
) -> Result<(), CoordError> {
    validate_segment_id(claimed_by)?;
    if new_epoch.0 == 0 {
        return Err(CoordError::InvalidTransition(
            "archive fence epoch must be >= 1".to_owned(),
        ));
    }
    let path = archive_fence_path(partition_id, &fence.survivor_node, fence.next_seq)?;
    let record = ArchiveFenceRecord {
        survivor_node: &fence.survivor_node,
        next_seq: fence.next_seq,
        fenced_by: claimed_by,
        epoch: new_epoch.0,
    };
    let encoded = serde_json::to_vec(&record)
        .map_err(|e| CoordError::Codec(format!("encode archive fence: {e}")))?;
    if encoded.len() > MAX_COORD_JSON_BYTES {
        return Err(CoordError::Codec(format!(
            "archive fence exceeds {MAX_COORD_JSON_BYTES} bytes"
        )));
    }
    let body = Bytes::from(encoded);
    match store.put(&path, body, PutMode::Create).await {
        Ok(_) | Err(StoreError::AlreadyExists(_)) => Ok(()),
        Err(StoreError::Indeterminate(msg)) => store
            .head(&path)
            .await
            .map(|_| ())
            .map_err(|_| CoordError::AmbiguousWrite(msg)),
        Err(err) => Err(CoordError::Store(err)),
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
    validate_segment_id(self_node_id)?;
    validate_segment_id(partition_id)?;
    if let Some(ref fence_ref) = archive_fence {
        validate_segment_id(&fence_ref.survivor_node)?;
    }

    let clock = env.clock();
    let store = env.primary_store();
    storm_guard.check_allowed(clock.now())?;

    let (initial_head, initial_token) =
        load_head_guarded(store, partition_id, storm_guard, clock).await?;
    if initial_head.owner == self_node_id {
        storm_guard.record_store_success(clock.now());
        return Ok(TakeoverOutcome::AlreadyOwner {
            head: initial_head,
            token: initial_token,
        });
    }
    validate_takeover_fence(&initial_head, archive_fence.as_ref())?;

    ensure_owner_expired(store, &initial_head.owner, tracker, storm_guard, clock).await?;

    let old_owner_zone = tracker
        .peer(&initial_head.owner)
        .map(|p| p.record.zone.as_str());
    let live_peers = tracker.live_peers(clock.now());
    let delay = stagger_delay_for(
        self_node_id,
        &initial_head,
        old_owner_zone,
        &live_peers,
        base_stagger,
    );
    if !delay.is_zero() {
        clock.sleep(delay).await;
    }

    storm_guard.check_allowed(clock.now())?;
    let (head, token) = load_head_guarded(store, partition_id, storm_guard, clock).await?;
    if head.owner == self_node_id {
        storm_guard.record_store_success(clock.now());
        return Ok(TakeoverOutcome::AlreadyOwner { head, token });
    }
    if head.epoch > initial_head.epoch {
        storm_guard.record_store_success(clock.now());
        return Ok(TakeoverOutcome::AlreadyTakenOver {
            current: head,
            token,
        });
    }
    validate_takeover_fence(&head, archive_fence.as_ref())?;
    ensure_owner_expired(store, &head.owner, tracker, storm_guard, clock).await?;

    let write_nonce = env.with_rng(RngCore::next_u64);
    let proposed = head.next_takeover(self_node_id, write_nonce, archive_fence)?;
    let next_epoch = proposed.epoch;

    fence_local_promised_epoch(env, next_epoch).await?;

    storm_guard.record_takeover_attempt(clock.now());

    if let Some(ref fence_ref) = proposed.archive_fence
        && let Err(err) =
            place_archive_fence(store, partition_id, fence_ref, self_node_id, next_epoch).await
    {
        record_if_store_outage(&err, storm_guard, clock);
        return Err(err);
    }

    match cas_update_head(store, &token, &proposed).await {
        Ok(HeadCasOutcome::Committed { head, token }) => {
            storm_guard.record_store_success(clock.now());
            Ok(TakeoverOutcome::Won { head, token })
        }
        Ok(HeadCasOutcome::Conflict { current, token }) => {
            storm_guard.record_store_success(clock.now());
            Ok(TakeoverOutcome::LostRace { current, token })
        }
        Err(err) => {
            record_if_store_outage(&err, storm_guard, clock);
            Err(err)
        }
    }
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

async fn ensure_owner_expired<S: ObjectStore, C: Clock>(
    store: &S,
    owner: &str,
    tracker: &mut LivenessTracker,
    storm_guard: &mut StormGuard,
    clock: &C,
) -> Result<(), CoordError> {
    match tracker.poll_node(store, owner, clock).await {
        Ok(true) => {
            storm_guard.record_store_success(clock.now());
            Err(CoordError::OwnerStillLive {
                owner: owner.to_owned(),
            })
        }
        Ok(false) => Ok(()),
        Err(err) => {
            record_if_store_outage(&err, storm_guard, clock);
            Err(err)
        }
    }
}

fn record_if_store_outage<C: Clock>(err: &CoordError, storm_guard: &mut StormGuard, clock: &C) {
    if matches!(
        err,
        CoordError::Store(StoreError::Unavailable(_) | StoreError::Indeterminate(_))
            | CoordError::AmbiguousWrite(_)
    ) {
        storm_guard.record_store_failure(clock.now());
    }
}
