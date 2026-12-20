//! Binds a reclaimed owner's prior-quorum witness to its verified startup journal.

use std::cmp::Ordering;
use std::time::Duration;

use strata_substrate::{
    Clock, Env, Epoch, LogDevice, LogEntry, LogPoint, LogReplayAnchor, ReplicaMeta,
};

use crate::archive::ArchiveIncarnation;
use crate::coord::{PartitionHead, RetentionClass};
use crate::repl::replica_replay::try_resync_from_log_inner;

use super::{ReplicaInner, ReplicaState, resync_from_log_inner};
use crate::repl::{LogRecord, ReplError};

const REPLAY_GUARD_RETRY_DELAY: Duration = Duration::from_millis(10);
const REPLAY_GUARD_RETRY_BUDGET: Duration = Duration::from_millis(250);

#[derive(Default, PartialEq, Eq)]
pub(in crate::repl) struct VerifiedOwnerReplayCut {
    pub(in crate::repl) point: LogPoint,
    pub(in crate::repl) digest: Option<[u8; 32]>,
}

#[derive(Clone)]
pub(in crate::repl) struct ReclaimedOwnerStartup {
    anchor: LogReplayAnchor,
    generation: u64,
    barrier: Option<LogPoint>,
    staged_archive: Option<StagedBarrierArchive>,
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct StagedBarrierArchive {
    uploader: ArchiveIncarnation,
    retention: RetentionClass,
}

impl StagedBarrierArchive {
    pub(super) fn from_head(head: &PartitionHead) -> Self {
        Self {
            uploader: ArchiveIncarnation {
                node_id: head.owner.clone(),
                node_epoch: head.owner_node_epoch,
            },
            retention: head.retention_class,
        }
    }

    fn matches(&self, head: &PartitionHead) -> bool {
        self.uploader.node_id == head.owner
            && self.uploader.node_epoch == head.owner_node_epoch
            && self.retention == head.retention_class
    }
}

impl ReplicaState {
    /// Rechecks the admitted reclaimed prefix and its optional sealed digest.
    pub(in crate::repl) async fn verified_owner_replay_cut(
        &self,
        log: &impl LogDevice,
        clock: &impl Clock,
        head: &PartitionHead,
    ) -> Result<VerifiedOwnerReplayCut, ReplError> {
        retry_busy_replay_guard(clock, || self.check_owner_replay_cut(log, head))
            .await?
            .ok_or(ReplError::ReplayAnchorUnavailable)
    }

    async fn check_owner_replay_cut(
        &self,
        log: &impl LogDevice,
        head: &PartitionHead,
    ) -> Result<Option<VerifiedOwnerReplayCut>, ReplError> {
        let mut state = self.inner.lock().await;
        if !resync_reclaimed_owner(log, &mut state, head.epoch).await? {
            return Ok(None);
        }
        let point = state.replay_point();
        if point.position.0 == 0 {
            return Ok(Some(VerifiedOwnerReplayCut {
                point,
                digest: None,
            }));
        }
        let proof = state
            .reclaimed_owner_startup
            .as_ref()
            .filter(|proof| proof.generation == head.generation)
            .ok_or(ReplError::ReplayAnchorChanged)?;
        if head.partition_id != self.partition_id()
            || state.commit_index < point.position
            || !state.matches_replay_anchor(&proof.anchor)
        {
            return Err(ReplError::ReplayAnchorChanged);
        }
        // The replica lock pins the checkpoint while the journal guard confirms the
        // durable promise and full anchor. Both checks are repeated on contention.
        let anchor = proof.anchor.clone();
        match check_owner_anchor(log, &mut state, &anchor, head.epoch).await? {
            Some(true) if state.promised_epoch() == head.epoch => {
                Ok(Some(VerifiedOwnerReplayCut {
                    point,
                    digest: state.reclaimed_checkpoint_digest(head, point)?,
                }))
            }
            Some(_) => Err(ReplError::ReplayAnchorChanged),
            None => Ok(None),
        }
    }

    /// Records the published barrier identified in the verified startup head.
    /// The caller has verified the exact cut and installed a commit beyond it.
    pub(crate) async fn record_reclaimed_owner_startup(
        &self,
        env: &impl Env,
        anchor: LogReplayAnchor,
        head: &PartitionHead,
        barrier: Option<LogPoint>,
        verified_staged_barrier: Option<LogPoint>,
    ) -> Result<bool, ReplError> {
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        let staged_archive = verified_staged_barrier
            .filter(|verified| {
                Some(*verified) == barrier
                    && Some(*verified) == head.covered_staged_activation_barrier(anchor.base.point)
            })
            .map(|_| StagedBarrierArchive::from_head(head));
        let witness = ReclaimedOwnerStartup {
            anchor,
            generation: head.generation,
            barrier,
            staged_archive,
        };
        retry_busy_replay_guard(env.clock(), || {
            self.try_record_reclaimed_owner_startup(log, head.epoch, &witness)
        })
        .await?
        .ok_or(ReplError::ReplayAnchorUnavailable)
    }

    async fn try_record_reclaimed_owner_startup(
        &self,
        log: &impl LogDevice,
        epoch: Epoch,
        witness: &ReclaimedOwnerStartup,
    ) -> Result<Option<bool>, ReplError> {
        let mut state = self.inner.lock().await;
        if !resync_reclaimed_owner(log, &mut state, epoch).await? {
            return Ok(None);
        }
        if !state.matches_replay_anchor(&witness.anchor) {
            return Err(ReplError::ReplayAnchorChanged);
        }
        let Some(anchor_matches) =
            check_owner_anchor(log, &mut state, &witness.anchor, epoch).await?
        else {
            return Ok(None);
        };
        if !anchor_matches {
            return Err(ReplError::ReplayAnchorChanged);
        }
        let mut witness = witness.clone();
        witness.barrier = witness
            .barrier
            .filter(|&barrier| witness.covers_committed_prefix(&state, barrier));
        let intact = witness.barrier.is_some() && state.is_witness_complete();
        state.reclaimed_owner_startup = Some(witness);
        Ok(Some(intact))
    }

    pub(in crate::repl) async fn has_reclaimed_owner_startup(&self) -> bool {
        self.inner.lock().await.reclaimed_owner_startup.is_some()
    }

    /// Rechecks whether the admitted journal still proves the published owner barrier.
    /// The caller must identify the barrier from the partition head and its owner history.
    /// An earlier admission can prove a later barrier if its exact record remains committed.
    pub async fn confirms_reclaimed_owner_barrier(
        &self,
        log: &impl LogDevice,
        generation: u64,
        barrier: LogPoint,
    ) -> Result<bool, ReplError> {
        let mut state = self.inner.lock().await;
        resync_from_log_inner(log, &mut state).await?;
        Ok(state.check_reclaimed_owner_barrier(log, generation, barrier)? == Some(true))
    }

    /// Gives a busy journal time to publish before recovery falls back to prior peers.
    pub(in crate::repl) async fn recover_reclaimed_owner_witness(
        &self,
        log: &impl LogDevice,
        clock: &impl Clock,
        head: &PartitionHead,
        barrier: LogPoint,
    ) -> Result<bool, ReplError> {
        let checked = retry_busy_replay_guard(clock, || {
            self.check_reclaimed_owner_witness(log, head, barrier)
        })
        .await?;
        match checked {
            Some(intact) => Ok(intact),
            None if head.activated => Err(ReplError::ReplayAnchorUnavailable),
            None => Ok(false),
        }
    }

    async fn check_reclaimed_owner_witness(
        &self,
        log: &impl LogDevice,
        head: &PartitionHead,
        barrier: LogPoint,
    ) -> Result<Option<bool>, ReplError> {
        let mut state = self.inner.lock().await;
        if !resync_reclaimed_owner(log, &mut state, head.epoch).await? {
            return Ok(None);
        }
        let Some(witness) = state
            .reclaimed_owner_startup
            .as_ref()
            .filter(|witness| witness.generation == head.generation)
        else {
            return Ok(Some(false));
        };
        let intact = witness.has_complete_barrier(&state, barrier);
        let anchor = witness.anchor.clone();
        Ok(check_owner_anchor(log, &mut state, &anchor, head.epoch)
            .await?
            .map(|matches| matches && intact && state.promised_epoch() == head.epoch))
    }
}

async fn resync_reclaimed_owner(
    log: &impl LogDevice,
    state: &mut ReplicaInner,
    epoch: Epoch,
) -> Result<bool, ReplError> {
    reject_higher_promise(state.promised_epoch(), epoch)?;
    let resynced = try_resync_from_log_inner(log, state).await?;
    reject_higher_promise(state.promised_epoch(), epoch)?;
    Ok(resynced)
}

fn reject_higher_promise(promised_epoch: Epoch, epoch: Epoch) -> Result<(), ReplError> {
    if promised_epoch > epoch {
        return Err(ReplError::Fenced { promised_epoch });
    }
    Ok(())
}

async fn check_owner_anchor(
    log: &impl LogDevice,
    state: &mut ReplicaInner,
    anchor: &LogReplayAnchor,
    epoch: Epoch,
) -> Result<Option<bool>, ReplError> {
    let expected_promise = state.promised_epoch();
    let checked = log.with_promised_replay_anchor(expected_promise, |current| {
        current.as_ref() == Some(anchor)
    })?;
    if checked != Some(false) {
        return Ok(checked);
    }
    // A failed guard conflates a changed attachment or cut with a changed
    // promise. Read both from one confirmed view before observing new metadata.
    let Some((current, metadata)) = log.read_replay_metadata().await? else {
        return Ok(None);
    };
    if current.incarnation != anchor.incarnation {
        return Ok(Some(false));
    }
    if let Some(meta) = metadata {
        state.observe_durable_meta(&meta);
        reject_higher_promise(state.promised_epoch(), epoch)?;
    }
    // Startup can record the prior barrier before fencing at a pending head.
    // If its promise advanced within that limit, recheck under the new promise.
    if &current == anchor && state.promised_epoch() != expected_promise {
        return Ok(None);
    }
    Ok(Some(false))
}

async fn retry_busy_replay_guard<T, F>(
    clock: &impl Clock,
    mut check: impl FnMut() -> F,
) -> Result<Option<T>, ReplError>
where
    F: Future<Output = Result<Option<T>, ReplError>>,
{
    tokio::select! {
        biased;
        () = clock.sleep(REPLAY_GUARD_RETRY_BUDGET) => Ok(None),
        result = async {
            loop {
                if let Some(checked) = check().await? {
                    return Ok(Some(checked));
                }
                clock.sleep(REPLAY_GUARD_RETRY_DELAY).await;
            }
        } => result,
    }
}

impl ReplicaInner {
    fn check_reclaimed_owner_barrier(
        &self,
        log: &impl LogDevice,
        generation: u64,
        barrier: LogPoint,
    ) -> Result<Option<bool>, ReplError> {
        match &self.reclaimed_owner_startup {
            Some(witness) if witness.generation == generation => {
                witness.confirms_barrier(log, self, barrier)
            }
            _ => Ok(Some(false)),
        }
    }

    pub(in crate::repl) fn preserves_covered_owner_barrier(
        &self,
        log: &impl LogDevice,
        generation: Option<u64>,
        last: &LogEntry,
    ) -> Result<bool, ReplError> {
        let Some(witness) = &self.reclaimed_owner_startup else {
            return Ok(false);
        };
        let Some(barrier) = witness.barrier else {
            return Ok(false);
        };
        // The append path already excludes changes to the committed prefix.
        let new_tip = LogPoint {
            position: last.position,
            epoch: last.epoch,
        };
        if generation != Some(witness.generation)
            || barrier.epoch != last.epoch
            || last.epoch >= self.promised_epoch()
            || barrier.position > witness.anchor.base.point.position
            || !witness.covers_committed_prefix(self, barrier)
            || (self.is_witness_complete()
                && !ReplicaMeta::point_ge(new_tip, self.min_witness_point))
        {
            return Ok(false);
        }
        // An unavailable or changed anchor must not turn a previously complete
        // witness into an incomplete one by permanently raising its floor.
        if !witness.matches_live_anchor(log, self)? {
            return Err(ReplError::ReplayAnchorChanged);
        }
        Ok(true)
    }
}

impl ReclaimedOwnerStartup {
    pub(super) fn from_live_cut(
        anchor: LogReplayAnchor,
        generation: u64,
        barrier: LogPoint,
        staged_archive: Option<StagedBarrierArchive>,
    ) -> Self {
        Self {
            anchor,
            generation,
            barrier: Some(barrier),
            staged_archive,
        }
    }

    pub(super) fn matches_staged_cut(
        &self,
        generation: u64,
        barrier: LogPoint,
        archive: &StagedBarrierArchive,
    ) -> bool {
        self.generation == generation
            && self.barrier == Some(barrier)
            && self.staged_archive.as_ref() == Some(archive)
    }

    pub(super) fn staged_read_anchor(
        &self,
        state: &ReplicaInner,
        head: &PartitionHead,
        barrier: LogPoint,
    ) -> Option<&LogReplayAnchor> {
        let cut = self.anchor.base.point;
        if self.generation != head.generation
            || self.barrier != Some(barrier)
            || head.covered_staged_activation_barrier(cut) != Some(barrier)
            || head.acknowledged_a5_position() < Some(cut.position)
            || !self
                .staged_archive
                .as_ref()
                .is_some_and(|proof| proof.matches(head))
        {
            return None;
        }
        (state.is_witness_complete() && self.covers_committed_prefix(state, barrier))
            .then_some(&self.anchor)
    }

    fn confirms_barrier(
        &self,
        log: &impl LogDevice,
        state: &ReplicaInner,
        barrier: LogPoint,
    ) -> Result<Option<bool>, ReplError> {
        if self.has_complete_barrier(state, barrier) {
            return self.check_live_anchor(log, state);
        }
        Ok(Some(false))
    }

    fn has_complete_barrier(&self, state: &ReplicaInner, barrier: LogPoint) -> bool {
        let retained = barrier.position > self.anchor.base.point.position;
        // Only the barrier verified during admission can be proved by the removed prefix.
        (retained || self.barrier == Some(barrier))
            && state.is_witness_complete()
            && self.covers_committed_prefix(state, barrier)
    }

    fn covers_committed_prefix(&self, state: &ReplicaInner, barrier: LogPoint) -> bool {
        let cut = self.anchor.base.point;
        state.matches_replay_anchor(&self.anchor)
            && state.commit_index >= barrier.position.max(cut.position)
            && covers_barrier(state, cut, barrier)
    }

    fn matches_live_anchor(
        &self,
        log: &impl LogDevice,
        state: &ReplicaInner,
    ) -> Result<bool, ReplError> {
        Ok(self.check_live_anchor(log, state)? == Some(true))
    }

    fn check_live_anchor(
        &self,
        log: &impl LogDevice,
        state: &ReplicaInner,
    ) -> Result<Option<bool>, ReplError> {
        Ok(
            log.with_promised_replay_anchor(state.promised_epoch(), |current| {
                current.as_ref() == Some(&self.anchor)
            })?,
        )
    }
}

fn covers_barrier(state: &ReplicaInner, cut: LogPoint, barrier: LogPoint) -> bool {
    match barrier.position.cmp(&cut.position) {
        // The exact-cut fold and published owner history attest to the reclaimed prefix.
        Ordering::Less => barrier.epoch <= cut.epoch,
        Ordering::Equal => barrier.epoch == cut.epoch,
        Ordering::Greater => state.entries.get(&barrier.position).is_some_and(|entry| {
            entry.epoch == barrier.epoch
                && LogRecord::decode(&entry.payload).is_ok_and(|record| {
                    record
                        == LogRecord::Barrier {
                            epoch: barrier.epoch,
                        }
                })
        }),
    }
}
