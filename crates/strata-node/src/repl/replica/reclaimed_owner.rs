//! Binds a reclaimed owner's prior-quorum witness to its verified startup journal.

use std::cmp::Ordering;

use strata_substrate::{LogDevice, LogEntry, LogPoint, LogReplayAnchor, ReplicaMeta};

use crate::archive::ArchiveIncarnation;
use crate::coord::{PartitionHead, RetentionClass};

use super::{ReplicaInner, ReplicaState, resync_from_log_inner};
use crate::repl::{LogRecord, ReplError};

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
    /// Rechecks the admitted reclaimed prefix before archive reconciliation.
    pub(in crate::repl) async fn verified_owner_replay_cut(
        &self,
        log: &impl LogDevice,
        generation: u64,
    ) -> Result<LogPoint, ReplError> {
        let mut state = self.inner.lock().await;
        resync_from_log_inner(log, &mut state).await?;
        let cut = state.replay_point();
        if cut.position.0 == 0 {
            return Ok(cut);
        }
        let proof = state
            .reclaimed_owner_startup
            .as_ref()
            .filter(|proof| proof.generation == generation)
            .ok_or(ReplError::ReplayAnchorChanged)?;
        if state.commit_index < cut.position
            || !state.matches_replay_anchor(&proof.anchor)
            || !proof.matches_live_anchor(log, &state)?
        {
            return Err(ReplError::ReplayAnchorChanged);
        }
        Ok(cut)
    }

    /// Records the published barrier identified in the verified startup head.
    /// The caller has verified the exact cut and installed a commit beyond it.
    pub(crate) async fn record_reclaimed_owner_startup(
        &self,
        log: &impl LogDevice,
        anchor: LogReplayAnchor,
        head: &PartitionHead,
        barrier: Option<LogPoint>,
        verified_staged_barrier: Option<LogPoint>,
    ) -> Result<bool, ReplError> {
        let mut state = self.inner.lock().await;
        resync_from_log_inner(log, &mut state).await?;
        if !state.matches_replay_anchor(&anchor) {
            return Err(ReplError::ReplayAnchorChanged);
        }
        let staged_archive = verified_staged_barrier
            .filter(|verified| {
                Some(*verified) == barrier
                    && Some(*verified) == head.covered_staged_activation_barrier(anchor.base.point)
            })
            .map(|_| StagedBarrierArchive::from_head(head));
        let mut witness = ReclaimedOwnerStartup {
            anchor,
            generation: head.generation,
            barrier,
            staged_archive,
        };
        let verified = witness.proves_barrier(log, &state)?;
        if !verified {
            witness.barrier = None;
        }
        let intact = verified && state.is_witness_complete();
        state.reclaimed_owner_startup = Some(witness);
        Ok(intact)
    }

    pub(in crate::repl) async fn has_reclaimed_owner_startup(&self) -> bool {
        self.inner.lock().await.reclaimed_owner_startup.is_some()
    }

    /// Rechecks whether the admitted journal still proves the published owner barrier.
    /// The caller must identify the barrier from the partition head and its owner history.
    pub async fn confirms_reclaimed_owner_barrier(
        &self,
        log: &impl LogDevice,
        generation: u64,
        barrier: LogPoint,
    ) -> Result<bool, ReplError> {
        let mut state = self.inner.lock().await;
        resync_from_log_inner(log, &mut state).await?;
        match &state.reclaimed_owner_startup {
            Some(witness)
                if witness.generation == generation && witness.barrier == Some(barrier) =>
            {
                witness.still_intact(log, &state)
            }
            _ => Ok(false),
        }
    }
}

impl ReplicaInner {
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

    fn still_intact(&self, log: &impl LogDevice, state: &ReplicaInner) -> Result<bool, ReplError> {
        Ok(state.is_witness_complete() && self.proves_barrier(log, state)?)
    }

    fn proves_barrier(
        &self,
        log: &impl LogDevice,
        state: &ReplicaInner,
    ) -> Result<bool, ReplError> {
        let Some(barrier) = self.barrier else {
            return Ok(false);
        };
        Ok(self.covers_committed_prefix(state, barrier) && self.matches_live_anchor(log, state)?)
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
        Ok(
            log.with_promised_replay_anchor(state.promised_epoch(), |current| {
                current.as_ref() == Some(&self.anchor)
            })? == Some(true),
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
