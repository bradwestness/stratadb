//! Binds a sealed recovery checkpoint to the verified startup commit and live journal.

use std::{collections::BTreeMap, future::Future};

use bytes::Bytes;
use strata_substrate::{Epoch, LogDevice, LogEntry, LogPoint, LogReplayAnchor};

use crate::coord::{PartitionHead, head::SealedRecoveryAnchor};
use crate::repl::replica_replay::confirmed_anchor;
use crate::repl::{MAX_FENCED_RESTORE_ENTRIES, PartitionOwner, ReplError};

use super::archive_barrier::{ArchiveBarrier, ArchiveBarrierGuard};
use super::{ReclaimedOwnerStartup, ReplicaInner, ReplicaState, sync_meta_inner};

pub(crate) struct ReclaimedStartupCommit<'a> {
    pub(crate) head: &'a PartitionHead,
    pub(crate) anchor: &'a LogReplayAnchor,
    pub(crate) expiration: &'a LogEntry,
    pub(crate) witness: &'a LogEntry,
    pub(crate) sealed_digest: Option<[u8; 32]>,
    pub(crate) max_promise: Epoch,
}

pub(in crate::repl) struct ReclaimedCheckpoint {
    anchor: LogReplayAnchor,
    generation: u64,
    digest: [u8; 32],
}

pub(crate) struct VerifiedLiveCut {
    pub(crate) cut: SealedRecoveryAnchor,
    pub(crate) context: Bytes,
    pub(crate) witness: LogPoint,
}

impl VerifiedLiveCut {
    fn advances_committed_base(&self, state: &ReplicaInner) -> bool {
        state.replay_point().position < self.cut.point.position
            && self.cut.point.position < self.witness.position
            && self.witness.position <= state.commit_index
            && state.point_at(self.cut.point.position) == Some(self.cut.point)
            && state.point_at(self.witness.position) == Some(self.witness)
    }
}

struct PendingCut {
    cut: SealedRecoveryAnchor,
    witness: LogPoint,
    barrier: LogPoint,
    generation: u64,
}

/// Evidence for capture results that can still be published from the current base.
#[derive(Default)]
pub(in crate::repl) struct PendingReclaimedCuts {
    cuts: BTreeMap<Bytes, PendingCut>,
    pub(super) barrier: ArchiveBarrier,
}

impl PartitionOwner {
    pub(crate) async fn stage_verified_live_cut(
        &self,
        log: &impl LogDevice,
        source: &LogReplayAnchor,
        proof: VerifiedLiveCut,
    ) -> Result<Option<ArchiveBarrierGuard>, ReplError> {
        self.local_replica
            .stage_verified_live_cut(
                log,
                &self.head,
                source,
                proof,
                self.staged_archive.is_some(),
            )
            .await
    }
}

impl ReplicaState {
    pub(in crate::repl) async fn stage_verified_live_cut(
        &self,
        log: &impl LogDevice,
        head: &PartitionHead,
        source: &LogReplayAnchor,
        proof: VerifiedLiveCut,
        has_staged_archive: bool,
    ) -> Result<Option<ArchiveBarrierGuard>, ReplError> {
        let barrier = head
            .owner_history
            .get(&head.epoch.0)
            .and_then(|entry| entry.first_position)
            .map(|position| LogPoint {
                position,
                epoch: head.epoch,
            })
            .ok_or(ReplError::ReplayAnchorChanged)?;
        let mut state = self.inner.lock().await;
        if head.partition_id != self.partition_id()
            || state.promised_epoch() != head.epoch
            || state.needs_resync()
            || !matches_startup_anchor(&state, source)
            || !proof.advances_committed_base(&state)
            || barrier.position > state.commit_index
        {
            return Err(ReplError::ReplayAnchorChanged);
        }
        let pending = &mut state.pending_reclaimed_cuts;
        let guard = pending.barrier.cut_guard(
            head.epoch,
            proof.cut.point.position,
            barrier.position,
            has_staged_archive || head.a5_archive_mode().requires_shared_receipt(),
        )?;
        if pending.cuts.len() >= MAX_FENCED_RESTORE_ENTRIES
            && !pending.cuts.contains_key(&proof.context)
        {
            return Err(ReplError::InvalidRequest(
                "too many pending journal cuts".into(),
            ));
        }
        with_startup_anchor(log, head.epoch, source, || {
            pending.cuts.insert(
                proof.context,
                PendingCut {
                    cut: proof.cut,
                    witness: proof.witness,
                    barrier,
                    generation: head.generation,
                },
            );
        })?;
        Ok(guard)
    }

    /// Returns the matching live anchor for a reclaimed startup, if a prefix was removed.
    pub(crate) async fn reclaimed_startup_anchor(
        &self,
        log: &impl LogDevice,
    ) -> Result<Option<LogReplayAnchor>, ReplError> {
        let state = self.inner.lock().await;
        let anchor = confirmed_anchor(log)?;
        if state.replay_point().position.0 == 0
            && anchor
                .as_ref()
                .is_none_or(|anchor| anchor.base.point.position.0 == 0)
        {
            return Ok(None);
        }
        anchor
            .filter(|anchor| matches_startup_anchor(&state, anchor))
            .map(Some)
            .ok_or(ReplError::ReplayAnchorChanged)
    }

    /// Publishes the proved commit and its sealed checkpoint in the same guarded journal view.
    pub(crate) async fn install_reclaimed_startup_commit<R: From<ReplError>>(
        &self,
        log: &impl LogDevice,
        proof: ReclaimedStartupCommit<'_>,
        confirm_head: impl Future<Output = Result<(), R>>,
    ) -> Result<(), R> {
        let mut state = self.inner.lock().await;
        let promised_epoch = state.promised_epoch();
        if promised_epoch > proof.max_promise {
            return Err(ReplError::Fenced { promised_epoch }.into());
        }
        if proof.head.partition_id != self.partition_id()
            || proof.witness.epoch > promised_epoch
            || state.needs_resync()
            || !matches_startup_anchor(&state, proof.anchor)
            || state.entries.get(&proof.expiration.position) != Some(proof.expiration)
            || state.entries.get(&proof.witness.position) != Some(proof.witness)
        {
            return Err(ReplError::ReplayAnchorChanged.into());
        }
        with_startup_anchor(log, promised_epoch, proof.anchor, || {})?;
        confirm_head.await?;
        with_startup_anchor(log, promised_epoch, proof.anchor, || {
            state.commit_index = state.commit_index.max(proof.witness.position);
            state.reclaimed_checkpoint = proof.sealed_digest.map(|digest| ReclaimedCheckpoint {
                anchor: proof.anchor.clone(),
                generation: proof.head.generation,
                digest,
            });
        })?;
        Ok(())
    }

    /// Returns the sealed checkpoint installed at this exact reclaimed point for the pinned scope.
    /// Recovery still needs to verify head authority and every retained committed entry it replays.
    pub async fn verified_reclaimed_checkpoint(
        &self,
        log: &impl LogDevice,
        head: &PartitionHead,
        point: LogPoint,
    ) -> Result<Option<SealedRecoveryAnchor>, ReplError> {
        if head.partition_id != self.partition_id() {
            return Ok(None);
        }
        let state = self.inner.lock().await;
        let Some(checkpoint) = &state.reclaimed_checkpoint else {
            return Ok(None);
        };
        if checkpoint.generation != head.generation || checkpoint.anchor.base.point != point {
            return Ok(None);
        }
        if state.needs_resync()
            || state.commit_index < point.position
            || !matches_startup_anchor(&state, &checkpoint.anchor)
        {
            return Err(ReplError::ReplayAnchorChanged);
        }
        with_startup_anchor(log, state.promised_epoch(), &checkpoint.anchor, || {})?;
        Ok(Some(SealedRecoveryAnchor {
            point,
            digest: checkpoint.digest,
        }))
    }
}

impl ReplicaInner {
    /// Promotes a captured proof only when that exact base was durably published
    /// as an oldest-first trim on the same attachment, without a reset.
    pub(in crate::repl) async fn adopt_reclaimed_proof(
        &mut self,
        log: &impl LogDevice,
        observed: &LogReplayAnchor,
    ) -> Result<(), ReplError> {
        let proof = observed
            .base
            .context
            .as_ref()
            .and_then(|bytes| self.pending_reclaimed_cuts.cuts.get(bytes))
            .filter(|proof| {
                observed.reset_count == self.reset_count
                    && observed.base.point == proof.cut.point
                    && self.commit_index >= proof.witness.position.max(proof.barrier.position)
                    && self.point_at(proof.cut.point.position) == Some(proof.cut.point)
                    && self.point_at(proof.witness.position) == Some(proof.witness)
            });
        let Some(proof) = proof else {
            self.pending_reclaimed_cuts.cuts.clear();
            self.reclaimed_checkpoint = None;
            self.reclaimed_owner_startup = None;
            return Ok(());
        };
        let installed = ReclaimedCheckpoint {
            anchor: observed.clone(),
            generation: proof.generation,
            digest: proof.cut.digest,
        };
        let owner =
            ReclaimedOwnerStartup::from_live_cut(observed.clone(), proof.generation, proof.barrier);
        let promise = sync_meta_inner(log, self).await?;
        with_startup_anchor(log, promise, observed, || {
            self.pending_reclaimed_cuts.cuts.clear();
            self.reclaimed_checkpoint = Some(installed);
            self.reclaimed_owner_startup = Some(owner);
        })
    }
}

fn matches_startup_anchor(state: &ReplicaInner, anchor: &LogReplayAnchor) -> bool {
    state.replay_incarnation.as_ref() == Some(&anchor.incarnation)
        && state.matches_replay_anchor(anchor)
}

fn with_startup_anchor(
    log: &impl LogDevice,
    promised_epoch: Epoch,
    expected: &LogReplayAnchor,
    apply: impl FnOnce(),
) -> Result<(), ReplError> {
    let checked = log.with_promised_replay_anchor(promised_epoch, |anchor| {
        if anchor.as_ref() != Some(expected) {
            return false;
        }
        apply();
        true
    })?;
    if checked == Some(true) {
        return Ok(());
    }
    Err(ReplError::ReplayAnchorChanged)
}
