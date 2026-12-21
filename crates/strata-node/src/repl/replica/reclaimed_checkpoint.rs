//! Binds a sealed recovery checkpoint to the verified startup commit and live journal.

use std::sync::atomic::{AtomicBool, Ordering};
use std::{collections::BTreeMap, future::Future, sync::Arc};

use bytes::Bytes;
use strata_substrate::{Epoch, LogDevice, LogEntry, LogPoint, LogReplayAnchor};

use crate::coord::{PartitionHead, head::SealedRecoveryAnchor};
use crate::repl::replica_replay::{confirmed_anchor, with_cutover_anchor};
use crate::repl::{JournalCutOwner, MAX_FENCED_RESTORE_ENTRIES, ReplError};

use super::archive_barrier::{ArchiveBarrier, ArchiveBarrierGuard, ArchiveCutBarrier};
use super::reclaimed_owner::StagedBarrierArchive;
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
    pub(crate) staged_barrier: Option<LogPoint>,
    pub(crate) attempt: Option<Arc<AtomicBool>>,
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
    staged_archive: Option<StagedBarrierArchive>,
    attempt: Option<Arc<AtomicBool>>,
}

impl PendingCut {
    fn is_abandoned(&self) -> bool {
        self.attempt
            .as_ref()
            .is_some_and(|attempt| attempt.load(Ordering::Acquire))
    }
}

/// Evidence for capture results that can still be published from the current base.
#[derive(Default)]
pub(in crate::repl) struct PendingReclaimedCuts {
    cuts: BTreeMap<Bytes, PendingCut>,
    pub(super) barrier: ArchiveBarrier,
}

impl PendingReclaimedCuts {
    fn insert(&mut self, context: Bytes, mut cut: PendingCut) {
        if let Some(existing) = self.cuts.get(&context)
            && !belongs_to_attempt(existing, cut.attempt.as_ref())
        {
            // Another observer can still publish these same bytes.
            cut.attempt = None;
        }
        self.cuts.insert(context, cut);
    }

    fn prune_abandoned(&mut self) {
        self.cuts.retain(|_, cut| !cut.is_abandoned());
    }
}

fn belongs_to_attempt(cut: &PendingCut, attempt: Option<&Arc<AtomicBool>>) -> bool {
    cut.attempt
        .as_ref()
        .zip(attempt)
        .is_some_and(|(left, right)| Arc::ptr_eq(left, right))
}

impl JournalCutOwner {
    pub(crate) async fn stage_verified_live_cut(
        &self,
        log: &impl LogDevice,
        source: &LogReplayAnchor,
        mut proof: VerifiedLiveCut,
    ) -> Result<Option<ArchiveBarrierGuard>, ReplError> {
        proof.attempt = self.attempt.clone();
        self.replica
            .stage_verified_live_cut(
                log,
                &self.head,
                source,
                proof,
                self.staged_archive.is_some(),
            )
            .await
    }

    /// Marks this live attempt's evidence for removal without waiting on replica I/O.
    /// Call after the publisher confirms no cut was committed or can still be committed.
    pub fn discard_unpublished_cut(&self) {
        if let Some(attempt) = &self.attempt {
            attempt.store(true, Ordering::Release);
        }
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
        pending.prune_abandoned();
        let mode = cut_barrier_mode(head, &proof, has_staged_archive)?;
        let staged_archive = matches!(mode, ArchiveCutBarrier::VerifiedStaged)
            .then(|| StagedBarrierArchive::from_head(head));
        let guard = pending.barrier.cut_guard(
            head.epoch,
            proof.cut.point.position,
            barrier.position,
            mode,
        )?;
        if pending.cuts.len() >= MAX_FENCED_RESTORE_ENTRIES
            && !pending.cuts.contains_key(&proof.context)
        {
            return Err(ReplError::InvalidRequest(
                "too many pending journal cuts".into(),
            ));
        }
        with_startup_anchor(log, head.epoch, source, || {
            pending.insert(
                proof.context,
                PendingCut {
                    cut: proof.cut,
                    witness: proof.witness,
                    barrier,
                    generation: head.generation,
                    staged_archive,
                    attempt: proof.attempt,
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
        state.reclaimed_anchor(confirmed_anchor(log)?)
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
        let Some(checkpoint) = state.checkpoint_at(head, point)? else {
            return Ok(None);
        };
        with_startup_anchor(log, state.promised_epoch(), &checkpoint.anchor, || {})?;
        Ok(Some(checkpoint.sealed_cut()))
    }

    /// Binds the checkpoint to the current attachment and the attempted owner's durable promise.
    pub(in crate::repl) async fn reclaimed_cutover_checkpoint(
        &self,
        log: &impl LogDevice,
        head: &PartitionHead,
    ) -> Result<Option<(LogReplayAnchor, SealedRecoveryAnchor)>, ReplError> {
        let state = self.inner.lock().await;
        with_cutover_anchor(log, head.epoch, |live| {
            let Some(anchor) = state.reclaimed_anchor(live)? else {
                return Ok(None);
            };
            let checkpoint = state
                .checkpoint_at(head, anchor.base.point)?
                .ok_or_else(|| {
                    ReplError::InvalidRequest(
                        "shared A5 cutover requires a verified journal checkpoint".into(),
                    )
                })?;
            Ok(Some((anchor, checkpoint.sealed_cut())))
        })
        .await
    }
}

impl ReclaimedCheckpoint {
    fn sealed_cut(&self) -> SealedRecoveryAnchor {
        SealedRecoveryAnchor {
            point: self.anchor.base.point,
            digest: self.digest,
        }
    }
}

impl ReplicaInner {
    pub(super) fn reclaimed_checkpoint_digest(
        &self,
        head: &PartitionHead,
        point: LogPoint,
    ) -> Result<Option<[u8; 32]>, ReplError> {
        Ok(self
            .checkpoint_at(head, point)?
            .map(|checkpoint| checkpoint.digest))
    }

    fn pending_cut_at(&self, observed: &LogReplayAnchor) -> Option<&PendingCut> {
        let bytes = observed.base.context.as_ref()?;
        self.pending_reclaimed_cuts.cuts.get(bytes).filter(|proof| {
            !proof.is_abandoned()
                && Some(&observed.incarnation) == self.replay_incarnation.as_ref()
                && observed.reset_count == self.reset_count
                && observed.base.point == proof.cut.point
                && self.commit_index >= proof.witness.position.max(proof.barrier.position)
                && self.point_at(proof.cut.point.position) == Some(proof.cut.point)
                && self.point_at(proof.witness.position) == Some(proof.witness)
        })
    }

    pub(in crate::repl) fn admits_staged_replacement(&self, observed: &LogReplayAnchor) -> bool {
        let Some(proof) = self.pending_cut_at(observed) else {
            return false;
        };
        let Some(archive) = &proof.staged_archive else {
            return false;
        };
        self.reclaimed_owner_startup
            .as_ref()
            .is_some_and(|owner| owner.matches_staged_cut(proof.generation, proof.barrier, archive))
    }

    fn reclaimed_anchor(
        &self,
        live: Option<LogReplayAnchor>,
    ) -> Result<Option<LogReplayAnchor>, ReplError> {
        if self.replay_point().position.0 == 0
            && live
                .as_ref()
                .is_none_or(|anchor| anchor.base.point.position.0 == 0)
        {
            return Ok(None);
        }
        live.filter(|anchor| matches_startup_anchor(self, anchor))
            .map(Some)
            .ok_or(ReplError::ReplayAnchorChanged)
    }

    fn checkpoint_at(
        &self,
        head: &PartitionHead,
        point: LogPoint,
    ) -> Result<Option<&ReclaimedCheckpoint>, ReplError> {
        let Some(checkpoint) = self.reclaimed_checkpoint.as_ref().filter(|checkpoint| {
            checkpoint.generation == head.generation && checkpoint.anchor.base.point == point
        }) else {
            return Ok(None);
        };
        if self.needs_resync()
            || self.commit_index < point.position
            || !matches_startup_anchor(self, &checkpoint.anchor)
        {
            return Err(ReplError::ReplayAnchorChanged);
        }
        Ok(Some(checkpoint))
    }

    /// Promotes a captured proof only when that exact base was durably published
    /// as an oldest-first trim on the same attachment, without a reset.
    pub(in crate::repl) async fn adopt_reclaimed_proof(
        &mut self,
        log: &impl LogDevice,
        observed: &LogReplayAnchor,
    ) -> Result<(), ReplError> {
        let Some(proof) = self.pending_cut_at(observed) else {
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
        let owner = ReclaimedOwnerStartup::from_live_cut(
            observed.clone(),
            proof.generation,
            proof.barrier,
            proof.staged_archive.clone(),
        );
        let promise = sync_meta_inner(log, self).await?;
        with_startup_anchor(log, promise, observed, || {
            self.pending_reclaimed_cuts.cuts.clear();
            self.reclaimed_checkpoint = Some(installed);
            self.reclaimed_owner_startup = Some(owner);
        })
    }
}

fn cut_barrier_mode(
    head: &PartitionHead,
    proof: &VerifiedLiveCut,
    has_staged_archive: bool,
) -> Result<ArchiveCutBarrier, ReplError> {
    if let Some(barrier) = proof.staged_barrier {
        if has_staged_archive
            && head.covered_staged_activation_barrier(proof.cut.point) == Some(barrier)
            && head.acknowledged_a5_position() >= Some(proof.witness.position)
        {
            return Ok(ArchiveCutBarrier::VerifiedStaged);
        }
        return Err(ReplError::ReplayAnchorChanged);
    }
    if has_staged_archive || head.a5_archive_mode().requires_shared_receipt() {
        Ok(ArchiveCutBarrier::Retain)
    } else {
        Ok(ArchiveCutBarrier::Unstaged)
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

#[cfg(test)]
mod tests {
    use strata_substrate::{LogPosition, VersionToken, memory::MemoryLogDevice};

    use super::*;

    fn pending(attempt: Option<Arc<AtomicBool>>) -> PendingCut {
        PendingCut {
            cut: SealedRecoveryAnchor {
                point: LogPoint::default(),
                digest: [0; 32],
            },
            witness: LogPoint::default(),
            barrier: LogPoint::default(),
            generation: 1,
            staged_archive: None,
            attempt,
        }
    }

    #[tokio::test]
    async fn abandoning_a_cut_marks_only_its_evidence_while_the_replica_is_locked() {
        let log = MemoryLogDevice::default();
        let replica = Arc::new(ReplicaState::open("p0", &log).await.unwrap());
        let owner = JournalCutOwner {
            head: PartitionHead::initial("p0", "owner", ["owner".into()].into(), 1).unwrap(),
            token: VersionToken::new("owner"),
            replica: Arc::clone(&replica),
            committed: LogPosition(0),
            ready: true,
            allow_acknowledgement_advance: true,
            verified_quorum_tip: None,
            staged_archive: None,
            attempt: Some(Arc::default()),
            verified_pin: None,
        };
        let mut state = replica.inner.lock().await;
        let cuts = &mut state.pending_reclaimed_cuts;
        let second = Arc::default();
        let one = Bytes::from_static(b"first");
        let two = Bytes::from_static(b"second");
        cuts.insert(one.clone(), pending(owner.attempt.clone()));
        cuts.insert(two.clone(), pending(Some(Arc::clone(&second))));

        owner.discard_unpublished_cut();
        assert!(cuts.cuts[&one].is_abandoned());
        cuts.prune_abandoned();
        assert!(!cuts.cuts.contains_key(&one));
        assert!(cuts.cuts.contains_key(&two));
    }

    #[test]
    fn aborting_a_live_cut_keeps_evidence_held_by_another_observer() {
        let mut cuts = PendingReclaimedCuts::default();
        let first = Arc::new(AtomicBool::new(false));
        let second = Arc::new(AtomicBool::new(false));
        for observer in [None, Some(second)] {
            first.store(false, Ordering::Release);
            let context = Bytes::from_static(b"shared");
            cuts.insert(context.clone(), pending(observer));
            cuts.insert(context.clone(), pending(Some(Arc::clone(&first))));
            first.store(true, Ordering::Release);
            cuts.prune_abandoned();
            assert!(cuts.cuts.remove(&context).is_some());
        }
    }
}
