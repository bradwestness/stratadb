//! Binds a sealed recovery checkpoint to the verified startup commit and live journal.

use std::future::Future;

use strata_substrate::{Epoch, LogDevice, LogEntry, LogPoint, LogReplayAnchor};

use crate::coord::{PartitionHead, head::SealedRecoveryAnchor};
use crate::repl::ReplError;
use crate::repl::replica_replay::confirmed_anchor;

use super::{ReplicaInner, ReplicaState};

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

impl ReplicaState {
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
