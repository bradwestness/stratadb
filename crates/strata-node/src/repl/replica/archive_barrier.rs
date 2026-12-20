//! Coordinates staged attachment with releasing a barrier-removing cut to the trim planner.

use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};

use strata_substrate::{Epoch, LogPosition};

use crate::coord::PartitionHead;
use crate::repl::ReplError;

use super::ReplicaState;

const OPEN: u8 = 0;
const STAGED: u8 = 1;
const RELEASED_CUT: u8 = 2;

#[derive(Clone, Debug, Default)]
pub(crate) struct ArchiveBarrierGuard(Arc<AtomicU8>);

impl ArchiveBarrierGuard {
    pub(crate) fn release_cut(&self) -> bool {
        // The planner can retain the encoded context for the rest of the epoch.
        // A release therefore reserves this mode even if the cut is still pending.
        self.reserve(RELEASED_CUT)
    }

    pub(super) fn is_staged(&self) -> bool {
        self.0.load(Ordering::Relaxed) == STAGED
    }

    fn reserve(&self, mode: u8) -> bool {
        match self
            .0
            .compare_exchange(OPEN, mode, Ordering::Relaxed, Ordering::Relaxed)
        {
            Ok(_) => true,
            Err(previous) => previous == mode,
        }
    }
}

#[derive(Default)]
pub(super) struct ArchiveBarrier(Option<(Epoch, ArchiveBarrierGuard)>);

#[derive(Clone, Copy)]
pub(super) enum ArchiveCutBarrier {
    Retain,
    Unstaged,
    VerifiedStaged,
}

impl ArchiveBarrier {
    pub(super) fn protect_staged(&mut self, epoch: Epoch) -> Result<(), ReplError> {
        if self.for_epoch(epoch)?.reserve(STAGED) {
            Ok(())
        } else {
            Err(staged_barrier_released(epoch))
        }
    }

    pub(super) fn for_epoch(&mut self, epoch: Epoch) -> Result<&ArchiveBarrierGuard, ReplError> {
        match &self.0 {
            Some((current, _)) if *current > epoch => return Err(ReplError::ReplayAnchorChanged),
            Some((current, _)) if *current < epoch => self.0 = None,
            _ => {}
        }
        Ok(&self
            .0
            .get_or_insert_with(|| (epoch, ArchiveBarrierGuard::default()))
            .1)
    }

    pub(super) fn cut_guard(
        &mut self,
        epoch: Epoch,
        cut: LogPosition,
        barrier: LogPosition,
        mode: ArchiveCutBarrier,
    ) -> Result<Option<ArchiveBarrierGuard>, ReplError> {
        if cut < barrier {
            return Ok(None);
        }
        let guard = self.for_epoch(epoch)?;
        match mode {
            ArchiveCutBarrier::VerifiedStaged if guard.is_staged() => Ok(None),
            ArchiveCutBarrier::Unstaged if !guard.is_staged() => Ok(Some(guard.clone())),
            _ => Err(ReplError::InvalidRequest(format!(
                "journal cut must retain the staged A5 activation barrier at position {}",
                barrier.0
            ))),
        }
    }
}

impl ReplicaState {
    pub(in crate::repl) async fn protect_staged_archive_barrier(
        &self,
        head: &PartitionHead,
        epoch: Epoch,
    ) -> Result<(), ReplError> {
        let mut state = self.inner.lock().await;
        let promised_epoch = state.promised_epoch();
        if promised_epoch > epoch {
            return Err(ReplError::Fenced { promised_epoch });
        }
        let barrier = head
            .owner_history
            .get(&epoch.0)
            .and_then(|entry| entry.first_position);
        let cut = state.replay_point().position;
        if barrier.is_some_and(|barrier| barrier <= cut) {
            return Err(staged_barrier_released(epoch));
        }
        state.pending_reclaimed_cuts.barrier.protect_staged(epoch)
    }
}

fn staged_barrier_released(epoch: Epoch) -> ReplError {
    ReplError::InvalidRequest(format!(
        "cannot attach a staged archive to epoch {} after releasing its activation barrier for reclamation",
        epoch.0
    ))
}
