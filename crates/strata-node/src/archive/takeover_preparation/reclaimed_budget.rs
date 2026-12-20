//! Checks the full sealed-pass read budget before any uploader can be retired.

use std::collections::BTreeMap;

use strata_substrate::{Epoch, LogPoint, LogPosition, ObjectStore};

use crate::archive::checkpoint_recovery::starts_checkpoint_scan;
use crate::archive::recovery_plan::Range;
use crate::archive::{
    ArchiveReadError, ArchiveReader, CatalogReplay, FencedReplayError, ReplayError, ReplayStep,
    SegmentFence, TakeoverSnapshot,
};
use crate::coord::RetentionClass;
use crate::repl::{MAX_PLANNED_RESTORE_SLOTS, PLANNED_RESTORE_PASSES};

use super::{ArchiveTakeoverPreparation, SealedPlanError, TakeoverPreparationError};

#[derive(Clone, Copy)]
pub(super) struct ReclaimedBudget {
    pub(super) cut: LogPosition,
    pub(super) scan_reads: u64,
}

impl<S: ObjectStore> ArchiveTakeoverPreparation<'_, S> {
    pub(super) async fn inspect_reclaimed_streams(
        &mut self,
        budget: ReclaimedBudget,
    ) -> Result<Option<(Epoch, u64)>, TakeoverPreparationError> {
        let discovery = self
            .discovery
            .as_ref()
            .ok_or(TakeoverPreparationError::Incomplete)?;
        let mut scan = SlotWalk {
            budget,
            remaining: MAX_PLANNED_RESTORE_SLOTS - self.fences.replay_reads,
            previous: None,
        };
        let mut terminals = BTreeMap::new();
        // Keep the same logical range/class order as the sealed replay. One
        // physical stream may be walked again for another activation.
        for range in discovery.planner().ranges().iter().rev() {
            let classes = self
                .classes
                .selected
                .get(&range.epoch)
                .ok_or(TakeoverPreparationError::Incomplete)?;
            for &class in classes {
                let index = *self
                    .fences
                    .indices
                    .get(&(range.incarnation.clone(), class))
                    .ok_or(TakeoverPreparationError::Incomplete)?;
                let fence = match scan
                    .inspect(self.snapshot, self.anchor, range, class)
                    .await?
                {
                    Terminal::Sealed(fence) => fence,
                    // A gap can fill after retirement. Use confirmed seals so
                    // both replay passes can rely on a fixed read boundary.
                    Terminal::Gap(sequence) => return Ok(Some((range.epoch, sequence))),
                };
                if terminals
                    .insert(index, fence)
                    .is_some_and(|previous| previous != fence)
                {
                    return Ok(Some((range.epoch, fence.sequence)));
                }
            }
        }
        self.snapshot
            .verify_current()
            .await
            .map_err(SealedPlanError::from)?;
        for (index, fence) in terminals {
            self.fences.streams[index]
                .cursor
                .bind_confirmed_seal(fence)?;
        }
        Ok(None)
    }
}

struct SlotWalk {
    budget: ReclaimedBudget,
    remaining: u64,
    previous: Option<LogPosition>,
}

enum Terminal {
    Gap(u64),
    Sealed(SegmentFence),
}

impl SlotWalk {
    async fn inspect(
        &mut self,
        snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
        anchor: LogPoint,
        range: &Range,
        class: RetentionClass,
    ) -> Result<Terminal, SealedPlanError> {
        let archive = ArchiveReader::open_pinned(
            snapshot.store(),
            snapshot.head(),
            class,
            &range.incarnation.node_id,
            range.incarnation.node_epoch,
        )
        .map_err(FencedReplayError::from)?;
        let mut replay = CatalogReplay::new(archive, anchor, u64::MAX, range.through)
            .map_err(FencedReplayError::from)?;
        // Selection already reserved a first slot for this logical range.
        self.remaining += PLANNED_RESTORE_PASSES;
        loop {
            let allowance = self.remaining / PLANNED_RESTORE_PASSES;
            let mut remaining = allowance;
            let result = replay
                .next_bounded(Some(range.epoch), async |_| true, Some(&mut remaining))
                .await;
            self.remaining -= (allowance - remaining) * PLANNED_RESTORE_PASSES;
            match result.map_err(|err| slot_error(err, self.remaining))? {
                ReplayStep::Entry(entry) => self.charge_overlap(entry.position)?,
                ReplayStep::Gap { sequence } => return Ok(Terminal::Gap(sequence)),
                ReplayStep::Fenced(fence) => return Ok(Terminal::Sealed(fence)),
                ReplayStep::CatalogEnd => return Err(FencedReplayError::Unsealed.into()),
                ReplayStep::SegmentEnd { .. } | ReplayStep::HistoryPending { .. } => {
                    tokio::task::yield_now().await;
                }
            }
        }
    }

    fn charge_overlap(&mut self, position: LogPosition) -> Result<(), SealedPlanError> {
        if position <= self.budget.cut {
            if starts_checkpoint_scan(self.previous, position) {
                let reads = self.budget.scan_reads * PLANNED_RESTORE_PASSES;
                self.remaining = self
                    .remaining
                    .checked_sub(reads)
                    .ok_or_else(|| slot_limit(reads - self.remaining))?;
            }
            self.previous = Some(position);
        }
        Ok(())
    }
}

fn slot_error(error: ReplayError, remaining: u64) -> SealedPlanError {
    match error {
        ReplayError::Archive(ArchiveReadError::SlotReadLimit) => {
            slot_limit(PLANNED_RESTORE_PASSES - remaining)
        }
        error => FencedReplayError::from(error).into(),
    }
}

const fn slot_limit(excess: u64) -> SealedPlanError {
    SealedPlanError::SlotLimit {
        required: MAX_PLANNED_RESTORE_SLOTS + excess,
        limit: MAX_PLANNED_RESTORE_SLOTS,
    }
}

pub(super) const fn is_store_outage(error: &TakeoverPreparationError) -> bool {
    match error {
        TakeoverPreparationError::Plan(SealedPlanError::Replay(
            FencedReplayError::Read(error) | FencedReplayError::Replay(ReplayError::Archive(error)),
        )) => error.is_store_outage(),
        _ => false,
    }
}
