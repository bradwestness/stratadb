//! Rereads the verified checkpoint transcript without discovering more catalogs.

use std::num::NonZeroU64;

use strata_substrate::{LogEntry, LogPoint, LogPosition, ObjectStore};

use crate::archive::replay::CheckpointReplay;
use crate::archive::{
    ArchiveIncarnation, ArchiveReader, RecoveryError, ReplayStep, TakeoverSnapshot,
};
use crate::coord::RetentionClass;

pub(super) struct CheckpointSlot {
    pub(super) incarnation: ArchiveIncarnation,
    pub(super) class: RetentionClass,
    pub(super) sequence: NonZeroU64,
    pub(super) through: LogPosition,
}

pub(crate) struct CheckpointReadPlan(Vec<CheckpointSlot>);

impl CheckpointReadPlan {
    pub(super) const fn new(slots: Vec<CheckpointSlot>) -> Self {
        Self(slots)
    }

    pub(crate) fn slot_reads(&self) -> u64 {
        self.0.len() as u64
    }
}

pub(crate) struct PlannedCheckpointReplay<'a, S> {
    snapshot: &'a TakeoverSnapshot<'a, S>,
    slots: std::slice::Iter<'a, CheckpointSlot>,
    active: Option<(LogPosition, CheckpointReplay<'a, S>)>,
    accepted: LogPoint,
}

impl<'a, S: ObjectStore> PlannedCheckpointReplay<'a, S> {
    pub(crate) fn new(snapshot: &'a TakeoverSnapshot<'a, S>, plan: &'a CheckpointReadPlan) -> Self {
        Self {
            snapshot,
            slots: plan.0.iter(),
            active: None,
            accepted: LogPoint::default(),
        }
    }

    pub(crate) async fn next_entry(
        &mut self,
        mut remaining_slots: Option<&mut u64>,
    ) -> Result<Option<LogEntry>, RecoveryError> {
        loop {
            if self.active.is_none() {
                let Some(slot) = self.slots.next() else {
                    return Ok(None);
                };
                self.active = Some((slot.through, self.open_slot(slot)?));
            }
            let Some((through, replay)) = &mut self.active else {
                return Err(RecoveryError::MissingSlot);
            };
            match replay
                .next(remaining_slots.as_deref_mut(), |_| true)
                .await?
            {
                ReplayStep::Entry(entry) if entry.position <= *through => {
                    self.accepted = LogPoint {
                        position: entry.position,
                        epoch: entry.epoch,
                    };
                    if entry.position == *through {
                        self.active = None;
                    }
                    return Ok(Some(entry));
                }
                ReplayStep::HistoryPending { .. } => {}
                ReplayStep::Gap { .. } | ReplayStep::Fenced(_) | ReplayStep::SegmentEnd { .. }
                    if *through == self.accepted.position =>
                {
                    self.active = None;
                }
                _ => return Err(RecoveryError::MissingSlot),
            }
            tokio::task::yield_now().await;
        }
    }

    fn open_slot(&self, slot: &CheckpointSlot) -> Result<CheckpointReplay<'a, S>, RecoveryError> {
        let reader = ArchiveReader::open_pinned(
            self.snapshot.store(),
            self.snapshot.head(),
            slot.class,
            &slot.incarnation.node_id,
            slot.incarnation.node_epoch,
        )
        .map_err(crate::archive::ReplayError::from)?;
        Ok(CheckpointReplay::new(
            reader,
            self.accepted,
            slot.sequence.get(),
            slot.sequence,
        )?)
    }
}
