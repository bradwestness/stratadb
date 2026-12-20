//! Selects consecutive entries for the checkpoint transcript from a cataloged stream.

use std::num::NonZeroU64;
use std::task::Poll;

use strata_substrate::{Epoch, LogPoint, LogPosition, ObjectStore};

use super::{
    ArchiveReadError, ArchiveReader, CatalogReplay, HistoryBudget, ReplayError, ReplayStep,
    verify_activation_bounds, verify_predecessor,
};
use crate::repl::{STLE_VERSION_JOURNAL, StleHeader, stle_to_log_entry};

pub(in crate::archive) struct CheckpointReplay<'a, S> {
    replay: CatalogReplay<'a, S>,
    blocked: Option<LogPosition>,
}

impl<'a, S: ObjectStore> CheckpointReplay<'a, S> {
    pub(in crate::archive) fn new(
        mut archive: ArchiveReader<'a, S>,
        after: LogPoint,
        limit: u64,
        start: NonZeroU64,
    ) -> Result<Self, ReplayError> {
        archive.set_starting_slot(start);
        let mut replay = CatalogReplay::new(archive, after, limit, None)?;
        replay.sequence = start.get() - 1;
        Ok(Self {
            replay,
            blocked: None,
        })
    }

    pub(in crate::archive) const fn slot_sequence(&self) -> u64 {
        self.replay.slot_sequence()
    }

    /// The slot currently being opened or replayed, including a failed read.
    pub(in crate::archive) const fn current_slot(&self) -> u64 {
        let sequence = self.slot_sequence();
        if self.replay.pending.is_some() {
            sequence
        } else {
            sequence.saturating_add(1)
        }
    }

    pub(in crate::archive) fn take_blocked(&mut self) -> Option<LogPosition> {
        self.blocked.take()
    }

    pub(in crate::archive) async fn next(
        &mut self,
        remaining_slots: Option<&mut u64>,
        accepts_upload: impl Fn(Epoch) -> bool,
    ) -> Result<ReplayStep, ReplayError> {
        let mut budget = HistoryBudget::default();
        let replay = &mut self.replay;
        if let Some(step) = replay.open_segment(&mut budget, remaining_slots).await? {
            return Ok(step);
        }
        if let Some(pending) = &mut replay.pending {
            while let Some((upload_epoch, frame)) = pending.peek() {
                if !accepts_upload(upload_epoch) {
                    pending.advance();
                    continue;
                }
                let (header, entry) = stle_to_log_entry(frame)?;
                if header.position <= replay.last.position {
                    pending.advance();
                    continue;
                }
                let Poll::Ready(candidate) =
                    classify(&mut replay.archive, replay.last, header, &mut budget).await?
                else {
                    return Ok(ReplayStep::HistoryPending {
                        sequence: replay.sequence,
                    });
                };
                pending.advance();
                match candidate {
                    Candidate::Superseded => {}
                    Candidate::Ahead => {
                        self.blocked = Some(
                            self.blocked
                                .map_or(entry.position, |p| p.min(entry.position)),
                        );
                    }
                    Candidate::Next => {
                        replay.last = LogPoint {
                            position: entry.position,
                            epoch: entry.epoch,
                        };
                        return Ok(ReplayStep::Entry(entry));
                    }
                }
            }
        }
        replay.pending = None;
        Ok(ReplayStep::SegmentEnd {
            sequence: replay.sequence,
        })
    }
}

enum Candidate {
    Superseded,
    Ahead,
    Next,
}

async fn classify<S: ObjectStore>(
    archive: &mut ArchiveReader<'_, S>,
    last: LogPoint,
    header: StleHeader,
    budget: &mut HistoryBudget,
) -> Result<Poll<Candidate>, ReplayError> {
    // The codec has already rejected position zero.
    let previous = LogPosition(header.position.0 - 1);
    let Poll::Ready(bounds) = archive
        .activation_bounds(previous, budget)
        .await
        .map_err(ArchiveReadError::from)?
    else {
        return Ok(Poll::Pending);
    };
    let active = bounds
        .after
        .filter(|point| point.position == header.position)
        .or(bounds.at_or_before);
    if active.is_some_and(|point| point.epoch > header.epoch) {
        return Ok(Poll::Ready(Candidate::Superseded));
    }
    if header.version != STLE_VERSION_JOURNAL {
        return Err(ReplayError::UnsupportedVersion(header.version));
    }
    verify_predecessor(last, header, false)?;
    verify_activation_bounds(header, previous, bounds)?;
    Ok(Poll::Ready(if previous == last.position {
        Candidate::Next
    } else {
        Candidate::Ahead
    }))
}
