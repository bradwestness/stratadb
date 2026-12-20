//! Replay journal entries through a catalog's advisory sequence limit.

use std::collections::VecDeque;
use std::iter::Peekable;
use std::num::NonZeroU64;
use std::task::Poll;

use bytes::Bytes;
use strata_substrate::{Epoch, LogEntry, LogPoint, LogPosition, ObjectPath, ObjectStore};
use thiserror::Error;

use super::history::{ActivationBounds, HistoryBudget};
use super::run::Frames;
use super::{
    ArchiveReadError, ArchiveReader, ArchiveStep, ArchivedSegment, CatalogError, NodeCatalog,
    SegmentFence,
};
use crate::coord::RetentionClass;
use crate::repl::{ReplError, STLE_VERSION_JOURNAL, StleHeader, StleKind, stle_to_log_entry};

mod checkpoint;
pub(super) use checkpoint::CheckpointReplay;

/// An invalid replay anchor, journal chain, or archive object.
#[derive(Debug, Error)]
pub enum ReplayError {
    #[error(transparent)]
    Archive(ArchiveReadError),
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error("cannot use archive catalog {path}: {error}")]
    InvalidCatalog {
        path: ObjectPath,
        #[source]
        error: CatalogError,
    },
    #[error(transparent)]
    Frame(#[from] ReplError),
    #[error("replay anchor must have both a nonzero position and epoch or neither")]
    Anchor,
    #[error("expected journal position {}, found {}", expected.0, actual.0)]
    Position {
        expected: LogPosition,
        actual: LogPosition,
    },
    #[error("archive frame at position {} disagrees with the journal chain or recorded activation", .0.0)]
    JournalChain(LogPosition),
    #[error("STLE version {0} cannot be replayed into the full-profile journal")]
    UnsupportedVersion(u8),
}

impl From<ArchiveReadError> for ReplayError {
    fn from(error: ArchiveReadError) -> Self {
        match error {
            ArchiveReadError::ActivationConflict(position) => Self::JournalChain(position),
            error => Self::Archive(error),
        }
    }
}

/// A replay result from one partition in one cataloged stream.
#[derive(Debug)]
pub enum ReplayStep {
    /// An activation-verified entry that extends the requested journal prefix.
    Entry(LogEntry),
    /// All trusted frames in this slot have been inspected.
    SegmentEnd { sequence: u64 },
    /// The next physical slot is missing. Another call retries this slot.
    Gap { sequence: u64 },
    /// The checkpoint budget was reached. Call again to continue the same slot.
    HistoryPending { sequence: u64 },
    /// The stream stops at an immutable fence.
    Fenced(SegmentFence),
    /// The reader reached the highest sequence suggested by the supplied catalogs.
    /// An unpublished minute may contain additional segments.
    CatalogEnd,
}

/// Replays one stream from a caller-verified journal point.
///
/// Catalog spans limit the scan. They cannot advance the journal position, skip an
/// earlier physical slot, or replace epoch activation evidence. The reader retains
/// one segment at a time and checks each replayed entry against the preceding
/// journal point and the recorded activations in the pinned head's history.
pub struct CatalogReplay<'a, S> {
    archive: ArchiveReader<'a, S>,
    anchor: LogPoint,
    last: LogPoint,
    through_position: Option<LogPosition>,
    upper_sequence: u64,
    sequence: u64,
    pending: Option<ReplayFrames>,
}

impl<'a, S: ObjectStore> CatalogReplay<'a, S> {
    /// Opens the catalog's uploader stream against the authoritative partition head.
    /// The caller supplies the last journal point already verified locally.
    pub async fn open(
        store: &'a S,
        partition_id: &str,
        retention_class: RetentionClass,
        catalog: &NodeCatalog,
        after: LogPoint,
    ) -> Result<Self, ReplayError> {
        let archive = ArchiveReader::open(
            store,
            partition_id,
            retention_class,
            &catalog.node_id,
            catalog.node_epoch,
        )
        .await?;
        Self::from_reader(archive, catalog, after)
    }

    pub(super) fn from_reader(
        archive: ArchiveReader<'a, S>,
        catalog: &NodeCatalog,
        after: LogPoint,
    ) -> Result<Self, ReplayError> {
        let upper_sequence = archive.catalog_limit(catalog, after.position)?;
        Self::new(archive, after, upper_sequence, None)
    }

    /// Revalidates a previously discovered slot using the current authoritative head.
    /// The caller must supply a verified journal point immediately before the
    /// entries of interest. Catalog availability is irrelevant to this read.
    pub async fn open_verified_slot(
        store: &'a S,
        partition_id: &str,
        retention_class: RetentionClass,
        incarnation: &super::ArchiveIncarnation,
        sequence: NonZeroU64,
        after: LogPoint,
    ) -> Result<Self, ReplayError> {
        let mut archive = ArchiveReader::open(
            store,
            partition_id,
            retention_class,
            &incarnation.node_id,
            incarnation.node_epoch,
        )
        .await?;
        archive.set_starting_slot(sequence);
        let mut replay = Self::new(archive, after, sequence.get(), None)?;
        replay.sequence = sequence.get() - 1;
        Ok(replay)
    }

    pub(super) fn new(
        archive: ArchiveReader<'a, S>,
        after: LogPoint,
        upper_sequence: u64,
        through_position: Option<LogPosition>,
    ) -> Result<Self, ReplayError> {
        if (after.position.0 == 0) != (after.epoch.0 == 0) {
            return Err(ReplayError::Anchor);
        }
        Ok(Self {
            archive,
            anchor: after,
            last: after,
            through_position,
            upper_sequence,
            sequence: 0,
            pending: None,
        })
    }

    /// Extends the advisory bound using another catalog from the same incarnation.
    /// Activation checks still use the head snapshot selected at open.
    pub fn extend_window(&mut self, catalog: &NodeCatalog) -> Result<(), ReplayError> {
        self.upper_sequence = self
            .upper_sequence
            .max(self.archive.catalog_limit(catalog, self.last.position)?);
        Ok(())
    }

    /// The anchor, or the journal point of the last entry returned by this reader.
    #[must_use]
    pub const fn last_point(&self) -> LogPoint {
        self.last
    }

    /// Physical sequence of the slot most recently opened, or zero before any slot.
    #[must_use]
    pub const fn slot_sequence(&self) -> u64 {
        self.sequence
    }

    /// The partition epoch in the authoritative head selected at open.
    #[must_use]
    pub const fn partition_epoch(&self) -> Epoch {
        self.archive.partition_epoch()
    }

    /// The authoritative generation against which this replay is verified.
    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.archive.generation()
    }

    /// Returns the next entry or stream boundary. Errors leave the offending slot
    /// or journal entry available to inspect on retry.
    pub async fn next(&mut self) -> Result<ReplayStep, ReplayError> {
        self.next_checking_overlap(None, async |_| true).await
    }

    pub(super) async fn next_checking_overlap(
        &mut self,
        upload_epoch: Option<Epoch>,
        matches_prefix: impl AsyncFn(&LogEntry) -> bool,
    ) -> Result<ReplayStep, ReplayError> {
        self.next_bounded(upload_epoch, matches_prefix, None).await
    }

    pub(super) async fn next_bounded(
        &mut self,
        upload_epoch: Option<Epoch>,
        matches_prefix: impl AsyncFn(&LogEntry) -> bool,
        remaining_slots: Option<&mut u64>,
    ) -> Result<ReplayStep, ReplayError> {
        let mut budget = HistoryBudget::default();
        if let Some(step) = self.open_segment(&mut budget, remaining_slots).await? {
            return Ok(step);
        }
        self.replay_segment(&mut budget, upload_epoch, matches_prefix)
            .await
    }

    async fn open_segment(
        &mut self,
        budget: &mut HistoryBudget,
        remaining_slots: Option<&mut u64>,
    ) -> Result<Option<ReplayStep>, ReplayError> {
        if self.pending.is_none() {
            if self.sequence >= self.upper_sequence {
                return Ok(Some(ReplayStep::CatalogEnd));
            }
            let boundary = match self.archive.next_bounded(budget, remaining_slots).await? {
                None => ReplayStep::HistoryPending {
                    sequence: self.sequence + 1,
                },
                Some(ArchiveStep::Segment(segment)) => {
                    self.sequence = segment.header.sequence;
                    self.pending = Some(ReplayFrames::from_segment(segment));
                    return Ok(None);
                }
                Some(ArchiveStep::Gap { sequence }) => ReplayStep::Gap { sequence },
                Some(ArchiveStep::Fenced(fence)) => ReplayStep::Fenced(fence),
                Some(ArchiveStep::Exhausted) => ReplayStep::CatalogEnd,
            };
            return Ok(Some(boundary));
        }
        Ok(None)
    }

    async fn replay_segment(
        &mut self,
        budget: &mut HistoryBudget,
        upload_epoch: Option<Epoch>,
        matches_prefix: impl AsyncFn(&LogEntry) -> bool,
    ) -> Result<ReplayStep, ReplayError> {
        if let Some(pending) = &mut self.pending {
            while let Some((upload, frame)) = pending.peek() {
                let (header, entry) = stle_to_log_entry(frame)?;
                if upload_epoch.is_some_and(|epoch| upload != epoch)
                    || self
                        .through_position
                        .is_some_and(|end| header.position > end)
                {
                    pending.advance();
                    continue;
                }
                if upload_epoch.is_some() {
                    // Both planned passes compare overlap with the local journal.
                    // Its verified prefix can predate recorded activation history.
                    if header.position > self.anchor.position
                        && verify_candidate(&mut self.archive, header, budget)
                            .await?
                            .is_pending()
                    {
                        return Ok(ReplayStep::HistoryPending {
                            sequence: self.sequence,
                        });
                    }
                    pending.advance();
                    return Ok(ReplayStep::Entry(entry));
                }
                let Poll::Ready(overlap) = verify_sequential_entry(
                    &mut self.archive,
                    self.anchor,
                    self.last,
                    header,
                    &entry,
                    budget,
                    &matches_prefix,
                )
                .await?
                else {
                    return Ok(ReplayStep::HistoryPending {
                        sequence: self.sequence,
                    });
                };
                pending.advance();
                if overlap {
                    continue;
                }
                self.last = LogPoint {
                    position: entry.position,
                    epoch: entry.epoch,
                };
                return Ok(ReplayStep::Entry(entry));
            }
        }
        self.pending = None;
        Ok(ReplayStep::SegmentEnd {
            sequence: self.sequence,
        })
    }
}

async fn verify_sequential_entry<S: ObjectStore>(
    archive: &mut ArchiveReader<'_, S>,
    anchor: LogPoint,
    last: LogPoint,
    header: StleHeader,
    entry: &LogEntry,
    budget: &mut HistoryBudget,
    matches_prefix: &impl AsyncFn(&LogEntry) -> bool,
) -> Result<Poll<bool>, ReplayError> {
    let overlap = last == anchor && entry.position <= anchor.position;
    if overlap && !matches_prefix(entry).await {
        return Err(ReplayError::JournalChain(entry.position));
    }
    if overlap && entry.position < anchor.position {
        return Ok(Poll::Ready(true));
    }
    Ok(verify_frame(archive, last, header, overlap, budget)
        .await?
        .map(|()| overlap))
}

// Planned streams can contain recovered copies in a different physical order.
// The pinned activations determine each candidate's exact predecessor epoch.
async fn verify_candidate<S: ObjectStore>(
    archive: &mut ArchiveReader<'_, S>,
    header: StleHeader,
    budget: &mut HistoryBudget,
) -> Result<Poll<()>, ReplayError> {
    if header.version != STLE_VERSION_JOURNAL {
        return Err(ReplayError::UnsupportedVersion(header.version));
    }
    let previous = LogPosition(header.position.0 - 1);
    let Poll::Ready(bounds) = archive
        .activation_bounds(previous, budget)
        .await
        .map_err(ArchiveReadError::from)?
    else {
        return Ok(Poll::Pending);
    };
    if header.kind == StleKind::Barrier
        && bounds.after
            != Some(LogPoint {
                position: header.position,
                epoch: header.epoch,
            })
    {
        return Err(ReplayError::JournalChain(header.position));
    }
    let prev_epoch = bounds.at_or_before.map_or(Epoch(0), |point| point.epoch);
    verify_predecessor(
        LogPoint {
            position: previous,
            epoch: prev_epoch,
        },
        header,
        false,
    )?;
    verify_activation_bounds(header, previous, bounds)?;
    Ok(Poll::Ready(()))
}

async fn verify_frame<S: ObjectStore>(
    archive: &mut ArchiveReader<'_, S>,
    last: LogPoint,
    header: StleHeader,
    overlap: bool,
    budget: &mut HistoryBudget,
) -> Result<Poll<()>, ReplayError> {
    if !overlap && header.version != STLE_VERSION_JOURNAL {
        return Err(ReplayError::UnsupportedVersion(header.version));
    }
    let expected = last.position.0.checked_add(1).map(LogPosition);
    let position_error = || ReplayError::Position {
        expected: expected.unwrap_or(last.position),
        actual: header.position,
    };
    if !overlap && header.position <= last.position {
        return Err(position_error());
    }
    verify_predecessor(last, header, overlap)?;
    // The codec has already rejected position zero.
    let previous = LogPosition(header.position.0 - 1);
    let Poll::Ready(bounds) = archive
        .activation_bounds(previous, budget)
        .await
        .map_err(ArchiveReadError::from)?
    else {
        return Ok(Poll::Pending);
    };
    verify_activation_bounds(header, previous, bounds)?;
    if !overlap && expected != Some(header.position) {
        return Err(position_error());
    }
    Ok(Poll::Ready(()))
}

fn verify_predecessor(
    last: LogPoint,
    header: StleHeader,
    overlap: bool,
) -> Result<(), ReplayError> {
    let barrier = header.kind == StleKind::Barrier;
    let advances_epoch = header.epoch > header.prev_epoch;
    let starts_journal = header.position == LogPosition(1);
    let disagrees_with_anchor = if overlap {
        header.epoch != last.epoch
    } else {
        header.prev_epoch < last.epoch
            || (header.position.0 - 1 == last.position.0 && header.prev_epoch != last.epoch)
    };
    if disagrees_with_anchor
        || starts_journal != (header.prev_epoch.0 == 0)
        || (barrier && !advances_epoch)
        || (!barrier && header.epoch != header.prev_epoch)
    {
        return Err(ReplayError::JournalChain(header.position));
    }
    Ok(())
}

fn verify_activation_bounds(
    header: StleHeader,
    previous: LogPosition,
    bounds: ActivationBounds,
) -> Result<(), ReplayError> {
    let barrier = header.kind == StleKind::Barrier;
    if let Some(lower) = bounds.at_or_before
        && (header.prev_epoch < lower.epoch
            || (previous == lower.position && header.prev_epoch != lower.epoch)
            || (barrier && header.epoch == lower.epoch))
    {
        return Err(ReplayError::JournalChain(header.position));
    }
    if let Some(upper) = bounds.after {
        // The frame is exactly one position after its predecessor.
        let frame_agrees = if header.position == upper.position {
            barrier && header.epoch == upper.epoch
        } else {
            header.epoch < upper.epoch
        };
        if header.prev_epoch >= upper.epoch || !frame_agrees {
            return Err(ReplayError::JournalChain(header.position));
        }
    }
    Ok(())
}

struct ReplayFrames(VecDeque<(Epoch, Peekable<Frames>)>);

impl ReplayFrames {
    fn from_segment(segment: ArchivedSegment) -> Self {
        Self(
            segment
                .into_runs()
                .into_iter()
                .map(|run| (run.index().upload_epoch, run.into_frames().peekable()))
                .collect(),
        )
    }

    fn peek(&mut self) -> Option<(Epoch, &Bytes)> {
        while self.0.front_mut()?.1.peek().is_none() {
            self.0.pop_front();
        }
        let (epoch, frames) = self.0.front_mut()?;
        frames.peek().map(|frame| (*epoch, frame))
    }

    fn advance(&mut self) {
        if let Some((_, run)) = self.0.front_mut() {
            run.next();
        }
    }
}
