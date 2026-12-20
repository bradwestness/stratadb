//! Reads a checkpoint transcript from historical catalog windows under a pinned head.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroU64;

use strata_substrate::{Epoch, LogEntry, LogPoint, LogPosition, ObjectStore};

use super::replay::CheckpointReplay;
use super::{
    ArchiveIncarnation, ArchiveReader, CatalogDiscovery, CatalogDiscoveryStep,
    CheckpointRetentionPolicy, NodeCatalog, RecoveryError, ReplayError, ReplayStep,
    TakeoverSnapshot,
};
use crate::coord::{
    CoordError, OwnerHistoryCursor, OwnerHistoryEntry, PartitionHead, RetentionClass,
};

mod plan;
pub(crate) use plan::{CheckpointReadPlan, PlannedCheckpointReplay};

pub(crate) fn starts_checkpoint_scan(previous: Option<LogPosition>, position: LogPosition) -> bool {
    previous.is_none_or(|previous| previous > position)
}

pub(crate) struct CheckpointRecovery<'a, S> {
    snapshot: &'a TakeoverSnapshot<'a, S>,
    remaining: VecDeque<ArchiveIncarnation>,
    active: Option<CheckpointStream<'a, S>>,
    stalled: VecDeque<CheckpointStream<'a, S>>,
    accepted: LogPoint,
    deferred_error: Option<ReplayError>,
    recording: Option<Vec<plan::CheckpointSlot>>,
    slot_open: bool,
}

impl<'a, S: ObjectStore> CheckpointRecovery<'a, S> {
    pub(crate) async fn open(snapshot: &'a TakeoverSnapshot<'a, S>) -> Result<Self, RecoveryError> {
        Ok(Self {
            snapshot,
            remaining: checkpoint_incarnations(snapshot.store(), snapshot.head()).await?,
            active: None,
            stalled: VecDeque::new(),
            accepted: LogPoint::default(),
            deferred_error: None,
            recording: None,
            slot_open: false,
        })
    }

    pub(crate) fn record_plan(&mut self) {
        self.recording = Some(Vec::new());
    }

    pub(crate) fn take_plan(&mut self) -> Option<CheckpointReadPlan> {
        self.recording.take().map(CheckpointReadPlan::new)
    }

    pub(crate) async fn next_entry(
        &mut self,
        mut remaining_slots: Option<&mut u64>,
    ) -> Result<Option<LogEntry>, RecoveryError> {
        loop {
            if self.active.is_none() {
                self.active = self.next_stream()?;
            }
            let Some(stream) = &mut self.active else {
                return self
                    .deferred_error
                    .take()
                    .map_or(Ok(None), |err| Err(err.into()));
            };
            match stream
                .next(
                    self.snapshot,
                    self.accepted,
                    &mut self.deferred_error,
                    remaining_slots.as_deref_mut(),
                )
                .await?
            {
                CheckpointStep::Entry(entry, class, sequence) => {
                    if let Some(slots) = &mut self.recording {
                        record_slot(
                            slots,
                            self.slot_open,
                            stream,
                            class,
                            sequence,
                            entry.position,
                        );
                    }
                    self.slot_open = true;
                    self.accepted = LogPoint {
                        position: entry.position,
                        epoch: entry.epoch,
                    };
                    return Ok(Some(entry));
                }
                CheckpointStep::Complete => self.park_stream(),
                CheckpointStep::SlotEnd(class, sequence) => {
                    if !self.slot_open
                        && let Some(slots) = &mut self.recording
                    {
                        record_slot(
                            slots,
                            false,
                            stream,
                            class,
                            sequence,
                            self.accepted.position,
                        );
                    }
                    self.slot_open = false;
                }
                CheckpointStep::Continue => {}
            }
            tokio::task::yield_now().await;
        }
    }

    fn next_stream(&mut self) -> Result<Option<CheckpointStream<'a, S>>, RecoveryError> {
        if let Some(index) = self.stalled.iter().position(|stream| {
            stream
                .windows
                .values()
                .any(|window| window.is_ready(self.accepted.position))
        }) {
            return Ok(self.stalled.remove(index));
        }
        self.remaining
            .pop_front()
            .map(|incarnation| CheckpointStream::new(self.snapshot.head().generation, incarnation))
            .transpose()
    }

    fn park_stream(&mut self) {
        if let Some(mut stream) = self.active.take() {
            // Discovery is exhausted. Keep only windows a later prefix could unblock.
            stream.windows.retain(|_, window| window.has_unread_slots());
            if !stream.windows.is_empty() {
                self.stalled.push_back(stream);
            }
        }
    }
}

fn record_slot<S>(
    slots: &mut Vec<plan::CheckpointSlot>,
    slot_open: bool,
    stream: &CheckpointStream<'_, S>,
    class: RetentionClass,
    sequence: NonZeroU64,
    through: LogPosition,
) {
    if slot_open && let Some(slot) = slots.last_mut() {
        slot.through = through;
    } else {
        slots.push(plan::CheckpointSlot {
            incarnation: stream.incarnation.clone(),
            class,
            sequence,
            through,
        });
    }
}

async fn checkpoint_incarnations(
    store: &impl ObjectStore,
    head: &PartitionHead,
) -> Result<VecDeque<ArchiveIncarnation>, CoordError> {
    let mut history = OwnerHistoryCursor::new(head)?;
    let mut ordered = VecDeque::new();
    prepend_activations(&mut ordered, head.owner_history.values().rev());
    // The origin can precede the restart horizon. Read one immutable page at a time.
    while let Some(entries) = history.read_through(store, head, Epoch(1)).await? {
        prepend_activations(&mut ordered, entries.iter().rev());
        tokio::task::yield_now().await;
    }
    // A physical uploader has one catalog listing across all its activations.
    let mut seen = BTreeSet::new();
    ordered.retain(|incarnation| seen.insert(incarnation.clone()));
    Ok(ordered)
}

fn prepend_activations<'a>(
    ordered: &mut VecDeque<ArchiveIncarnation>,
    entries: impl Iterator<Item = &'a OwnerHistoryEntry>,
) {
    for entry in entries.filter(|entry| entry.first_position.is_some() && entry.node_epoch != 0) {
        ordered.push_front(ArchiveIncarnation {
            node_id: entry.node_id.clone(),
            node_epoch: entry.node_epoch,
        });
    }
}

enum CheckpointStep {
    Entry(LogEntry, RetentionClass, NonZeroU64),
    SlotEnd(RetentionClass, NonZeroU64),
    Continue,
    Complete,
}

struct CheckpointStream<'a, S> {
    incarnation: ArchiveIncarnation,
    discovery: CatalogDiscovery,
    windows: BTreeMap<RetentionClass, PublishedWindow>,
    reading: Option<(RetentionClass, CheckpointReplay<'a, S>)>,
}

impl<'a, S: ObjectStore> CheckpointStream<'a, S> {
    fn new(generation: u64, incarnation: ArchiveIncarnation) -> Result<Self, RecoveryError> {
        let discovery =
            CatalogDiscovery::new(generation, &incarnation.node_id, incarnation.node_epoch)?;
        Ok(Self {
            incarnation,
            discovery,
            windows: BTreeMap::new(),
            reading: None,
        })
    }

    async fn next(
        &mut self,
        snapshot: &TakeoverSnapshot<'a, S>,
        accepted: LogPoint,
        deferred_error: &mut Option<ReplayError>,
        remaining_slots: Option<&mut u64>,
    ) -> Result<CheckpointStep, RecoveryError> {
        if self.reading.is_some() {
            return self
                .read_window(
                    accepted.position,
                    remaining_slots,
                    snapshot.checkpoint_retention,
                )
                .await
                .map_err(Into::into);
        }
        if self.open_window(snapshot, accepted)? {
            return Ok(CheckpointStep::Continue);
        }
        match self.discovery.next(snapshot.store()).await? {
            CatalogDiscoveryStep::Catalog(catalog) => {
                self.record_windows(&catalog, snapshot);
            }
            CatalogDiscoveryStep::Complete => return Ok(CheckpointStep::Complete),
            CatalogDiscoveryStep::Invalid { path, error } => {
                deferred_error.get_or_insert(ReplayError::InvalidCatalog { path, error });
            }
            CatalogDiscoveryStep::Continue | CatalogDiscoveryStep::Missing(_) => {}
        }
        Ok(CheckpointStep::Continue)
    }

    fn open_window(
        &mut self,
        snapshot: &TakeoverSnapshot<'a, S>,
        accepted: LogPoint,
    ) -> Result<bool, ReplayError> {
        let head = snapshot.head();
        let next = self
            .windows
            .iter_mut()
            .filter(|(_, window)| window.is_ready(accepted.position))
            .min_by_key(|(class, window)| (window.first, **class != head.retention_class));
        let Some((&class, window)) = next else {
            return Ok(false);
        };
        let Some((start, limit)) = window.resume(accepted.position) else {
            return Ok(false);
        };
        let archive = ArchiveReader::open_pinned(
            snapshot.store(),
            head,
            class,
            &self.incarnation.node_id,
            self.incarnation.node_epoch,
        )?;
        let replay = CheckpointReplay::new(archive, accepted, limit, start)?;
        self.reading = Some((class, replay));
        Ok(true)
    }

    async fn read_window(
        &mut self,
        accepted: LogPosition,
        remaining_slots: Option<&mut u64>,
        retention: Option<&CheckpointRetentionPolicy>,
    ) -> Result<CheckpointStep, ReplayError> {
        let Some((class, replay)) = &mut self.reading else {
            return Ok(CheckpointStep::Continue);
        };
        let Some(window) = self.windows.get_mut(class) else {
            self.reading = None;
            return Ok(CheckpointStep::Continue);
        };
        let class = *class;
        let sequence = match replay
            .next(remaining_slots, |epoch| {
                retention.is_none_or(|policy| policy.allows(epoch, class))
            })
            .await?
        {
            ReplayStep::Entry(entry) => {
                return Ok(CheckpointStep::Entry(
                    entry,
                    class,
                    slot_number(replay.slot_sequence())?,
                ));
            }
            ReplayStep::HistoryPending { .. } => return Ok(CheckpointStep::Continue),
            ReplayStep::SegmentEnd { sequence } => {
                window.finish_slot(sequence, replay.take_blocked());
                if !window.bookmark_ready(accepted) {
                    return Ok(CheckpointStep::SlotEnd(class, slot_number(sequence)?));
                }
                sequence
            }
            ReplayStep::Gap { sequence } => {
                window.stop_at(sequence, NonZeroU64::new(sequence), Some(accepted));
                sequence
            }
            ReplayStep::Fenced(fence) => {
                window.stop_at(fence.sequence, None, None);
                fence.sequence
            }
            ReplayStep::CatalogEnd => {
                self.reading = None;
                return Ok(CheckpointStep::Continue);
            }
        };
        self.reading = None;
        Ok(CheckpointStep::SlotEnd(class, slot_number(sequence)?))
    }

    fn record_windows(&mut self, catalog: &NodeCatalog, snapshot: &TakeoverSnapshot<'_, S>) {
        for segment in catalog.segments.iter().filter(|segment| {
            snapshot
                .checkpoint_retention
                .is_none_or(|policy| policy.protects(segment.retention_class))
        }) {
            for span in &segment.partitions {
                if span.partition_id == snapshot.head().partition_id {
                    self.windows
                        .entry(segment.retention_class)
                        .and_modify(|window| {
                            window.extend(span.first_pos, segment.seq);
                        })
                        .or_insert(PublishedWindow {
                            first: span.first_pos,
                            limit: segment.seq,
                            next_slot: Some(NonZeroU64::MIN),
                            gap_at: None,
                            bookmarks: BTreeSet::new(),
                        });
                }
            }
        }
    }
}

fn slot_number(sequence: u64) -> Result<NonZeroU64, ReplayError> {
    NonZeroU64::new(sequence).ok_or(ReplayError::Anchor)
}

struct PublishedWindow {
    first: LogPosition,
    // Recovered copies can appear out of journal order. A cataloged slot
    // extends the physical scan even when its entries were already hashed.
    limit: u64,
    next_slot: Option<NonZeroU64>,
    gap_at: Option<LogPosition>,
    // Order blocked slots by their earliest unhashed position. Retain only
    // bookmarks across windows, so a stalled stream holds no segment bytes.
    bookmarks: BTreeSet<(LogPosition, NonZeroU64)>,
}

impl PublishedWindow {
    fn is_ready(&self, after: LogPosition) -> bool {
        self.bookmark_ready(after)
            || (self.gap_at != Some(after) && self.published_slot().is_some())
    }

    fn has_unread_slots(&self) -> bool {
        !self.bookmarks.is_empty() || self.published_slot().is_some()
    }

    fn bookmark_ready(&self, after: LogPosition) -> bool {
        self.bookmarks
            .first()
            .is_some_and(|(position, _)| position.0 <= after.0.saturating_add(1))
    }

    fn published_slot(&self) -> Option<NonZeroU64> {
        self.next_slot.filter(|slot| slot.get() <= self.limit)
    }

    fn resume(&mut self, after: LogPosition) -> Option<(NonZeroU64, u64)> {
        if self.bookmark_ready(after)
            && let Some((_, slot)) = self.bookmarks.pop_first()
        {
            return Some((slot, slot.get()));
        }
        self.published_slot().map(|slot| (slot, self.limit))
    }

    fn finish_slot(&mut self, sequence: u64, blocked: Option<LogPosition>) {
        if self.next_slot.is_some_and(|slot| slot.get() == sequence) {
            self.next_slot = sequence.checked_add(1).and_then(NonZeroU64::new);
            self.gap_at = None;
        }
        if let Some((position, slot)) = blocked.zip(NonZeroU64::new(sequence)) {
            self.bookmarks.insert((position, slot));
        }
    }

    fn stop_at(
        &mut self,
        sequence: u64,
        next_slot: Option<NonZeroU64>,
        gap_at: Option<LogPosition>,
    ) {
        self.next_slot = next_slot;
        self.gap_at = gap_at;
        self.bookmarks.retain(|(_, slot)| slot.get() < sequence);
    }

    fn extend(&mut self, first: LogPosition, limit: u64) {
        self.first = self.first.min(first);
        if limit > self.limit {
            self.limit = limit;
            self.gap_at = None;
        }
    }
}
