//! Reads a checkpoint transcript from historical archives under a pinned head.

use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroU64;

use strata_substrate::{LogEntry, LogPoint, LogPosition, ObjectStore};

use super::replay::CheckpointReplay;
use super::{
    ArchiveIncarnation, ArchiveReadError, ArchiveReader, CatalogDiscovery, CatalogDiscoveryStep,
    CheckpointRetentionPolicy, RecoveryError, ReplayError, ReplayStep, TakeoverSnapshot,
};
use crate::coord::RetentionClass;

mod history;
mod plan;
mod window;
use history::{CheckpointUploader, checkpoint_uploaders};
pub(crate) use plan::{CheckpointReadPlan, PlannedCheckpointReplay};
use window::{PublishedWindow, record_catalog_windows, resume_window};

pub(crate) fn starts_checkpoint_scan(previous: Option<LogPosition>, position: LogPosition) -> bool {
    previous.is_none_or(|previous| previous > position)
}

pub(crate) struct CheckpointRecovery<'a, S> {
    snapshot: &'a TakeoverSnapshot<'a, S>,
    remaining: VecDeque<CheckpointUploader>,
    active: Option<CheckpointStream<'a, S>>,
    stalled: VecDeque<CheckpointStream<'a, S>>,
    accepted: LogPoint,
    catalog_error: Option<ReplayError>,
    slot_error: Option<RecoveryError>,
    catalog_gap: bool,
    recording: Option<CheckpointReadPlan>,
    slot_open: bool,
    physical_fallback: Option<&'a CheckpointRetentionPolicy>,
    probes: Vec<PrefixProbe<'a, S>>,
}

struct PrefixProbe<'a, S> {
    catalog_stream: CheckpointStream<'a, S>,
    predecessor: LogPosition,
}

impl<'a, S: ObjectStore> CheckpointRecovery<'a, S> {
    pub(crate) async fn open(snapshot: &'a TakeoverSnapshot<'a, S>) -> Result<Self, RecoveryError> {
        Ok(Self {
            snapshot,
            remaining: checkpoint_uploaders(snapshot.store(), snapshot.head()).await?,
            active: None,
            stalled: VecDeque::new(),
            accepted: LogPoint::default(),
            catalog_error: None,
            slot_error: None,
            catalog_gap: false,
            recording: None,
            slot_open: false,
            physical_fallback: None,
            probes: Vec::new(),
        })
    }

    pub(crate) fn allow_physical_fallback(&mut self) {
        self.physical_fallback = self.snapshot.checkpoint_retention;
    }

    pub(crate) fn record_plan(&mut self) {
        self.recording = Some(CheckpointReadPlan::default());
    }

    pub(crate) fn take_plan(&mut self) -> Option<CheckpointReadPlan> {
        self.recording.take()
    }

    pub(crate) async fn next_entry(
        &mut self,
        mut remaining_slots: Option<&mut u64>,
    ) -> Result<Option<LogEntry>, RecoveryError> {
        loop {
            if self.active.is_none() {
                self.active = self.next_available_stream()?;
            }
            let Some(stream) = &mut self.active else {
                return self
                    .slot_error
                    .take()
                    .or_else(|| self.catalog_error.take().map(Into::into))
                    .map_or(Ok(None), Err);
            };
            let step = stream
                .next(
                    self.snapshot,
                    self.accepted,
                    &mut self.catalog_error,
                    remaining_slots.as_deref_mut(),
                    self.physical_fallback.is_some(),
                )
                .await;
            match step {
                Ok(CheckpointStep::Entry(entry, class, sequence)) => {
                    if let Some(plan) = &mut self.recording {
                        plan.record(
                            self.slot_open,
                            &stream.incarnation,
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
                Ok(CheckpointStep::Complete) => {
                    self.park_stream();
                    self.probe_prefix(None)?;
                }
                Ok(CheckpointStep::SlotEnd(blocked)) => self.probe_prefix(blocked)?,
                Ok(CheckpointStep::Gap) => {
                    self.catalog_gap |= !stream.physical;
                    self.probe_prefix(None)?;
                }
                Ok(CheckpointStep::Continue) => {}
                Err(error) => {
                    self.handle_stream_error(error)?;
                    self.probe_prefix(None)?;
                }
            }
            tokio::task::yield_now().await;
        }
    }

    fn next_available_stream(&mut self) -> Result<Option<CheckpointStream<'a, S>>, RecoveryError> {
        if !self.probes.is_empty() {
            if let Some(index) = self.ready_probe() {
                let mut stream = self.probes.remove(index).catalog_stream;
                stream.open_window(self.snapshot, self.accepted, true)?;
                return Ok(Some(stream));
            }
            if let Some(stream) = self.next_prefix_stream()? {
                return Ok(Some(stream));
            }
            return Ok(self.probes.pop().map(|probe| probe.catalog_stream));
        }
        Ok(self.next_stream()?.or_else(|| self.next_physical_stream()))
    }

    fn next_prefix_stream(&mut self) -> Result<Option<CheckpointStream<'a, S>>, RecoveryError> {
        // After a slot failure or catalog gap, a queued uploader may hold the
        // only surviving prefix. Keep the blocked catalog cursor parked.
        if (self.catalog_gap || self.slot_error.is_some())
            && let Some(stream) = self.next_stream()?
        {
            return Ok(Some(stream));
        }
        Ok(self.next_physical_stream())
    }

    fn next_stream(&mut self) -> Result<Option<CheckpointStream<'a, S>>, RecoveryError> {
        if let Some(index) = self.stalled.iter().position(|stream| {
            !stream.physical
                && (stream.discovery.is_some() || stream.is_ready(self.accepted.position))
        }) {
            return Ok(self.stalled.remove(index));
        }
        self.remaining
            .pop_front()
            .map(|uploader| CheckpointStream::new(self.snapshot.head().generation, uploader))
            .transpose()
    }

    fn next_physical_stream(&mut self) -> Option<CheckpointStream<'a, S>> {
        let retention = self.physical_fallback?;
        let after = self.accepted.position;
        let index = self.stalled.iter_mut().position(|stream| {
            if after >= stream.through || stream.discovery.is_some() {
                return false;
            }
            if !stream.physical {
                stream.extend_to_physical_end(retention);
            }
            stream.is_ready(after)
        })?;
        self.stalled.remove(index)
    }

    fn ready_probe(&self) -> Option<usize> {
        self.probes
            .iter()
            .position(|probe| self.accepted.position >= probe.predecessor)
    }

    fn resume_ready_bookmark(&mut self) -> bool {
        // Try ready bookmarks before another forward slot spends the budget.
        let after = self.accepted.position;
        if let Some(stream) = self
            .active
            .as_mut()
            .filter(|stream| stream.bookmark_ready(after))
        {
            stream.reading = None;
            return true;
        }
        let Some(index) = self
            .stalled
            .iter()
            .position(|stream| stream.bookmark_ready(after))
        else {
            return false;
        };
        let stream = self.stalled.remove(index);
        self.park_stream();
        self.active = stream;
        true
    }

    fn probe_prefix(&mut self, blocked: Option<LogPosition>) -> Result<(), RecoveryError> {
        self.slot_open = false;
        if self.ready_probe().is_some() {
            self.park_stream();
            return Ok(());
        }
        if self.physical_fallback.is_some() && self.resume_ready_bookmark() {
            return Ok(());
        }
        let Some(predecessor) = blocked.map(|position| LogPosition(position.0 - 1)) else {
            return Ok(());
        };
        if self.physical_fallback.is_some()
            && predecessor > self.accepted.position
            && self.active.as_ref().is_some_and(|stream| !stream.physical)
            && let Some(stream) = self.next_prefix_stream()?
            && let Some(mut catalog_stream) = self.active.replace(stream)
        {
            // Resume at the bookmark once its predecessor is available, or
            // continue the catalog scan if every prefix probe stalls.
            catalog_stream.reading = None;
            self.probes.push(PrefixProbe {
                catalog_stream,
                predecessor,
            });
        }
        Ok(())
    }

    fn handle_stream_error(&mut self, error: RecoveryError) -> Result<(), RecoveryError> {
        if self.physical_fallback.is_none() || !is_slot_read_error(&error) {
            return Err(error);
        }
        let Some(stream) = &mut self.active else {
            return Err(error);
        };
        let Some((class, replay)) = stream.reading.take() else {
            return Err(error);
        };
        // Stop at the failed slot. Earlier bookmarks may still become usable
        // when another protected copy supplies their predecessors.
        if let Some(window) = stream.windows.get_mut(&class) {
            window.stop_at(replay.current_slot(), None, None);
        }
        if self
            .slot_error
            .as_ref()
            .is_none_or(|previous| !is_slot_outage(previous) && is_slot_outage(&error))
        {
            self.slot_error = Some(error);
        }
        Ok(())
    }

    fn park_stream(&mut self) {
        self.slot_open = false;
        if let Some(mut stream) = self.active.take() {
            stream.reading = None;
            let can_extend = self.physical_fallback.is_some()
                && !stream.physical
                && self.accepted.position < stream.through;
            if can_extend
                || stream.discovery.is_some()
                || stream
                    .windows
                    .values()
                    .any(PublishedWindow::has_unread_slots)
            {
                self.stalled.push_back(stream);
            }
        }
    }
}

enum CheckpointStep {
    Entry(LogEntry, RetentionClass, NonZeroU64),
    SlotEnd(Option<LogPosition>),
    Gap,
    Continue,
    Complete,
}

struct CheckpointStream<'a, S> {
    incarnation: ArchiveIncarnation,
    through: LogPosition,
    physical: bool,
    discovery: Option<CatalogDiscovery>,
    windows: BTreeMap<RetentionClass, PublishedWindow>,
    reading: Option<(RetentionClass, CheckpointReplay<'a, S>)>,
}

impl<'a, S: ObjectStore> CheckpointStream<'a, S> {
    fn new(generation: u64, uploader: CheckpointUploader) -> Result<Self, RecoveryError> {
        let CheckpointUploader {
            incarnation,
            through,
        } = uploader;
        let discovery =
            CatalogDiscovery::new(generation, &incarnation.node_id, incarnation.node_epoch)?;
        Ok(Self {
            incarnation,
            through,
            physical: false,
            discovery: Some(discovery),
            windows: BTreeMap::new(),
            reading: None,
        })
    }

    async fn next(
        &mut self,
        snapshot: &TakeoverSnapshot<'a, S>,
        accepted: LogPoint,
        catalog_error: &mut Option<ReplayError>,
        remaining_slots: Option<&mut u64>,
        protected_recovery: bool,
    ) -> Result<CheckpointStep, RecoveryError> {
        if self.physical && accepted.position >= self.through {
            self.windows.clear();
            return Ok(CheckpointStep::Complete);
        }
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
        if self.open_window(snapshot, accepted, protected_recovery)? {
            return Ok(CheckpointStep::Continue);
        }
        let Some(discovery) = &mut self.discovery else {
            return Ok(CheckpointStep::Complete);
        };
        match discovery.next(snapshot.store()).await? {
            CatalogDiscoveryStep::Catalog(catalog) => {
                record_catalog_windows(
                    &mut self.windows,
                    &catalog,
                    &snapshot.head().partition_id,
                    snapshot.checkpoint_retention,
                    !protected_recovery,
                );
            }
            CatalogDiscoveryStep::Complete => {
                self.discovery = None;
                return Ok(CheckpointStep::Complete);
            }
            CatalogDiscoveryStep::Invalid { path, error } => {
                catalog_error.get_or_insert(ReplayError::InvalidCatalog { path, error });
            }
            CatalogDiscoveryStep::Continue | CatalogDiscoveryStep::Missing(_) => {}
        }
        Ok(CheckpointStep::Continue)
    }

    fn is_ready(&self, after: LogPosition) -> bool {
        (!self.physical || after < self.through)
            && self.windows.values().any(|window| window.is_ready(after))
    }

    fn bookmark_ready(&self, after: LogPosition) -> bool {
        (!self.physical || after < self.through)
            && self
                .windows
                .values()
                .any(|window| window.bookmark_ready(after))
    }

    fn open_window(
        &mut self,
        snapshot: &TakeoverSnapshot<'a, S>,
        accepted: LogPoint,
        resume_bookmark: bool,
    ) -> Result<bool, ReplayError> {
        let head = snapshot.head();
        let Some((class, start, limit)) = resume_window(
            &mut self.windows,
            accepted.position,
            head.retention_class,
            resume_bookmark,
        ) else {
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
        match replay
            .next(remaining_slots, |epoch| {
                retention.is_none_or(|policy| policy.allows(epoch, class))
            })
            .await?
        {
            ReplayStep::Entry(entry) => {
                return Ok(CheckpointStep::Entry(
                    entry,
                    class,
                    NonZeroU64::new(replay.slot_sequence()).ok_or(ReplayError::Anchor)?,
                ));
            }
            ReplayStep::HistoryPending { .. } => return Ok(CheckpointStep::Continue),
            ReplayStep::SegmentEnd { sequence } => {
                let blocked = replay.take_blocked();
                window.finish_slot(sequence, blocked);
                if !window.bookmark_ready(accepted) {
                    return Ok(CheckpointStep::SlotEnd(blocked));
                }
            }
            ReplayStep::Gap { sequence } => {
                window.stop_at(sequence, NonZeroU64::new(sequence), Some(accepted));
                self.reading = None;
                return Ok(CheckpointStep::Gap);
            }
            ReplayStep::Fenced(fence) => {
                window.stop_at(fence.sequence, None, None);
            }
            ReplayStep::CatalogEnd => {
                self.reading = None;
                return Ok(CheckpointStep::Continue);
            }
        }
        self.reading = None;
        Ok(CheckpointStep::SlotEnd(None))
    }

    fn extend_to_physical_end(&mut self, retention: &CheckpointRetentionPolicy) {
        self.physical = true;
        // Keep the verified cursor, including known gaps and fences. Unindexed
        // classes start at slot one. All new reads still spend the caller's budget.
        for class in retention.protected_classes() {
            self.windows
                .entry(class)
                .and_modify(PublishedWindow::extend_to_physical_end)
                .or_insert_with(|| PublishedWindow::new(LogPosition(1), u64::MAX));
        }
    }
}

fn is_slot_read_error(error: &RecoveryError) -> bool {
    matches!(
        error,
        RecoveryError::Replay(
            ReplayError::Archive(ArchiveReadError::Format(_) | ArchiveReadError::Store(_))
                | ReplayError::Frame(_)
                | ReplayError::JournalChain(_)
                | ReplayError::Position { .. }
                | ReplayError::UnsupportedVersion(_)
        )
    )
}

fn is_slot_outage(error: &RecoveryError) -> bool {
    matches!(error, RecoveryError::Replay(ReplayError::Archive(error)) if error.is_store_outage())
}
