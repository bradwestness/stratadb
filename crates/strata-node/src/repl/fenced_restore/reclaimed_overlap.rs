//! Compares overlapping records with the canonical reclaimed archive.

use std::cmp::Ordering;
use std::collections::{BTreeMap, btree_map::Entry};

use strata_substrate::{
    Epoch, LogDevice, LogEntry, LogPoint, LogPosition, LogReplayAnchor, ObjectStore,
};

use crate::archive::{TakeoverSnapshot, starts_checkpoint_scan};
use crate::coord::head::SealedRecoveryAnchor;
use crate::repl::recovery_anchor::ArchivedTranscript;
use crate::repl::replica_replay::confirmed_anchor;
use crate::repl::{ReplError, ReplicaState, estimated_entry_wire_bytes};

use super::{FencedRestoreError, ReplayBudget};

/// Bounded comparisons for reclaimed legacy uploads across unordered listing pages.
#[derive(Default)]
pub(super) struct HistoricalOverlap {
    entries: BTreeMap<LogPosition, UploadedEntry>,
    budget: ReplayBudget,
}

struct UploadedEntry {
    entry: LogEntry,
    conflicting_epoch: Option<Epoch>,
    max_bytes: usize,
}

impl UploadedEntry {
    fn record_copy(&mut self, entry: &LogEntry) {
        // Keep the lowest (epoch, payload) and the lowest epoch among copies
        // that differ from it, so the mismatch names the earliest divergent epoch.
        match (entry.epoch, &entry.payload).cmp(&(self.entry.epoch, &self.entry.payload)) {
            Ordering::Less => {
                self.conflicting_epoch = Some(self.entry.epoch);
                self.entry = entry.clone();
            }
            Ordering::Greater => {
                self.conflicting_epoch = Some(
                    self.conflicting_epoch
                        .map_or(entry.epoch, |epoch| epoch.min(entry.epoch)),
                );
            }
            Ordering::Equal => {}
        }
    }
}

impl HistoricalOverlap {
    pub(super) fn covers_cut(&self, cut: LogPosition) -> bool {
        // The scanner only records distinct positive positions through this cut.
        u64::try_from(self.entries.len()) == Ok(cut.0)
    }

    pub(super) fn record(&mut self, entry: &LogEntry) -> Result<(), FencedRestoreError> {
        let bytes = estimated_entry_wire_bytes(entry);
        match self.entries.entry(entry.position) {
            Entry::Vacant(slot) => {
                self.budget.add(bytes)?;
                slot.insert(UploadedEntry {
                    entry: entry.clone(),
                    conflicting_epoch: None,
                    max_bytes: bytes,
                });
            }
            Entry::Occupied(mut slot) => {
                let saved = slot.get_mut();
                self.budget.grow(bytes.saturating_sub(saved.max_bytes))?;
                saved.max_bytes = saved.max_bytes.max(bytes);
                saved.record_copy(entry);
            }
        }
        Ok(())
    }

    pub(super) async fn compare(
        self,
        overlap: &mut ReplayOverlap<'_, '_, impl ObjectStore, impl LogDevice>,
        remaining_slots: &mut u64,
    ) -> Result<Option<LogPoint>, FencedRestoreError> {
        for (position, saved) in self.entries {
            let mismatch_epoch = if overlap.matches(&saved.entry, remaining_slots).await? {
                saved.conflicting_epoch
            } else {
                Some(saved.entry.epoch)
            };
            if let Some(epoch) = mismatch_epoch {
                return Ok(Some(LogPoint { position, epoch }));
            }
        }
        Ok(None)
    }
}

pub(super) struct ReplayOverlap<'a, 'r, S, L> {
    snapshot: &'a TakeoverSnapshot<'a, S>,
    local: &'r ReplicaState,
    log: &'r L,
    attachment: Option<LogReplayAnchor>,
    archived: Option<Box<ArchivedOverlap<'a, S>>>,
}

impl<'a, 'r, S: ObjectStore, L: LogDevice> ReplayOverlap<'a, 'r, S, L> {
    pub(super) async fn new(
        snapshot: &'a TakeoverSnapshot<'a, S>,
        local: &'r ReplicaState,
        log: &'r L,
    ) -> Result<Self, FencedRestoreError> {
        let attachment = local.reclaimed_startup_anchor(log).await;
        if attachment.is_err() {
            snapshot.verify_current().await?;
        }
        Ok(Self {
            snapshot,
            local,
            log,
            attachment: attachment?,
            archived: None,
        })
    }

    pub(super) fn require_attachment(&self, expected: &LogReplayAnchor) -> Result<(), ReplError> {
        if self.attachment.as_ref() != Some(expected) {
            return Err(ReplError::ReplayAnchorChanged);
        }
        Ok(())
    }

    pub(super) async fn matches(
        &mut self,
        entry: &LogEntry,
        remaining_slots: &mut u64,
    ) -> Result<bool, FencedRestoreError> {
        let Some(base) = self
            .attachment
            .as_ref()
            .map(|anchor| anchor.base.point)
            .filter(|base| entry.position <= base.position)
        else {
            return Ok(self.local.matches_entry(entry).await);
        };
        let result = Box::pin(self.matches_reclaimed(base, entry, remaining_slots)).await;
        // A stale snapshot cannot establish either a comparison failure or a mismatch.
        if !matches!(result, Ok(true)) {
            self.snapshot.verify_current().await?;
        }
        result
    }

    async fn matches_reclaimed(
        &mut self,
        base: LogPoint,
        entry: &LogEntry,
        remaining_slots: &mut u64,
    ) -> Result<bool, FencedRestoreError> {
        let archived = match &mut self.archived {
            Some(archived) => archived,
            slot @ None => {
                let cut = self
                    .local
                    .verified_reclaimed_checkpoint(self.log, self.snapshot.head(), base)
                    .await?
                    .ok_or(FencedRestoreError::Anchor(base))?;
                self.snapshot.verify_current().await?;
                slot.insert(Box::new(ArchivedOverlap::open(self.snapshot, cut).await?))
            }
        };
        archived
            .matches(self.snapshot, entry, remaining_slots)
            .await
    }

    pub(super) async fn finish(
        self,
        remaining_slots: &mut u64,
    ) -> Result<Option<LogReplayAnchor>, FencedRestoreError> {
        if let Some(mut archived) = self.archived {
            let result = Box::pin(archived.transcript.finish(remaining_slots)).await;
            self.snapshot.verify_current().await?;
            result?;
            let current = self
                .local
                .verified_reclaimed_checkpoint(self.log, self.snapshot.head(), archived.cut.point)
                .await;
            self.snapshot.verify_current().await?;
            if current?.as_ref() != Some(&archived.cut) {
                return Err(ReplError::ReplayAnchorChanged.into());
            }
        }
        if self.attachment.is_some() && confirmed_anchor(self.log)? != self.attachment {
            return Err(ReplError::ReplayAnchorChanged.into());
        }
        Ok(self.attachment)
    }
}

struct ArchivedOverlap<'a, S> {
    cut: SealedRecoveryAnchor,
    transcript: ArchivedTranscript<'a, S>,
    entry: Option<LogEntry>,
}

impl<'a, S: ObjectStore> ArchivedOverlap<'a, S> {
    async fn open(
        snapshot: &'a TakeoverSnapshot<'a, S>,
        cut: SealedRecoveryAnchor,
    ) -> Result<Self, FencedRestoreError> {
        let transcript = ArchivedTranscript::open(snapshot, cut.clone()).await?;
        Ok(Self {
            cut,
            transcript,
            entry: None,
        })
    }

    async fn matches(
        &mut self,
        snapshot: &'a TakeoverSnapshot<'a, S>,
        entry: &LogEntry,
        remaining_slots: &mut u64,
    ) -> Result<bool, FencedRestoreError> {
        if self
            .entry
            .as_ref()
            .is_some_and(|saved| starts_checkpoint_scan(Some(saved.position), entry.position))
        {
            // A recovered copy may restart earlier in this same stream. Verify
            // the previous comparisons through the cut before rewinding.
            self.transcript.finish(remaining_slots).await?;
            *self = Self::open(snapshot, self.cut.clone()).await?;
        }
        while self
            .entry
            .as_ref()
            .is_none_or(|saved| saved.position < entry.position)
        {
            self.entry = Some(
                self.transcript
                    .next(Some(remaining_slots))
                    .await?
                    .ok_or(FencedRestoreError::Anchor(self.cut.point))?,
            );
        }
        Ok(self.entry.as_ref() == Some(entry))
    }
}
