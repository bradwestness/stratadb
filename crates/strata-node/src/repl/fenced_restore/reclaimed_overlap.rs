//! Compares overlapping records with the canonical reclaimed archive.

use std::cmp::Ordering;
use std::collections::{BTreeMap, btree_map::Entry};

use sha2::{Digest, Sha256};
use strata_substrate::{
    Epoch, LogDevice, LogEntry, LogPoint, LogPosition, LogReplayAnchor, ObjectStore,
};

use crate::archive::{TakeoverSnapshot, starts_checkpoint_scan};
use crate::coord::head::SealedRecoveryAnchor;
use crate::repl::recovery_anchor::{ArchivedTranscript, hash_entry};
use crate::repl::replica_replay::confirmed_anchor;
use crate::repl::{ReplError, ReplicaState};

use super::{FencedRestoreError, MAX_FENCED_RESTORE_ENTRIES, ReplayBudget};

const WINDOW: u64 = MAX_FENCED_RESTORE_ENTRIES as u64;
const _: () = assert!(crate::repl::MAX_ENTRIES_PER_RPC <= MAX_FENCED_RESTORE_ENTRIES);

/// Sorted upload starts let us compare finished windows in order. A validated
/// upload fits in two adjacent windows, so both use evidence from one GET.
pub(super) struct HistoricalWindows {
    end: LogPosition,
    current: HistoricalOverlap,
    next: HistoricalOverlap,
    covered: u64,
    mismatch: Option<LogPoint>,
}

impl HistoricalWindows {
    pub(super) fn new() -> Self {
        Self {
            end: LogPosition(WINDOW),
            current: HistoricalOverlap::default(),
            next: HistoricalOverlap::default(),
            covered: 0,
            mismatch: None,
        }
    }

    pub(super) async fn advance(
        &mut self,
        start: LogPosition,
        overlap: &mut ReplayOverlap<'_, '_, impl ObjectStore, impl LogDevice>,
        remaining: &mut u64,
    ) -> Result<(), FencedRestoreError> {
        while start > self.end {
            self.compare_current(overlap, remaining).await?;
            self.current = std::mem::take(&mut self.next);
            self.end = if self.current.len() == 0 {
                LogPosition(start.0.saturating_add(WINDOW - 1))
            } else {
                LogPosition(self.end.0.saturating_add(WINDOW))
            };
        }
        Ok(())
    }

    pub(super) fn record(&mut self, entry: &LogEntry) -> Result<(), FencedRestoreError> {
        if entry.position <= self.end {
            self.current.record(entry)
        } else {
            self.next.record(entry)
        }
    }

    pub(super) async fn finish(
        mut self,
        cut: LogPosition,
        overlap: &mut ReplayOverlap<'_, '_, impl ObjectStore, impl LogDevice>,
        remaining: &mut u64,
    ) -> Result<(Option<LogPoint>, LogPosition), FencedRestoreError> {
        self.compare_current(overlap, remaining).await?;
        self.current = std::mem::take(&mut self.next);
        self.compare_current(overlap, remaining).await?;
        let uploaded = if self.covered == cut.0 {
            cut
        } else {
            LogPosition(0)
        };
        Ok((self.mismatch, uploaded))
    }

    async fn compare_current(
        &mut self,
        overlap: &mut ReplayOverlap<'_, '_, impl ObjectStore, impl LogDevice>,
        remaining: &mut u64,
    ) -> Result<(), FencedRestoreError> {
        let window = std::mem::take(&mut self.current);
        self.covered += window.len();
        if self.mismatch.is_none() {
            self.mismatch = window.compare(overlap, remaining).await?;
        }
        Ok(())
    }
}

/// Comparisons for one position window across unordered legacy upload pages.
#[derive(Default)]
struct HistoricalOverlap {
    entries: BTreeMap<LogPosition, UploadedEntry>,
    budget: ReplayBudget,
}

struct UploadedEntry {
    fingerprint: EntryFingerprint,
    conflicting_epoch: Option<Epoch>,
}

// The canonical transcript is already verified by digest. Keep fixed-size
// fingerprints for the removed entries, whose payloads cannot be read locally.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct EntryFingerprint {
    epoch: Epoch,
    digest: [u8; 32],
}

impl From<&LogEntry> for EntryFingerprint {
    fn from(entry: &LogEntry) -> Self {
        let mut digest = Sha256::new();
        hash_entry(&mut digest, entry);
        Self {
            epoch: entry.epoch,
            digest: digest.finalize().into(),
        }
    }
}

impl UploadedEntry {
    fn record_copy(&mut self, fingerprint: EntryFingerprint) {
        // Keep the lowest fingerprint and the earliest epoch among conflicting copies.
        match fingerprint.cmp(&self.fingerprint) {
            Ordering::Less => {
                self.conflicting_epoch = Some(self.fingerprint.epoch);
                self.fingerprint = fingerprint;
            }
            Ordering::Greater => {
                self.conflicting_epoch = Some(
                    self.conflicting_epoch
                        .map_or(fingerprint.epoch, |epoch| epoch.min(fingerprint.epoch)),
                );
            }
            Ordering::Equal => {}
        }
    }
}

impl HistoricalOverlap {
    pub(super) fn len(&self) -> u64 {
        self.entries.len() as u64
    }

    pub(super) fn record(&mut self, entry: &LogEntry) -> Result<(), FencedRestoreError> {
        match self.entries.entry(entry.position) {
            Entry::Vacant(slot) => {
                self.budget.add(size_of::<(LogPosition, UploadedEntry)>())?;
                slot.insert(UploadedEntry {
                    fingerprint: entry.into(),
                    conflicting_epoch: None,
                });
            }
            Entry::Occupied(mut slot) => {
                slot.get_mut().record_copy(entry.into());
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
            let mismatch_epoch = if overlap
                .matches_archived_at(position, remaining_slots, |entry| {
                    EntryFingerprint::from(entry) == saved.fingerprint
                })
                .await?
            {
                saved.conflicting_epoch
            } else {
                Some(saved.fingerprint.epoch)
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
        if self
            .attachment
            .as_ref()
            .is_none_or(|anchor| entry.position > anchor.base.point.position)
        {
            return Ok(self.local.matches_entry(entry).await);
        }
        self.matches_archived_at(entry.position, remaining_slots, |saved| entry == saved)
            .await
    }

    async fn matches_archived_at(
        &mut self,
        position: LogPosition,
        remaining_slots: &mut u64,
        matches_entry: impl FnOnce(&LogEntry) -> bool + Send,
    ) -> Result<bool, FencedRestoreError> {
        let Some(base) = self
            .attachment
            .as_ref()
            .map(|anchor| anchor.base.point)
            .filter(|base| position <= base.position)
        else {
            return Err(FencedRestoreError::InvalidTakeover);
        };
        let result =
            Box::pin(self.matches_reclaimed(base, position, remaining_slots, matches_entry)).await;
        // A stale snapshot cannot establish either a comparison failure or a mismatch.
        if !matches!(result, Ok(true)) {
            self.snapshot.verify_current().await?;
        }
        result
    }

    async fn matches_reclaimed(
        &mut self,
        base: LogPoint,
        position: LogPosition,
        remaining_slots: &mut u64,
        matches_entry: impl FnOnce(&LogEntry) -> bool + Send,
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
            .matches(self.snapshot, position, remaining_slots, matches_entry)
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
        position: LogPosition,
        remaining_slots: &mut u64,
        matches_entry: impl FnOnce(&LogEntry) -> bool + Send,
    ) -> Result<bool, FencedRestoreError> {
        if self
            .entry
            .as_ref()
            .is_some_and(|saved| starts_checkpoint_scan(Some(saved.position), position))
        {
            // A recovered copy may restart earlier in this same stream. Verify
            // the previous comparisons through the cut before rewinding.
            self.transcript.finish(remaining_slots).await?;
            *self = Self::open(snapshot, self.cut.clone()).await?;
        }
        while self
            .entry
            .as_ref()
            .is_none_or(|saved| saved.position < position)
        {
            self.entry = Some(
                self.transcript
                    .next(Some(remaining_slots))
                    .await?
                    .ok_or(FencedRestoreError::Anchor(self.cut.point))?,
            );
        }
        Ok(self
            .entry
            .as_ref()
            .filter(|entry| entry.position == position)
            .is_some_and(matches_entry))
    }
}
