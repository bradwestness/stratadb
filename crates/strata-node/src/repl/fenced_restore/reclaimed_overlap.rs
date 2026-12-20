//! Compares planned sealed overlaps with the canonical reclaimed archive.

use strata_substrate::{LogDevice, LogEntry, LogPoint, LogReplayAnchor, ObjectStore};

use crate::archive::TakeoverSnapshot;
use crate::coord::head::SealedRecoveryAnchor;
use crate::repl::recovery_anchor::ArchivedTranscript;
use crate::repl::replica_replay::confirmed_anchor;
use crate::repl::{ReplError, ReplicaState};

use super::FencedRestoreError;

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
            .is_some_and(|saved| saved.position > entry.position)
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
