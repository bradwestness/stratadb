//! Checks the synchronous A5 upload boundary against the sealed STSG journal.

use std::cmp::Ordering;

use strata_substrate::{
    Epoch, LogDevice, LogEntry, LogPoint, LogPosition, ObjectPath, ObjectStore,
};

use crate::archive::TakeoverSnapshot;
use crate::repl::degraded::{
    DegradedHistory, DegradedListing, parse_degraded_segment_path, validate_degraded_segment,
};
use crate::repl::{DegradedSegment, MAX_REPL_RPC_BYTES, ReplError, ReplicaState, decode_rpc};

use super::reclaimed_overlap::{HistoricalWindows, ReplayOverlap};
use super::{FencedRestoreError, VerifiedPrefix};

pub(crate) async fn verify_trim_uploads(
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    cut: LogPosition,
) -> Result<(), FencedRestoreError> {
    let mut history = DegradedHistory::default();
    let epoch = snapshot.head().epoch;
    visit_uploads(snapshot, async |upload| {
        let through = match upload.epoch.cmp(&epoch) {
            Ordering::Equal if !snapshot.head().degraded => {
                return Err(ReplError::Codec(format!(
                    "unexpected degraded segment for non-degraded epoch {}",
                    epoch.0
                ))
                .into());
            }
            Ordering::Equal => Some(upload.end.min(cut)),
            Ordering::Less => upload.retired_end(snapshot, &mut history, cut).await?,
            Ordering::Greater => return Err(FencedRestoreError::LaterDegradedUpload(upload.epoch)),
        };
        if through.is_some_and(|end| end >= upload.start) {
            upload.read(snapshot).await?;
        }
        Ok(())
    })
    .await
}

#[derive(Clone, Copy)]
pub(super) enum UploadCheck<'a> {
    BeforeClaim,
    Restore,
    Activate(&'a LogEntry),
}

impl UploadCheck<'_> {
    fn predecessor_end(
        &self,
        snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
        end: LogPosition,
        tip: LogPosition,
    ) -> LogPosition {
        if matches!(self, Self::Restore) && !snapshot.head().sealed_recovery_required {
            return end;
        }
        end.min(tip)
    }

    fn abandons_head(&self, snapshot: &TakeoverSnapshot<'_, impl ObjectStore>) -> bool {
        matches!(self, Self::BeforeClaim) && !snapshot.head().activated
    }
}

/// Checks surviving uploads against the verified anchor and replay suffix.
/// Use ordinary recovery's history bounds for retired uploads. A successor
/// barrier can commit records beyond the uploading owner's own watermark.
/// During activation, also verify earlier uploads from this claim against its proposed barrier.
/// Returns the reclaimed upload floor when prior uploads back every removed entry.
pub(super) async fn verify_replay_uploads<S: ObjectStore>(
    snapshot: &TakeoverSnapshot<'_, S>,
    activation_epoch: Epoch,
    prefix: &VerifiedPrefix,
    local: &ReplicaState,
    log: &impl LogDevice,
    check: UploadCheck<'_>,
) -> Result<LogPosition, FencedRestoreError> {
    let coverage = UploadCoverage {
        snapshot,
        activation_epoch,
        prefix,
        local,
        check,
    };
    if prefix.attachment.is_some() {
        return Box::pin(coverage.verify_reclaimed(log)).await;
    }
    coverage.verify_retained().await?;
    Ok(LogPosition(0))
}

async fn verify_prefix_entry(
    prefix: &VerifiedPrefix,
    local: &ReplicaState,
    entry: &LogEntry,
) -> Result<(), FencedRestoreError> {
    if prefix.matches_entry(entry, local).await {
        return Ok(());
    }
    Err(FencedRestoreError::DegradedCoverage(LogPoint {
        position: entry.position,
        epoch: entry.epoch,
    }))
}

struct UploadCoverage<'a, 's, S> {
    snapshot: &'a TakeoverSnapshot<'s, S>,
    activation_epoch: Epoch,
    prefix: &'a VerifiedPrefix,
    local: &'a ReplicaState,
    check: UploadCheck<'a>,
}

impl<S: ObjectStore> UploadCoverage<'_, '_, S> {
    async fn verify_reclaimed(
        &self,
        log: &impl LogDevice,
    ) -> Result<LogPosition, FencedRestoreError> {
        let expected = self
            .prefix
            .attachment
            .as_ref()
            .ok_or(FencedRestoreError::InvalidTakeover)?;
        let mut overlap = ReplayOverlap::new(self.snapshot, self.local, log).await?;
        overlap.require_attachment(expected)?;
        let before_claim = matches!(self.check, UploadCheck::BeforeClaim);
        let mut budget = self.prefix.canonical_reads.lock().await;
        let allowance = budget
            .legacy_allowance(before_claim)
            .ok_or(FencedRestoreError::InvalidTakeover)?;
        let mut remaining = allowance;
        let result: Result<_, FencedRestoreError> = async {
            let (mismatch, uploaded) = self
                .compare_reclaimed(expected.base.point.position, &mut overlap, &mut remaining)
                .await?;
            // An unequal archived entry is provisional until the complete cut
            // and the live attachment have been verified.
            if overlap.finish(&mut remaining).await?.as_ref() != Some(expected) {
                return Err(ReplError::ReplayAnchorChanged.into());
            }
            Ok((mismatch, uploaded))
        }
        .await;
        budget.charge_legacy(before_claim, allowance - remaining);
        self.snapshot.verify_current().await?;
        self.prefix.verify_attachment(log)?;
        let (mismatch, uploaded) = result?;
        match mismatch {
            Some(point) => Err(FencedRestoreError::DegradedCoverage(point)),
            None => Ok(uploaded),
        }
    }

    async fn compare_reclaimed(
        &self,
        cut: LogPosition,
        overlap: &mut ReplayOverlap<'_, '_, S, impl LogDevice>,
        remaining: &mut u64,
    ) -> Result<(Option<LogPoint>, LogPosition), FencedRestoreError> {
        let mut uploads = Vec::new();
        visit_uploads(self.snapshot, async |upload| {
            uploads.push(upload);
            Ok(())
        })
        .await?;
        uploads.sort_unstable_by(|a, b| (a.start, &a.path).cmp(&(b.start, &b.path)));
        uploads.dedup_by(|a, b| a.path == b.path);
        let mut history = DegradedHistory::default();
        let mut windows = HistoricalWindows::new();
        for upload in uploads {
            windows
                .advance(upload.start.min(cut), overlap, remaining)
                .await?;
            self.scan_upload(upload, &mut history, async |entry| {
                if entry.position > cut {
                    return verify_prefix_entry(self.prefix, self.local, entry).await;
                }
                windows.record(entry)
            })
            .await?;
            tokio::task::yield_now().await;
        }
        windows.finish(cut, overlap, remaining).await
    }

    async fn verify_retained(&self) -> Result<(), FencedRestoreError> {
        let mut history = DegradedHistory::default();
        visit_uploads(self.snapshot, async |upload| {
            self.scan_upload(upload, &mut history, async |entry| {
                verify_prefix_entry(self.prefix, self.local, entry).await
            })
            .await
        })
        .await
    }

    async fn scan_upload(
        &self,
        upload: Upload,
        history: &mut DegradedHistory,
        verify_entry: impl AsyncFnMut(&LogEntry) -> Result<(), FencedRestoreError>,
    ) -> Result<(), FencedRestoreError> {
        let through = match upload.epoch.cmp(&self.activation_epoch) {
            // A predecessor PUT can extend beyond the pinned acknowledgement boundary.
            Ordering::Equal => Some(self.check.predecessor_end(
                self.snapshot,
                upload.end,
                self.prefix.through.position,
            )),
            Ordering::Less => {
                upload
                    .retired_end(self.snapshot, history, upload.end)
                    .await?
            }
            Ordering::Greater => return self.verify_later_upload(upload).await,
        };
        upload
            .visit_entries(self.snapshot, through, verify_entry)
            .await
    }

    async fn verify_later_upload(&self, upload: Upload) -> Result<(), FencedRestoreError> {
        if let UploadCheck::Activate(barrier) = self.check
            && upload.epoch == barrier.epoch
        {
            return verify_claim_upload(self.snapshot, upload, barrier.position, async |entry| {
                if entry.position == barrier.position {
                    return entry == barrier;
                }
                self.prefix.matches_entry(entry, self.local).await
            })
            .await;
        }
        if upload.epoch > self.snapshot.head().epoch
            || (upload.epoch == self.snapshot.head().epoch
                && !self.check.abandons_head(self.snapshot))
        {
            return Err(FencedRestoreError::LaterDegradedUpload(upload.epoch));
        }
        // Pinned history proves the intervening claims abandoned.
        Ok(())
    }
}

struct Upload {
    path: ObjectPath,
    epoch: Epoch,
    start: LogPosition,
    end: LogPosition,
}

impl Upload {
    async fn retired_end(
        &self,
        snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
        history: &mut DegradedHistory,
        through: LogPosition,
    ) -> Result<Option<LogPosition>, ReplError> {
        history
            .retained_end(
                snapshot.store(),
                snapshot.head(),
                self.epoch,
                self.end.min(through),
            )
            .await
            .map_err(ReplError::from)
    }

    async fn visit_entries(
        &self,
        snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
        through: Option<LogPosition>,
        mut visit: impl AsyncFnMut(&LogEntry) -> Result<(), FencedRestoreError>,
    ) -> Result<(), FencedRestoreError> {
        if let Some(through) = through.filter(|&end| end >= self.start) {
            let segment = self.read(snapshot).await?;
            for entry in segment
                .entries
                .iter()
                .take_while(|entry| entry.position <= through)
            {
                visit(entry).await?;
            }
        }
        Ok(())
    }

    async fn read<S: ObjectStore>(
        &self,
        snapshot: &TakeoverSnapshot<'_, S>,
    ) -> Result<DegradedSegment, ReplError> {
        let object = snapshot
            .store()
            .get(&self.path, Some(0..(MAX_REPL_RPC_BYTES as u64 + 1)))
            .await?;
        let segment = decode_rpc(&object.bytes)?;
        validate_degraded_segment(
            &segment,
            &snapshot.head().partition_id,
            self.epoch,
            self.start,
            self.end,
        )?;
        Ok(segment)
    }
}

/// A replay retry can encounter earlier uploads of the successor's prefix or barrier.
/// Validate every overlapping record before any new upload or head activation.
pub(in crate::repl) async fn verify_activation_uploads<S: ObjectStore>(
    snapshot: &TakeoverSnapshot<'_, S>,
    local: &ReplicaState,
    barrier: LogPosition,
) -> Result<(), FencedRestoreError> {
    visit_uploads(snapshot, async |upload| {
        if upload.epoch > snapshot.head().epoch {
            return Err(FencedRestoreError::LaterDegradedUpload(upload.epoch));
        }
        if upload.epoch == snapshot.head().epoch {
            return verify_claim_upload(snapshot, upload, barrier, async |entry| {
                local.matches_entry(entry).await
            })
            .await;
        }
        Ok(())
    })
    .await
}

async fn verify_claim_upload<S: ObjectStore>(
    snapshot: &TakeoverSnapshot<'_, S>,
    upload: Upload,
    barrier: LogPosition,
    matches_entry: impl AsyncFn(&LogEntry) -> bool,
) -> Result<(), FencedRestoreError> {
    if upload.end > barrier {
        return Err(FencedRestoreError::ActivationUploadMismatch(upload.end));
    }
    for entry in upload.read(snapshot).await?.entries {
        if !matches_entry(&entry).await {
            return Err(FencedRestoreError::ActivationUploadMismatch(entry.position));
        }
    }
    Ok(())
}

async fn visit_uploads<S: ObjectStore>(
    snapshot: &TakeoverSnapshot<'_, S>,
    mut visit: impl AsyncFnMut(Upload) -> Result<(), FencedRestoreError>,
) -> Result<(), FencedRestoreError> {
    let mut listing = DegradedListing::new(snapshot.store(), &snapshot.head().partition_id)?;
    while let Some(paths) = listing.next(ReplError::from).await? {
        for path in paths {
            let (epoch, start, end) = parse_degraded_segment_path(&listing.prefix_slash, &path)?;
            visit(Upload {
                path,
                epoch,
                start,
                end,
            })
            .await?;
        }
        tokio::task::yield_now().await;
    }
    Ok(())
}
