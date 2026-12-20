//! Checks the synchronous A5 upload boundary against the sealed STSG journal.

use std::cmp::Ordering;
use std::num::NonZeroUsize;

use strata_substrate::{
    Epoch, LogDevice, LogEntry, LogPoint, LogPosition, ObjectPath, ObjectStore,
};

use crate::archive::TakeoverSnapshot;
use crate::repl::degraded::{
    DegradedHistory, parse_degraded_segment_path, validate_degraded_segment,
};
use crate::repl::{DegradedSegment, MAX_REPL_RPC_BYTES, ReplError, ReplicaState, decode_rpc};

use super::reclaimed_overlap::{HistoricalOverlap, ReplayOverlap};
use super::{FencedRestoreError, VerifiedPrefix};

const PAGE_SIZE: NonZeroUsize = NonZeroUsize::new(64).unwrap();

pub(crate) async fn verify_trim_upload_budget(
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    cut: LogPosition,
) -> Result<(), FencedRestoreError> {
    let mut history = DegradedHistory::default();
    let mut historical = HistoricalOverlap::default();
    let epoch = snapshot.head().epoch;
    visit_uploads(snapshot, async |upload| {
        let through = match upload.epoch.cmp(&epoch) {
            Ordering::Equal => Some(upload.end.min(cut)),
            Ordering::Less => upload.retired_end(snapshot, &mut history, cut).await?,
            Ordering::Greater => return Err(FencedRestoreError::LaterDegradedUpload(upload.epoch)),
        };
        upload
            .visit_entries(snapshot, through, async |entry| historical.record(entry))
            .await
    })
    .await
}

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
    if prefix.attachment.is_some() {
        return Box::pin(verify_reclaimed_uploads(
            snapshot,
            activation_epoch,
            prefix,
            local,
            log,
            check,
        ))
        .await;
    }
    scan_upload_coverage(
        snapshot,
        activation_epoch,
        prefix,
        local,
        check,
        async |entry| verify_prefix_entry(prefix, local, entry).await,
    )
    .await?;
    Ok(LogPosition(0))
}

async fn verify_reclaimed_uploads<S: ObjectStore>(
    snapshot: &TakeoverSnapshot<'_, S>,
    activation_epoch: Epoch,
    prefix: &VerifiedPrefix,
    local: &ReplicaState,
    log: &impl LogDevice,
    check: UploadCheck<'_>,
) -> Result<LogPosition, FencedRestoreError> {
    let expected = prefix
        .attachment
        .as_ref()
        .ok_or(FencedRestoreError::InvalidTakeover)?;
    let mut overlap = ReplayOverlap::new(snapshot, local, log).await?;
    overlap.require_attachment(expected)?;
    let before_claim = matches!(check, UploadCheck::BeforeClaim);
    let mut budget = prefix.canonical_reads.lock().await;
    let allowance = budget
        .legacy_allowance(before_claim)
        .ok_or(FencedRestoreError::InvalidTakeover)?;
    let mut remaining = allowance;
    let result: Result<_, FencedRestoreError> = async {
        let mut historical = HistoricalOverlap::default();
        scan_upload_coverage(
            snapshot,
            activation_epoch,
            prefix,
            local,
            check,
            async |entry| {
                if entry.position <= expected.base.point.position {
                    return historical.record(entry);
                }
                verify_prefix_entry(prefix, local, entry).await
            },
        )
        .await?;
        let cut = expected.base.point.position;
        let uploaded = if historical.covers_cut(cut) {
            cut
        } else {
            LogPosition(0)
        };
        let mismatch = historical.compare(&mut overlap, &mut remaining).await?;
        // An unequal archived entry is provisional until the complete cut
        // and the live attachment have been verified.
        if overlap.finish(&mut remaining).await?.as_ref() != Some(expected) {
            return Err(ReplError::ReplayAnchorChanged.into());
        }
        Ok((mismatch, uploaded))
    }
    .await;
    budget.charge_legacy(before_claim, allowance - remaining);
    snapshot.verify_current().await?;
    prefix.verify_attachment(log)?;
    let (mismatch, uploaded) = result?;
    match mismatch {
        Some(point) => Err(FencedRestoreError::DegradedCoverage(point)),
        None => Ok(uploaded),
    }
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

async fn scan_upload_coverage<S: ObjectStore>(
    snapshot: &TakeoverSnapshot<'_, S>,
    activation_epoch: Epoch,
    prefix: &VerifiedPrefix,
    local: &ReplicaState,
    check: UploadCheck<'_>,
    mut verify_entry: impl AsyncFnMut(&LogEntry) -> Result<(), FencedRestoreError>,
) -> Result<(), FencedRestoreError> {
    let mut history = DegradedHistory::default();
    visit_uploads(snapshot, async |upload| {
        let through = match upload.epoch.cmp(&activation_epoch) {
            // The pinned watermark guarantees the acknowledged tail is within
            // the prefix. A predecessor PUT can extend beyond that boundary.
            Ordering::Equal => {
                Some(check.predecessor_end(snapshot, upload.end, prefix.through.position))
            }
            Ordering::Less => {
                upload
                    .retired_end(snapshot, &mut history, upload.end)
                    .await?
            }
            Ordering::Greater => {
                if let UploadCheck::Activate(barrier) = check
                    && upload.epoch == barrier.epoch
                {
                    return verify_claim_upload(
                        snapshot,
                        upload,
                        barrier.position,
                        async |entry| {
                            if entry.position == barrier.position {
                                return entry == barrier;
                            }
                            prefix.matches_entry(entry, local).await
                        },
                    )
                    .await;
                }
                if upload.epoch > snapshot.head().epoch
                    || (upload.epoch == snapshot.head().epoch && !check.abandons_head(snapshot))
                {
                    return Err(FencedRestoreError::LaterDegradedUpload(upload.epoch));
                }
                // Pinned history proves the intervening claims abandoned.
                None
            }
        };
        upload
            .visit_entries(snapshot, through, &mut verify_entry)
            .await
    })
    .await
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
        if let Some(through) = through.filter(|&through| through >= self.start) {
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
    let prefix = ObjectPath::parse(format!(
        "partitions/{}/degraded",
        snapshot.head().partition_id
    ))
    .map_err(|err| ReplError::Codec(format!("invalid degraded prefix: {err}")))?;
    let prefix_slash = format!("{prefix}/");
    let mut continuation = None;
    loop {
        let page = snapshot
            .store()
            .list_child_objects_page(&prefix, continuation.as_deref(), PAGE_SIZE)
            .await
            .map_err(ReplError::from)?;
        for path in page.paths {
            let (epoch, start, end) = parse_degraded_segment_path(&prefix_slash, &path)?;
            visit(Upload {
                path,
                epoch,
                start,
                end,
            })
            .await?;
        }
        continuation = page.continuation;
        if continuation.is_none() {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
}
