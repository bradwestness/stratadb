//! Checks the synchronous A5 upload boundary against the sealed STSG journal.

use std::cmp::Ordering;
use std::num::NonZeroUsize;

use strata_substrate::{Epoch, LogEntry, LogPoint, LogPosition, ObjectPath, ObjectStore};

use crate::archive::TakeoverSnapshot;
use crate::repl::degraded::{
    DegradedHistory, parse_degraded_segment_path, validate_degraded_segment,
};
use crate::repl::{DegradedSegment, MAX_REPL_RPC_BYTES, ReplError, ReplicaState, decode_rpc};

use super::{FencedRestoreError, VerifiedPrefix};

const PAGE_SIZE: NonZeroUsize = NonZeroUsize::new(64).unwrap();

/// Checks surviving uploads against the verified anchor and replay suffix.
/// Use ordinary recovery's history bounds for retired uploads. A successor
/// barrier can commit records beyond the uploading owner's own watermark.
/// During activation, also verify earlier uploads from this claim against its proposed barrier.
pub(super) async fn verify_replay_uploads<S: ObjectStore>(
    snapshot: &TakeoverSnapshot<'_, S>,
    activation_epoch: Epoch,
    prefix: &VerifiedPrefix,
    local: &ReplicaState,
    barrier: Option<&LogEntry>,
) -> Result<(), FencedRestoreError> {
    let mut history = DegradedHistory::default();
    visit_uploads(snapshot, async |upload| {
        let through = match upload.epoch.cmp(&activation_epoch) {
            // The pinned watermark was checked before this scan. A predecessor
            // PUT alone cannot acknowledge a write after the claim CAS.
            Ordering::Equal if barrier.is_some() || snapshot.head().sealed_recovery_required => {
                Some(upload.end.min(prefix.through.position))
            }
            Ordering::Equal => Some(upload.end),
            Ordering::Less => history
                .retained_end(snapshot.store(), snapshot.head(), upload.epoch, upload.end)
                .await
                .map_err(ReplError::from)?,
            Ordering::Greater => {
                if let Some(barrier) = barrier.filter(|barrier| upload.epoch == barrier.epoch) {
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
                if upload.epoch >= snapshot.head().epoch {
                    return Err(FencedRestoreError::LaterDegradedUpload(upload.epoch));
                }
                // Pinned history proves the intervening claims abandoned.
                None
            }
        };
        if let Some(through) = through.filter(|&through| through >= upload.start) {
            let segment = upload.read(snapshot).await?;
            for entry in segment
                .entries
                .iter()
                .take_while(|entry| entry.position <= through)
            {
                if !prefix.matches_entry(entry, local).await {
                    return Err(FencedRestoreError::DegradedCoverage(LogPoint {
                        position: entry.position,
                        epoch: entry.epoch,
                    }));
                }
            }
        }
        Ok(())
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
        // The pinned, unactivated head has already fenced acknowledgements by
        // the old owner. A5 puts precede its final authority check, so any upload
        // it could acknowledge predates this scan.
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
