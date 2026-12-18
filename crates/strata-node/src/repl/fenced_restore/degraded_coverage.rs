//! Checks the synchronous A5 upload boundary against the sealed STSG journal.

use std::num::NonZeroUsize;

use strata_substrate::{LogEntry, LogPoint, LogPosition, ObjectPath, ObjectStore};

use crate::archive::TakeoverSnapshot;
use crate::repl::degraded::{parse_degraded_segment_path, validate_degraded_segment};
use crate::repl::{DegradedSegment, MAX_REPL_RPC_BYTES, ReplError, decode_rpc};

use super::FencedRestoreError;

const PAGE_SIZE: NonZeroUsize = NonZeroUsize::new(64).unwrap();

/// The farthest durable upload from the last activated epoch. The activation
/// barrier covers earlier epochs. Within the last epoch, log matching (A2) and
/// single ownership (I4) make a matching upload tip evidence of the prefix.
pub(super) struct Coverage(Option<LogEntry>);

impl Coverage {
    pub(super) async fn load<S: ObjectStore>(
        snapshot: &TakeoverSnapshot<'_, S>,
        activation: LogPoint,
        anchor: LogPoint,
    ) -> Result<Self, FencedRestoreError> {
        let Some(upload) = latest_upload(snapshot, activation).await? else {
            return Ok(Self(None));
        };
        if upload.end <= anchor.position {
            // The caller has already verified this local prefix. An anchor at or
            // beyond the activation point is checked against the epoch by replay.
            return Ok(Self(None));
        }
        let required = LogPoint {
            position: upload.end,
            epoch: activation.epoch,
        };
        let object = snapshot
            .store()
            .get(&upload.path, Some(0..(MAX_REPL_RPC_BYTES as u64 + 1)))
            .await
            .map_err(ReplError::from)?;
        let mut segment: DegradedSegment = decode_rpc(&object.bytes)?;
        validate_degraded_segment(
            &segment,
            &snapshot.head().partition_id,
            activation.epoch,
            upload.start,
            upload.end,
        )?;
        let last = segment
            .entries
            .pop()
            .filter(|entry| entry.epoch == activation.epoch)
            .ok_or(FencedRestoreError::DegradedCoverage(required))?;
        Ok(Self(Some(last)))
    }

    pub(super) fn check_entry(&mut self, entry: &LogEntry) {
        if self.0.as_ref() == Some(entry) {
            self.0 = None;
        }
    }

    pub(super) fn finish(self) -> Result<(), FencedRestoreError> {
        if let Some(required) = self.0 {
            return Err(FencedRestoreError::DegradedCoverage(LogPoint {
                position: required.position,
                epoch: required.epoch,
            }));
        }
        Ok(())
    }
}

struct Upload {
    path: ObjectPath,
    start: LogPosition,
    end: LogPosition,
}

async fn latest_upload<S: ObjectStore>(
    snapshot: &TakeoverSnapshot<'_, S>,
    activation: LogPoint,
) -> Result<Option<Upload>, FencedRestoreError> {
    let prefix = ObjectPath::parse(format!(
        "partitions/{}/degraded",
        snapshot.head().partition_id
    ))
    .map_err(|err| ReplError::Codec(format!("invalid degraded prefix: {err}")))?;
    let prefix_slash = format!("{prefix}/");
    let mut continuation = None;
    let mut latest: Option<Upload> = None;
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
            if epoch > activation.epoch {
                return Err(FencedRestoreError::LaterDegradedUpload(epoch));
            }
            if epoch == activation.epoch
                && end >= activation.position
                && latest.as_ref().is_none_or(|upload| end > upload.end)
            {
                latest = Some(Upload { path, start, end });
            }
        }
        continuation = page.continuation;
        if continuation.is_none() {
            return Ok(latest);
        }
        tokio::task::yield_now().await;
    }
}
