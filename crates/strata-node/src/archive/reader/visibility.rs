//! Applies owner history and acknowledgement bounds to frames read from one slot.

use strata_substrate::LogPosition;

use crate::coord::{OwnerHistoryEntry, PartitionState};

use super::super::run::UploadBounds;
use super::{ArchiveReadError, ArchiveReader, ArchivedSegment, PendingSegment};

impl PendingSegment {
    pub(super) fn record_uploads<'b>(
        &mut self,
        entries: impl IntoIterator<Item = &'b OwnerHistoryEntry>,
        node_id: &str,
        node_epoch: u64,
    ) {
        for entry in entries {
            if entry.authorizes_upload(node_id, node_epoch)
                && let Some(bounds) = self.uploads.get_mut(&entry.partition_epoch)
            {
                *bounds = entry.first_position.map(|barrier| UploadBounds {
                    barrier,
                    acknowledged_through: entry.last_position,
                });
            }
        }
    }
}

impl<S> ArchiveReader<'_, S> {
    pub(super) fn trusted_segment(
        &self,
        pending: PendingSegment,
    ) -> Result<ArchivedSegment, ArchiveReadError> {
        let header = pending.segment.header;
        let frame_id = self.partition.frame_id();
        let mut runs = Vec::new();
        let mut awaiting_publication = false;
        for run in pending.segment.into_runs() {
            let index = *run.index();
            if index.partition_id == frame_id
                && let Some(&Some(mut bounds)) = pending.uploads.get(&index.upload_epoch)
            {
                if self.read_pending_trim_frames && index.upload_epoch == self.head.epoch {
                    // Trim candidates are admitted only through the watermark
                    // of the exact head read after the scan.
                    bounds.acknowledged_through = Some(LogPosition(u64::MAX));
                }
                let withheld = run.append_trusted(bounds, &mut runs)?;
                awaiting_publication |= withheld
                    && index.upload_epoch == self.head.epoch
                    && self.head.degraded
                    && self.head.state == PartitionState::Active;
            }
        }
        Ok(ArchivedSegment {
            header,
            generation: self.head.generation,
            partition: self.partition.clone(),
            partition_head_id: self.head.partition_id.clone(),
            retention_class: self.retention_class,
            path: pending.path,
            runs,
            awaiting_publication,
        })
    }
}
