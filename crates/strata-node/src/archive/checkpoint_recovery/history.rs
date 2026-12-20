//! Bounds each archive incarnation's contribution using pinned owner history.

use std::collections::{BTreeMap, VecDeque};

use strata_substrate::{Epoch, LogPosition, ObjectStore};

use crate::archive::ArchiveIncarnation;
use crate::coord::{CoordError, OwnerHistoryCursor, OwnerHistoryEntry, PartitionHead};

pub(super) struct CheckpointUploader {
    pub(super) incarnation: ArchiveIncarnation,
    pub(super) through: LogPosition,
}

pub(super) async fn checkpoint_uploaders(
    store: &impl ObjectStore,
    head: &PartitionHead,
) -> Result<VecDeque<CheckpointUploader>, CoordError> {
    let mut cursor = OwnerHistoryCursor::new(head)?;
    let mut history = UploadHistory::default();
    history.visit(head.owner_history.values().rev());
    // The origin can precede the restart horizon. Read one immutable page at a time.
    while let Some(entries) = cursor.read_through(store, head, Epoch(1)).await? {
        history.visit(entries.iter().rev());
        tokio::task::yield_now().await;
    }
    Ok(history.into_uploaders())
}

#[derive(Default)]
struct UploadHistory {
    next_barrier: Option<LogPosition>,
    activations: BTreeMap<ArchiveIncarnation, (Epoch, LogPosition)>,
}

impl UploadHistory {
    fn visit<'a>(&mut self, entries: impl Iterator<Item = &'a OwnerHistoryEntry>) {
        for entry in entries {
            let Some(barrier) = entry.first_position else {
                continue;
            };
            let end = self.next_barrier.map_or(LogPosition(u64::MAX), |next| {
                LogPosition(next.0.saturating_sub(1))
            });
            self.next_barrier = Some(barrier);
            if entry.node_epoch == 0 {
                continue;
            }
            // Legacy copies can be visible without an A5 watermark. Staged and
            // shared uploads require acknowledgement even before a successor activates.
            let through = acknowledged_end(entry).map_or(end, |acknowledged| end.min(acknowledged));
            let incarnation = ArchiveIncarnation {
                node_id: entry.node_id.clone(),
                node_epoch: entry.node_epoch,
            };
            let (earliest, latest) = self
                .activations
                .entry(incarnation)
                .or_insert((entry.partition_epoch, through));
            *earliest = entry.partition_epoch;
            *latest = (*latest).max(through);
        }
    }

    fn into_uploaders(self) -> VecDeque<CheckpointUploader> {
        // One listing per physical uploader, in order of first activation.
        let mut ordered: Vec<_> = self.activations.into_iter().collect();
        ordered.sort_unstable_by_key(|(_, (epoch, _))| *epoch);
        ordered
            .into_iter()
            .map(|(incarnation, (_, through))| CheckpointUploader {
                incarnation,
                through,
            })
            .collect()
    }
}

fn acknowledged_end(entry: &OwnerHistoryEntry) -> Option<LogPosition> {
    entry
        .last_position
        .filter(|_| entry.a5_archive_mode.requires_shared_receipt())
}
