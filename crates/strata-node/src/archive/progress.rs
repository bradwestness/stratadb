use std::collections::BTreeMap;

use strata_substrate::LogPosition;

use super::{ArchivePartition, ArchivedSegment, CatalogError};

/// Contiguous archive watermarks derived from activation-verified frames.
#[derive(Debug)]
pub struct ArchiveProgress {
    pub(super) generation: u64,
    positions: BTreeMap<ArchivePartition, LogPosition>,
}

impl ArchiveProgress {
    /// Starts with no verified archived positions for this generation.
    #[must_use]
    pub fn new(generation: u64) -> Self {
        Self {
            generation,
            positions: BTreeMap::new(),
        }
    }

    /// Records a reader's verified spans in position order.
    ///
    /// If the segment crosses a gap in the verified prefix, the watermark advances
    /// through the contiguous spans before the gap. Retry after filling the gap.
    pub fn observe(&mut self, segment: &ArchivedSegment) -> Result<(), CatalogError> {
        if segment.generation != self.generation {
            return Err(CatalogError::Format(
                "archive progress belongs to another generation",
            ));
        }
        let mut ranges: Vec<_> = segment
            .runs()
            .iter()
            .map(|run| {
                let index = run.index();
                (index.first_pos, index.last_pos)
            })
            .collect();
        ranges.sort_unstable();
        let mut verified = self.partition_watermark(&segment.partition);
        let result = ranges.into_iter().try_for_each(|(first, last)| {
            if first.0 > verified.0.saturating_add(1) {
                return Err(CatalogError::PositionGap {
                    partition_id: segment.partition.frame_id(),
                    verified,
                    first,
                });
            }
            verified = verified.max(last);
            Ok(())
        });
        if verified.0 != 0 {
            self.positions.insert(segment.partition.clone(), verified);
        }
        result
    }

    /// Returns the verified prefix position for a canonical partition, or zero if empty.
    #[must_use]
    pub fn watermark(&self, partition_id: u64) -> LogPosition {
        self.partition_watermark(&ArchivePartition::Canonical(partition_id))
    }

    /// Returns the verified prefix position for the specified head, or zero if empty.
    #[must_use]
    pub fn partition_watermark(&self, partition: &ArchivePartition) -> LogPosition {
        self.positions.get(partition).copied().unwrap_or_default()
    }
}
