//! Bounded physical archive slot reads shared by replay and sealing.

use strata_substrate::{ObjectPath, ObjectStore, StoreError};

use super::{ArchiveError, ArchiveReadError, MAX_SEGMENT_BYTES, Segment, SegmentFence};

pub(super) enum PhysicalSlot {
    Missing,
    Segment(Segment),
    Fence(SegmentFence),
}

pub(super) async fn read_slot(
    store: &impl ObjectStore,
    path: &ObjectPath,
    node_epoch: u64,
    sequence: u64,
) -> Result<PhysicalSlot, ArchiveReadError> {
    let bytes = match store.get(path, Some(0..MAX_SEGMENT_BYTES as u64 + 1)).await {
        Ok(object) => object.bytes,
        Err(StoreError::NotFound(_)) => return Ok(PhysicalSlot::Missing),
        Err(err) => return Err(err.into()),
    };
    if bytes.starts_with(b"STFN") {
        let fence = SegmentFence::decode(&bytes)?;
        check_slot(
            fence.fenced_node_epoch,
            fence.sequence,
            node_epoch,
            sequence,
        )?;
        return Ok(PhysicalSlot::Fence(fence));
    }
    let segment = Segment::decode(&bytes)?;
    check_slot(
        segment.header.node_epoch,
        segment.header.sequence,
        node_epoch,
        sequence,
    )?;
    Ok(PhysicalSlot::Segment(segment))
}

fn check_slot(
    stored_node_epoch: u64,
    stored_sequence: u64,
    node_epoch: u64,
    sequence: u64,
) -> Result<(), ArchiveError> {
    if stored_node_epoch == node_epoch && stored_sequence == sequence {
        Ok(())
    } else {
        Err(ArchiveError::Format(
            "archive object identity does not match its slot",
        ))
    }
}
