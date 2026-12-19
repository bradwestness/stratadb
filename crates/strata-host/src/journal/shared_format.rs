//! Control records and sealed segment indexes for a journal shared by multiple partitions.

mod checkpoint;
mod control;
mod index;

#[cfg(feature = "shared-journal")]
pub(in crate::journal) use checkpoint::CHECKPOINT_MAGIC;
pub use checkpoint::{CHECKPOINT_RECORD_BYTES, CheckpointRecord};
pub use control::{CONTROL_RECORD_BYTES, ControlKind, ControlRecord};
#[cfg(feature = "shared-journal")]
pub(crate) use index::MAX_CHECKED_EXTENTS;
pub use index::{JournalExtent, MAX_INDEX_EXTENTS, SEGMENT_FOOTER_BYTES, SegmentIndex};
