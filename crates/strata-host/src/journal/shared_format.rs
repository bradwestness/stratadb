//! Control records and sealed segment indexes for a journal shared by multiple partitions.

mod control;
mod index;

pub use control::{CONTROL_RECORD_BYTES, ControlKind, ControlRecord};
#[cfg(feature = "shared-journal")]
pub(crate) use index::MAX_CHECKED_EXTENTS;
pub use index::{JournalExtent, MAX_INDEX_EXTENTS, SEGMENT_FOOTER_BYTES, SegmentIndex};
