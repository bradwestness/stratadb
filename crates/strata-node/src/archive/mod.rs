//! Node-wide archive segment and fence formats.

mod fence;
mod reader;
mod run;
mod segment;
mod upload;
mod upload_store;

pub use fence::SegmentFence;
pub use reader::{ArchiveReadError, ArchiveReader, ArchiveStep, ArchivedSegment};
pub use run::{RunIndex, SegmentRun};
pub use segment::{MAX_SEGMENT_BYTES, Segment, SegmentBuilder, SegmentHeader};
pub use upload::{
    SegmentUploader, UploadError, UploadHandle, UploadReceipt, UploadedSegment, UploaderConfig,
};

use strata_substrate::{ObjectPath, PathError};
use thiserror::Error;

use crate::coord::RetentionClass;
use crate::repl::ReplError;

/// Invalid archive metadata or frame data.
#[derive(Debug, Error)]
pub enum ArchiveError {
    #[error("invalid archive format: {0}")]
    Format(&'static str),
    #[error("invalid archive frame: {0}")]
    Frame(#[from] ReplError),
    #[error("archive segment exceeds {MAX_SEGMENT_BYTES} bytes")]
    SegmentFull,
    #[error("invalid archive path: {0}")]
    Path(#[from] PathError),
}

/// Returns the shared object path for a segment or its create-only fence.
///
/// # Errors
///
/// Returns an error for invalid identifiers, a zero generation, or a zero sequence.
pub fn segment_path(
    generation: u64,
    class: RetentionClass,
    node_id: &str,
    node_epoch: u64,
    sequence: u64,
) -> Result<ObjectPath, ArchiveError> {
    let node_bytes = node_id.as_bytes();
    if !(1..=63).contains(&node_bytes.len())
        || !node_bytes[0].is_ascii_alphanumeric()
        || !node_bytes
            .iter()
            .all(|&byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-'))
    {
        return Err(ArchiveError::Format("invalid node ID"));
    }
    if generation == 0 || node_epoch == 0 || sequence == 0 {
        return Err(ArchiveError::Format(
            "zero generation, node epoch, or sequence",
        ));
    }
    let class = match class {
        RetentionClass::Hot => "hot",
        RetentionClass::Standard => "standard",
        RetentionClass::Archive => "archive",
    };
    Ok(ObjectPath::parse(format!(
        "gen-{generation}/segments/{class}/{node_id}/{node_epoch}/{sequence:012}.stsg"
    ))?)
}
