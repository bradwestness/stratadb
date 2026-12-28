//! Version-one immutable sorted tables for the document base store.

mod block;
mod bloom;
mod builder;
mod cache;
mod compaction;
mod file_id;
mod footer;
pub mod gc;
mod index;
pub mod manifest;
mod objects;
mod reader;
mod record;
mod snapshot;
mod wire;

#[cfg(test)]
mod tests;

pub use builder::SstBuilder;
pub(crate) use cache::FillAdmission;
pub use compaction::{
    INHERITED_FANOUT_PRIORITY_THRESHOLD, PreparedCompaction, should_prioritize_inherited_compaction,
};
pub use gc::{
    DEFAULT_GC_GRACE, DEFAULT_GC_MAX_DELETES_PER_SWEEP, GarbageCollector, GcConfig, GcError,
    GcPinnedRoots, GcSweepReport,
};
pub use objects::{PreparedTable, SstStore, SstStoreError};
pub use reader::SstReader;
pub use record::SstRecord;
pub use snapshot::{BaseSnapshot, SstExpiryScanStats, SstScanStats};

use thiserror::Error;

const TABLE_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Data-block target before zstd compression. A single large record can exceed it.
pub const SST_BLOCK_TARGET: usize = 64 * 1024;

/// Maximum encoded SST size covered by the substrate's atomic create contract.
pub const MAX_SST_BYTES: usize = 64 * 1024 * 1024;

/// A rejected input, damaged table, or failed compression operation.
#[derive(Debug, Error)]
pub enum SstError {
    #[error("invalid SST record: {0}")]
    InvalidRecord(&'static str),
    #[error("SST keys must be strictly increasing")]
    KeyOrder,
    #[error("SST exceeds the {limit}-byte {section} limit")]
    SizeLimit { section: &'static str, limit: usize },
    #[error("invalid SST format: {0}")]
    Format(&'static str),
    #[error("SST {0} checksum mismatch")]
    Checksum(&'static str),
    #[error("unsupported SST version {0}")]
    Version(u16),
    #[error("SST compression: {0}")]
    Compression(#[from] std::io::Error),
}

impl From<bytes::TryGetError> for SstError {
    fn from(_: bytes::TryGetError) -> Self {
        Self::Format("truncated field")
    }
}
