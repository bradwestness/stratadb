//! Immutable table sets and epoch-fenced publication of the base-store prefix.

mod admission;
mod attempts;
mod authority;
pub(crate) mod boot_fence;
pub(in crate::sst) mod io;
mod model;
mod scope;
mod writer;

#[cfg(test)]
mod tests;

pub use model::{CurrentManifest, FoldedReplay, SstManifest, SstRef};
pub use scope::ManifestScope;
pub use writer::{
    CompactionError, CompactionPlan, ManifestReservation, ManifestSnapshot, ManifestStore,
    ManifestWriter, PublishedCutCheckpoint, ReservedCompaction,
};

pub(crate) use io::read_manifest_checkpoint;
pub(crate) use {model::ManifestPrefix, writer::ReservedManifest};

use strata_substrate::{Epoch, LogError, ObjectPath, StoreError};
use thiserror::Error;

/// Bound on an immutable manifest, independent of the total size of its table files.
pub const MAX_MANIFEST_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum ManifestError {
    #[error("invalid base-store metadata: {0}")]
    Invalid(&'static str),
    #[error("base-store metadata exceeds {0} bytes")]
    TooLarge(usize),
    #[error("base-store JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Coordination(#[from] crate::coord::CoordError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("could not verify SST reference at {path}: {source}")]
    TableVerification {
        path: ObjectPath,
        source: Box<super::SstStoreError>,
    },
    #[error("partition owner epoch {0:?} no longer has manifest authority")]
    Fenced(Epoch),
    #[error("fold needs a local journal")]
    MissingFoldJournal,
    #[error("the local journal promises epoch {0:?}")]
    ReplicaPromise(Epoch),
    #[error("the local journal promise is temporarily unavailable for manifest admission")]
    PromiseBusy,
    #[error(transparent)]
    Journal(#[from] LogError),
    #[error("the manifest current pointer changed")]
    Conflict,
    #[error("different immutable manifest already exists at {0}")]
    ImmutableConflict(ObjectPath),
    #[error("immutable manifest checksum mismatch at {0}")]
    Checksum(ObjectPath),
    #[error("base-store metadata write outcome is unavailable at {0}")]
    Ambiguous(ObjectPath),
}
