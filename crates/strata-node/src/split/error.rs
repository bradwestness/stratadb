//! Error types for metadata-only partition splits and crash-safe roll-forward (`I7`).

use strata_keys::KeyError;
use strata_substrate::StoreError;
use thiserror::Error;

use crate::catalog::CatalogError;
use crate::coord::CoordError;
use crate::doc::{DocError, FoldError};
use crate::repl::ReplError;
use crate::sst::SstStoreError;
use crate::sst::manifest::ManifestError;

/// Errors raised while planning, executing, aborting, or rolling forward a partition split.
#[derive(Debug, Error)]
pub enum SplitError {
    #[error("cannot choose a valid split key: {0}")]
    NoValidSplitKey(String),
    #[error("invalid split request: {0}")]
    InvalidRequest(String),
    #[error("split aborted before Seal commit")]
    AbortedBeforeSeal,
    #[error("split metadata conflict: {0}")]
    Conflict(String),
    #[error(transparent)]
    Key(#[from] KeyError),
    #[error(transparent)]
    Coord(#[from] CoordError),
    #[error(transparent)]
    Repl(#[from] ReplError),
    #[error(transparent)]
    Doc(#[from] DocError),
    #[error(transparent)]
    Fold(#[from] FoldError),
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    #[error(transparent)]
    Sst(#[from] SstStoreError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Oblog(#[from] crate::oblog::OblogError),
}
