//! Error types for the owner document engine and lazy UTF-8 JSON patch splicer.

use bytes::Bytes;
use strata_keys::KeyError;
use strata_substrate::LogPosition;
use thiserror::Error;

use crate::repl::ReplError;

use super::state::ColdMutationRead;
use super::types::DocumentVersion;

/// Errors raised while parsing JSON pointers or splicing UTF-8 JSON documents (`I13`).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum PatchError {
    #[error("invalid RFC 6901 JSON pointer: {0}")]
    InvalidPointer(String),
    #[error("JSON path not found: {0}")]
    PathNotFound(String),
    #[error("parent container not found for path: {0}")]
    ParentNotFound(String),
    #[error("JSON type mismatch: {0}")]
    TypeMismatch(String),
    #[error("array index {index} out of bounds for length {len}")]
    IndexOutOfBounds { index: usize, len: usize },
    #[error("invalid UTF-8 JSON payload: {0}")]
    InvalidJson(String),
    #[error("patched document ({size} bytes) exceeds limit {limit} bytes")]
    DocumentTooLarge { size: usize, limit: usize },
}

/// Errors raised by [`super::PartitionDocumentStore`].
#[derive(Debug, Error)]
pub enum DocError {
    #[error("invalid document: {0}")]
    InvalidDocument(String),
    #[error("invalid key tuple: {0}")]
    InvalidKey(#[from] KeyError),
    #[error("invalid encoded key: {0}")]
    InvalidKeyBytes(String),
    #[error("invalid document request: {0}")]
    InvalidRequest(String),
    #[error("document version mismatch: expected {expected:?}, actual {actual:?}")]
    VersionMismatch {
        expected: Option<DocumentVersion>,
        actual: Option<DocumentVersion>,
    },
    #[error("admission for new document writes is closed")]
    WriteAdmissionClosed,
    #[error("document mutation staging timed out")]
    MutationStagingTimeout,
    #[error("document mutation requires an immutable base lookup")]
    MutationReadRequired(ColdMutationRead),
    #[error("document not found")]
    NotFound,
    #[error("precondition failed: {0}")]
    ConditionFailed(String),
    #[error(
        "batch spans multiple transaction groups (expected prefix {expected_group:?}, got {actual_group:?})"
    )]
    CrossGroupBatch {
        expected_group: Bytes,
        actual_group: Bytes,
    },
    #[error("transaction group size ({actual} bytes) exceeds max_group_bytes limit {limit}")]
    GroupSizeLimitExceeded {
        group_prefix: Bytes,
        limit: u64,
        actual: u64,
    },
    #[error("idempotency key {key:?} was already committed with a different mutation")]
    IdempotencyConflict { key: String },
    #[error("committed journal idempotency lookup could not complete")]
    IdempotencyLookupUnavailable,
    #[error("replica document overlay reached its {limit} byte budget")]
    ReplicaOverlayFull { limit: usize },
    #[error("replica document suffix read is temporarily unavailable")]
    ReplicaSuffixUnavailable,
    #[error("patch error: {0}")]
    Patch(#[from] PatchError),
    #[error("batch op {op_index} failed: {source}")]
    BatchOp {
        op_index: u32,
        key: Bytes,
        #[source]
        source: Box<Self>,
    },
    #[error("replication error: {0}")]
    Repl(#[from] ReplError),
    #[error("document log codec error: {0}")]
    Codec(String),
    #[error("SST fold metadata disagrees with the committed journal at {0:?}")]
    FoldedReplayMismatch(LogPosition),
    #[error(transparent)]
    ReclaimedReplay(#[from] super::ReclaimedReplayError),
    #[error("document base store: {0}")]
    BaseStore(#[from] crate::sst::SstStoreError),
}

impl DocError {
    /// Unwraps [`DocError::BatchOp`] wrappers to return the underlying per-operation error.
    #[must_use]
    pub fn unwrap_batch_op(&self) -> &Self {
        match self {
            Self::BatchOp { source, .. } => source.unwrap_batch_op(),
            other => other,
        }
    }
}
