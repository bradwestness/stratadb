//! Error types for single-partition log replication, recovery, and read-index linearizability.

use strata_substrate::{Epoch, LogError, LogPoint, LogPosition, StoreError, TransportError};
use thiserror::Error;

use crate::coord::CoordError;
use crate::doc::JournalUploadError;

/// Errors returned by [`super::ReplicaState`] and [`super::PartitionOwner`].
#[derive(Debug, Error)]
pub enum ReplError {
    #[error("owner fenced by higher promised epoch {}", promised_epoch.0)]
    Fenced { promised_epoch: Epoch },
    #[error("node {node_id:?} is not the active owner (owner is {owner:?})")]
    NotOwner { node_id: String, owner: String },
    #[error("epoch {} has not committed its activation barrier yet", epoch.0)]
    EpochNotActivated { epoch: Epoch },
    #[error("owner has already stepped down")]
    SteppedDown,
    #[error("unactivated epoch {} belongs to another boot incarnation", epoch.0)]
    ActivationIncarnation { epoch: Epoch },
    #[error("replica log mismatch at prev ({}, {})", prev.position.0, prev.epoch.0)]
    LogMismatch {
        prev: LogPoint,
        replica_last: LogPoint,
    },
    #[error("failed to reach replication quorum for position {}: {reason}", position.0)]
    QuorumFailed {
        position: LogPosition,
        reason: String,
    },
    #[error("shared archive did not confirm position {} within two seconds", position.0)]
    StagedArchiveTimeout { position: LogPosition },
    #[error("epoch {} requires a staged archive uploader", epoch.0)]
    StagedArchiveRequired { epoch: Epoch },
    #[error("staged archive admission failed: {0}")]
    StagedArchiveAdmission(Box<JournalUploadError>),
    #[error("missing local log device for full-profile partition owner")]
    MissingLogDevice,
    #[error("local journal replay anchor changed or is being replaced")]
    ReplayAnchorChanged,
    #[error("local journal replay anchor is temporarily unavailable")]
    ReplayAnchorUnavailable,
    #[error("cannot verify the archived journal cut before shared A5 cutover: {0}")]
    SharedCutoverArchive(Box<super::FencedRestoreError>),
    #[error(
        "confirmed journal entry at {0:?} disagrees with the replica cache during sealed replay"
    )]
    ReplayEntryMismatch(LogPosition),
    #[error("coordination error: {0}")]
    Coord(#[from] CoordError),
    #[error("local log device error: {0}")]
    Log(#[from] LogError),
    #[error("object store error: {0}")]
    Store(#[from] StoreError),
    #[error("peer transport error: {0}")]
    Transport(#[from] TransportError),
    #[error(
        "epoch {} A5 recovery found a gap after position {}, found position {}",
        epoch.0, after.0, found.0
    )]
    A5Gap {
        epoch: Epoch,
        after: LogPosition,
        found: LogPosition,
    },
    #[error("degraded upload listing repeated a continuation token")]
    DegradedListingCycle,
    #[error(
        "degraded upload listing exceeds {max_pages} pages, {max_paths} paths, or {max_bytes} metadata bytes"
    )]
    DegradedListingLimit {
        max_pages: usize,
        max_paths: usize,
        max_bytes: usize,
    },
    #[error("degraded upload listing returned a page larger than the requested limit")]
    DegradedListingPageSize,
    #[error("replication codec error: {0}")]
    Codec(String),
    #[error("invalid replication request: {0}")]
    InvalidRequest(String),
}
