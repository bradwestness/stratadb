//! Error types for validating and converting `strata.peer.v1` and `strata.v1` protobuf contracts.

use thiserror::Error;

/// Validation or conversion error at the protobuf wire boundary.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum ProtoError {
    #[error("missing required protobuf field {field:?}")]
    MissingField { field: &'static str },
    #[error("invalid protobuf field {field:?}: {reason}")]
    InvalidField { field: &'static str, reason: String },
    #[error("protobuf payload {field:?} ({size} bytes) exceeds limit {limit} bytes")]
    PayloadTooLarge {
        field: &'static str,
        size: usize,
        limit: usize,
    },
    #[error("protobuf count {field:?} ({count}) exceeds limit {limit}")]
    CountOutOfBounds {
        field: &'static str,
        count: usize,
        limit: usize,
    },
    #[error("protobuf decode error: {0}")]
    Decode(String),
}
