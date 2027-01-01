//! Canonical language-neutral SDK error taxonomy (`specs/client-behavior.md` §7).
//!
//! gRPC and protobuf wire types never leak through [`ClientError`].

use std::fmt;

use strata_proto::{decode_error_detail, v1};
use thiserror::Error;
use tonic::{Code, Status};

/// Index lifecycle state surfaced on [`ClientError::IndexNotQueryable`].
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexQueryState {
    Building,
    Dropping,
    Missing,
    Unknown,
}

impl fmt::Display for IndexQueryState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Building => f.write_str("building"),
            Self::Dropping => f.write_str("dropping"),
            Self::Missing => f.write_str("missing"),
            Self::Unknown => f.write_str("unknown"),
        }
    }
}

/// Canonical error variants returned by all [`crate::StrataClient`] operations
/// (`specs/client-behavior.md` §7).
#[non_exhaustive]
#[derive(Debug, Error)]
pub enum ClientError {
    #[error("version conflict on key (exists={exists}, op_index={op_index:?})")]
    VersionConflict {
        expected: Option<(u64, u64)>,
        actual: Option<(u64, u64)>,
        exists: bool,
        op_index: Option<u32>,
    },
    #[error("patch or batch condition failed: {message}")]
    ConditionFailed { message: String },
    #[error("idempotency key reused with different payload: {message}")]
    IdempotencyConflict { message: String },
    #[error("patch failed at op {op_index} path {path:?}: {reason}")]
    PatchFailed {
        op_index: u32,
        path: String,
        reason: String,
    },
    #[error("document not found: {message}")]
    DocumentNotFound { message: String },
    #[error("keyspace not found: {message}")]
    KeyspaceNotFound { message: String },
    #[error("keyspace dropped (purge_after_ms={purge_after_ms:?}): {message}")]
    KeyspaceDropped {
        purge_after_ms: Option<u64>,
        message: String,
    },
    #[error("index {index:?} is not queryable (state={state})")]
    IndexNotQueryable {
        index: String,
        state: IndexQueryState,
    },
    #[error("limit exceeded on {field:?} (size={size}, limit={limit}): {message}")]
    LimitExceeded {
        field: String,
        size: u64,
        limit: u64,
        message: String,
    },
    #[error("invalid request: {message}")]
    InvalidRequest { message: String },
    #[error("change-feed position expired (earliest_available={earliest_available})")]
    PositionExpired { earliest_available: u64 },
    #[error("deserialization failed: {message}")]
    Deserialization { message: String },
    #[error("poison stop policy triggered: {reason}")]
    PoisonStop { reason: String },
    #[error("operation timed out (outcome_unknown={outcome_unknown}): {last_error}")]
    Timeout {
        outcome_unknown: bool,
        last_error: String,
    },
    #[error(
        "requested durability was not confirmed (outcome_unknown={outcome_unknown}): {message}"
    )]
    DurabilityUnconfirmed {
        message: String,
        outcome_unknown: bool,
    },
    #[error("unauthenticated: {message}")]
    Unauthenticated { message: String },
    #[error("permission denied on namespace {namespace:?} (requires {required_level:?})")]
    PermissionDenied {
        namespace: Option<String>,
        required_level: Option<String>,
        message: String,
    },
    #[error("internal or transport error: {message}")]
    Internal { message: String },
}

/// Internal classification of a gRPC status for retry/redirect decisions.
pub(crate) enum WireFailure {
    Moved {
        routing_version: u64,
        partitions: Vec<v1::PartitionRoute>,
    },
    NotOwner {
        owner_node: String,
        replica_hints: Vec<String>,
    },
    Retryable {
        retry_after_ms: Option<u64>,
        message: String,
    },
    Final(ClientError),
}

impl ClientError {
    /// Returns `true` when the mutation may have committed despite the returned error.
    #[must_use]
    pub const fn outcome_unknown(&self) -> bool {
        match self {
            Self::Timeout {
                outcome_unknown, ..
            }
            | Self::DurabilityUnconfirmed {
                outcome_unknown, ..
            } => *outcome_unknown,
            _ => false,
        }
    }

    /// Returns `true` when this error indicates a dropped or missing keyspace.
    #[must_use]
    pub const fn is_keyspace_not_found(&self) -> bool {
        matches!(
            self,
            Self::KeyspaceNotFound { .. } | Self::KeyspaceDropped { .. }
        )
    }
}

pub(crate) fn classify_status(status: &Status) -> WireFailure {
    let detail = decode_error_detail(status.details()).ok();
    let reason = detail
        .as_ref()
        .and_then(|d| d.info.as_ref())
        .map_or("", |i| i.reason.as_str());
    let metadata = detail
        .as_ref()
        .and_then(|d| d.info.as_ref())
        .map(|i| &i.metadata);

    if let Some(d) = detail.as_ref().and_then(|d| d.detail.as_ref()) {
        return classify_typed_detail(status, d);
    }

    match (status.code(), reason) {
        (Code::Unavailable | Code::ResourceExhausted | Code::DeadlineExceeded, _) => {
            WireFailure::Retryable {
                retry_after_ms: None,
                message: status.message().to_owned(),
            }
        }
        (Code::Aborted, "CONDITION_FAILED") => WireFailure::Final(ClientError::ConditionFailed {
            message: status.message().to_owned(),
        }),
        (Code::Aborted, _) => WireFailure::Final(ClientError::VersionConflict {
            expected: None,
            actual: None,
            exists: false,
            op_index: None,
        }),
        (Code::AlreadyExists, "IDEMPOTENCY_CONFLICT") => {
            WireFailure::Final(ClientError::IdempotencyConflict {
                message: status.message().to_owned(),
            })
        }
        (Code::NotFound, "KEYSPACE_DROPPED") => WireFailure::Final(ClientError::KeyspaceDropped {
            purge_after_ms: metadata
                .and_then(|m| m.get("purge_after_ms"))
                .and_then(|s| s.parse::<u64>().ok()),
            message: status.message().to_owned(),
        }),
        (Code::NotFound, "KEYSPACE_NOT_FOUND") => {
            WireFailure::Final(ClientError::KeyspaceNotFound {
                message: status.message().to_owned(),
            })
        }
        (Code::NotFound, _) => WireFailure::Final(ClientError::DocumentNotFound {
            message: status.message().to_owned(),
        }),
        (Code::InvalidArgument, _) => WireFailure::Final(ClientError::InvalidRequest {
            message: status.message().to_owned(),
        }),
        (Code::FailedPrecondition, _) => WireFailure::Final(ClientError::PatchFailed {
            op_index: 0,
            path: String::new(),
            reason: status.message().to_owned(),
        }),
        (Code::Unauthenticated, _) => WireFailure::Final(ClientError::Unauthenticated {
            message: status.message().to_owned(),
        }),
        (Code::PermissionDenied, _) => WireFailure::Final(ClientError::PermissionDenied {
            namespace: metadata.and_then(|m| m.get("namespace").cloned()),
            required_level: metadata.and_then(|m| m.get("required_level").cloned()),
            message: status.message().to_owned(),
        }),
        _ => WireFailure::Final(ClientError::Internal {
            message: status.message().to_owned(),
        }),
    }
}

fn classify_typed_detail(status: &Status, detail: &v1::error_detail::Detail) -> WireFailure {
    match detail {
        v1::error_detail::Detail::Moved(m) => WireFailure::Moved {
            routing_version: m.routing_version,
            partitions: m.partitions.clone(),
        },
        v1::error_detail::Detail::NotOwner(n) => WireFailure::NotOwner {
            owner_node: n.owner_node.clone(),
            replica_hints: n.replica_hints.clone(),
        },
        v1::error_detail::Detail::RetryAfter(r) => WireFailure::Retryable {
            retry_after_ms: Some(r.delay_ms),
            message: status.message().to_owned(),
        },
        v1::error_detail::Detail::Unavailable(u) => WireFailure::Retryable {
            retry_after_ms: (u.retry_after_ms > 0).then_some(u.retry_after_ms),
            message: status.message().to_owned(),
        },
        v1::error_detail::Detail::SplitInProgress(s) => WireFailure::Retryable {
            retry_after_ms: (s.retry_after_ms > 0).then_some(s.retry_after_ms),
            message: status.message().to_owned(),
        },
        v1::error_detail::Detail::VersionConflict(vc) => {
            WireFailure::Final(ClientError::VersionConflict {
                expected: vc.expected.map(|v| (v.epoch, v.position)),
                actual: vc.actual.map(|v| (v.epoch, v.position)),
                exists: vc.exists,
                op_index: Some(vc.op_index),
            })
        }
        v1::error_detail::Detail::ConditionFailed(cf) => {
            WireFailure::Final(ClientError::ConditionFailed {
                message: format!("condition failed at op {}: {}", cf.op_index, cf.expression),
            })
        }
        v1::error_detail::Detail::PatchFailed(pf) => WireFailure::Final(ClientError::PatchFailed {
            op_index: pf.op_index,
            path: pf.path.clone(),
            reason: pf.reason.clone(),
        }),
        v1::error_detail::Detail::LimitExceeded(le) => {
            WireFailure::Final(ClientError::LimitExceeded {
                field: le.limit.clone(),
                size: le.actual,
                limit: le.max,
                message: status.message().to_owned(),
            })
        }
        v1::error_detail::Detail::PositionExpired(pe) => {
            WireFailure::Final(ClientError::PositionExpired {
                earliest_available: pe.earliest_available,
            })
        }
    }
}
