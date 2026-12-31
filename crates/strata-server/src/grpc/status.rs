//! Structured `strata.v1.ErrorDetail` construction for canonical gRPC status mapping
//! (`specs/proto.md` §6).

use std::collections::HashMap;

use bytes::Bytes;
use strata_node::backpressure::BackpressureSignal;
use strata_node::coord::CoordError;
use strata_node::doc::{DocError, PatchError};
use strata_node::repl::ReplError;
use strata_node::sst::SstStoreError;
use strata_proto::{ProtoError, encode_error_detail, v1};
use strata_substrate::StoreError;
use tonic::{Code, Status};

use super::convert::version_to_proto;

mod catalog;
mod security;
pub use catalog::{
    handoff_status, map_catalog_error, map_feed_error, map_split_error, moved_status,
    not_owner_status, position_expired_status, split_in_progress_status,
};
pub use security::{map_security_error, permission_denied_status, unauthenticated_status};

/// Canonical error domain stamped in every `strata.v1.ErrorInfo`.
pub const ERROR_DOMAIN: &str = "stratadb.io";

/// Builds a canonical `INVALID_ARGUMENT` (`LIMIT_EXCEEDED`) non-retryable status with
/// structured [`v1::LimitExceeded`] detail so clients fail fast with `ClientError::LimitExceeded`.
#[must_use]
pub(crate) fn limit_exceeded_status(
    limit: &str,
    max: u64,
    actual: u64,
    message: impl Into<String>,
) -> Status {
    status_with_detail(
        Code::InvalidArgument,
        message,
        "LIMIT_EXCEEDED",
        Some(v1::error_detail::Detail::LimitExceeded(v1::LimitExceeded {
            limit: limit.to_owned(),
            max,
            actual,
        })),
    )
}

/// Builds a canonical `INVALID_ARGUMENT` (`INTERNAL_KEYSPACE`) status rejecting direct client
/// mutations against internal engine-maintained keyspaces such as `{ks}.{index}`.
#[must_use]
pub(crate) fn internal_keyspace_status(namespace: &str, keyspace: &str) -> Status {
    status_with_detail(
        Code::InvalidArgument,
        format!("direct writes to internal keyspace {namespace}/{keyspace} are not permitted"),
        "INTERNAL_KEYSPACE",
        None,
    )
}

pub(super) fn status_with_detail(
    code: Code,
    message: impl Into<String>,
    reason: &str,
    detail: Option<v1::error_detail::Detail>,
) -> Status {
    let envelope = v1::ErrorDetail {
        info: Some(v1::ErrorInfo {
            reason: reason.to_owned(),
            domain: ERROR_DOMAIN.to_owned(),
            metadata: HashMap::new(),
        }),
        detail,
    };
    let encoded = encode_error_detail(&envelope);
    Status::with_details(code, message.into(), encoded)
}

pub(super) fn unavailable_detail(
    reason: v1::UnavailableReason,
    retry_after_ms: u64,
) -> v1::error_detail::Detail {
    v1::error_detail::Detail::Unavailable(v1::Unavailable {
        reason: reason as i32,
        retry_after_ms,
    })
}

pub(crate) fn backpressure_status(delay_ms: u64, signal: BackpressureSignal) -> Status {
    let proto_signal = match signal {
        BackpressureSignal::UploadLag => v1::BackpressureSignal::UploadLag,
        BackpressureSignal::FoldLag => v1::BackpressureSignal::FoldLag,
        BackpressureSignal::ReplicaLag => v1::BackpressureSignal::ReplicaLag,
        BackpressureSignal::MemtableMemory => v1::BackpressureSignal::MemtableMemory,
        BackpressureSignal::LocalDisk => v1::BackpressureSignal::LocalDisk,
    };
    status_with_detail(
        Code::ResourceExhausted,
        "partition write admission throttled by backpressure",
        "BACKPRESSURE",
        Some(v1::error_detail::Detail::RetryAfter(v1::RetryAfter {
            delay_ms,
            signal: proto_signal as i32,
        })),
    )
}

pub(crate) fn archive_backpressure() -> Status {
    backpressure_status(100, BackpressureSignal::UploadLag)
}

pub(crate) fn archive_timeout() -> Status {
    status_with_detail(
        Code::DeadlineExceeded,
        "mutation committed but archive acknowledgement timed out",
        "ARCHIVE_TIMEOUT",
        None,
    )
}

pub(crate) fn degraded_archive_unavailable() -> Status {
    no_quorum("write cannot confirm durable archive coverage", 0)
}

pub(super) fn owner_read_overloaded() -> Status {
    status_with_detail(
        Code::Unavailable,
        "too many queued owner reads for this node",
        "OVERLOADED",
        Some(unavailable_detail(v1::UnavailableReason::Overloaded, 10)),
    )
}

fn no_quorum(message: impl Into<String>, retry_after_ms: u64) -> Status {
    status_with_detail(
        Code::Unavailable,
        message,
        "NO_QUORUM",
        Some(unavailable_detail(
            v1::UnavailableReason::NoQuorum,
            retry_after_ms,
        )),
    )
}

/// Maps wire validation [`ProtoError`]s into canonical gRPC statuses with `ErrorDetail`.
#[must_use]
pub fn map_proto_error(err: &ProtoError) -> Status {
    match err {
        ProtoError::PayloadTooLarge { field, size, limit } => status_with_detail(
            Code::InvalidArgument,
            err.to_string(),
            "LIMIT_EXCEEDED",
            Some(v1::error_detail::Detail::LimitExceeded(v1::LimitExceeded {
                limit: (*field).to_owned(),
                max: *limit as u64,
                actual: *size as u64,
            })),
        ),
        ProtoError::MissingField { .. }
        | ProtoError::InvalidField { .. }
        | ProtoError::CountOutOfBounds { .. }
        | ProtoError::Decode(_) => {
            status_with_detail(Code::InvalidArgument, err.to_string(), "BAD_REQUEST", None)
        }
    }
}

/// Maps object-store coordination [`CoordError`]s into canonical gRPC statuses with `ErrorDetail`.
#[must_use]
pub fn map_coord_error(err: &CoordError) -> Status {
    match err {
        CoordError::InvalidId { .. } => {
            status_with_detail(Code::InvalidArgument, err.to_string(), "BAD_REQUEST", None)
        }
        CoordError::Codec(_) => {
            status_with_detail(Code::Internal, err.to_string(), "INTERNAL", None)
        }
        CoordError::HeadNotFound(_) => {
            status_with_detail(Code::NotFound, err.to_string(), "KEYSPACE_NOT_FOUND", None)
        }
        CoordError::HeadAlreadyExists(_) => status_with_detail(
            Code::AlreadyExists,
            err.to_string(),
            "KEYSPACE_EXISTS",
            None,
        ),
        CoordError::EpochConflict { .. }
        | CoordError::InvalidTransition(_)
        | CoordError::A5BarrierShortfall { .. }
        | CoordError::SealedPlanHeadChanged
        | CoordError::SealedRecoveryRequired { .. }
        | CoordError::SupersededBoot { .. }
        | CoordError::OwnerStillLive { .. } => status_with_detail(
            Code::Unavailable,
            err.to_string(),
            "FENCED",
            Some(unavailable_detail(v1::UnavailableReason::Fenced, 0)),
        ),
        CoordError::StormGuardOpen {
            cooldown_remaining_ms,
            ..
        } => no_quorum(err.to_string(), *cooldown_remaining_ms),
        CoordError::AmbiguousWrite(_) => no_quorum(err.to_string(), 0),
        CoordError::Store(store_err) => map_store_error(store_err),
        CoordError::Log(log_err) => {
            status_with_detail(Code::Internal, log_err.to_string(), "INTERNAL", None)
        }
    }
}

/// Maps replication [`ReplError`]s into canonical gRPC statuses with `ErrorDetail`.
#[must_use]
pub fn map_repl_error(err: &ReplError) -> Status {
    match err {
        ReplError::InvalidRequest(_) => {
            status_with_detail(Code::InvalidArgument, err.to_string(), "BAD_REQUEST", None)
        }
        ReplError::NotOwner { owner, .. } => status_with_detail(
            Code::FailedPrecondition,
            err.to_string(),
            "NOT_OWNER",
            Some(v1::error_detail::Detail::NotOwner(v1::NotOwner {
                owner_node: owner.clone(),
                replica_hints: Vec::new(),
            })),
        ),
        ReplError::Fenced { .. }
        | ReplError::SteppedDown
        | ReplError::ActivationIncarnation { .. } => status_with_detail(
            Code::Unavailable,
            err.to_string(),
            "FENCED",
            Some(unavailable_detail(v1::UnavailableReason::Fenced, 0)),
        ),
        ReplError::EpochNotActivated { .. } => status_with_detail(
            Code::Unavailable,
            err.to_string(),
            "ACTIVATING",
            Some(unavailable_detail(v1::UnavailableReason::Activating, 0)),
        ),
        ReplError::ReplayAnchorChanged | ReplError::ReplayAnchorUnavailable => {
            Status::unavailable(err.to_string())
        }
        ReplError::QuorumFailed { .. }
        | ReplError::StagedArchiveTimeout { .. }
        | ReplError::StagedArchiveRequired { .. }
        | ReplError::StagedArchiveAdmission(_)
        | ReplError::Transport(_) => no_quorum(err.to_string(), 0),
        ReplError::Coord(coord_err) => map_coord_error(coord_err),
        ReplError::Store(store_err) => map_store_error(store_err),
        ReplError::LogMismatch { .. }
        | ReplError::MissingLogDevice
        | ReplError::ReplayEntryMismatch(_)
        | ReplError::SharedCutoverArchive(_)
        | ReplError::Log(_)
        | ReplError::A5Gap { .. }
        | ReplError::DegradedListingCycle
        | ReplError::DegradedListingLimit { .. }
        | ReplError::DegradedListingPageSize
        | ReplError::Codec(_) => {
            status_with_detail(Code::Internal, err.to_string(), "INTERNAL", None)
        }
    }
}

/// Maps owner document engine [`DocError`]s into canonical gRPC statuses with `ErrorDetail`.
#[must_use]
pub fn map_doc_error(err: &DocError) -> Status {
    map_doc_error_with_context(err, 0, Bytes::new())
}

fn map_doc_error_with_context(err: &DocError, op_index: u32, key: Bytes) -> Status {
    match err {
        DocError::BatchOp {
            op_index: inner_idx,
            key: inner_key,
            source,
        } => map_doc_error_with_context(source, *inner_idx, inner_key.clone()),
        DocError::InvalidDocument(_)
        | DocError::InvalidKey(_)
        | DocError::InvalidKeyBytes(_)
        | DocError::InvalidRequest(_)
        | DocError::CrossGroupBatch { .. } => {
            status_with_detail(Code::InvalidArgument, err.to_string(), "BAD_REQUEST", None)
        }
        DocError::GroupSizeLimitExceeded { limit, actual, .. } => status_with_detail(
            Code::InvalidArgument,
            err.to_string(),
            "LIMIT_EXCEEDED",
            Some(v1::error_detail::Detail::LimitExceeded(v1::LimitExceeded {
                limit: "max_group_bytes".to_owned(),
                max: *limit,
                actual: *actual,
            })),
        ),
        DocError::IdempotencyLookupUnavailable
        | DocError::ReplicaOverlayFull { .. }
        | DocError::ReplicaSuffixUnavailable => Status::unavailable(err.to_string()),
        DocError::MutationStagingTimeout | DocError::BaseStore(SstStoreError::ReaderFillBusy) => {
            status_with_detail(
                Code::Unavailable,
                err.to_string(),
                "OVERLOADED",
                Some(unavailable_detail(v1::UnavailableReason::Overloaded, 100)),
            )
        }
        DocError::BaseStore(SstStoreError::Store(store_err @ StoreError::Unavailable(_))) => {
            map_store_error(store_err)
        }
        DocError::WriteAdmissionClosed => Status::unavailable("partition archive uploader stopped"),
        DocError::NotFound => {
            status_with_detail(Code::NotFound, err.to_string(), "DOCUMENT_NOT_FOUND", None)
        }
        DocError::ConditionFailed(expression) => status_with_detail(
            Code::Aborted,
            err.to_string(),
            "CONDITION_FAILED",
            Some(v1::error_detail::Detail::ConditionFailed(
                v1::ConditionFailed {
                    op_index,
                    expression: expression.clone(),
                },
            )),
        ),
        DocError::IdempotencyConflict { .. } => status_with_detail(
            Code::AlreadyExists,
            err.to_string(),
            "IDEMPOTENCY_CONFLICT",
            None,
        ),
        DocError::VersionMismatch { expected, actual } => status_with_detail(
            Code::Aborted,
            err.to_string(),
            "VERSION_CONFLICT",
            Some(v1::error_detail::Detail::VersionConflict(
                v1::VersionConflict {
                    key,
                    expected: expected.map(version_to_proto),
                    actual: actual.map(version_to_proto),
                    exists: actual.is_some(),
                    op_index,
                },
            )),
        ),
        DocError::Patch(patch_err) => map_patch_error(patch_err, op_index),
        DocError::Repl(repl_err) => map_repl_error(repl_err),
        DocError::Codec(_)
        | DocError::FoldedReplayMismatch(_)
        | DocError::ReclaimedReplay(_)
        | DocError::BaseStore(_)
        | DocError::MutationReadRequired(_) => {
            status_with_detail(Code::Internal, err.to_string(), "INTERNAL", None)
        }
    }
}

fn map_patch_error(err: &PatchError, op_index: u32) -> Status {
    match err {
        PatchError::InvalidPointer(_) | PatchError::InvalidJson(_) => {
            status_with_detail(Code::InvalidArgument, err.to_string(), "BAD_REQUEST", None)
        }
        PatchError::PathNotFound(path) | PatchError::ParentNotFound(path) => status_with_detail(
            Code::FailedPrecondition,
            err.to_string(),
            "PATCH_FAILED",
            Some(v1::error_detail::Detail::PatchFailed(v1::PatchFailed {
                op_index,
                path: path.clone(),
                reason: err.to_string(),
            })),
        ),
        PatchError::TypeMismatch(_) | PatchError::IndexOutOfBounds { .. } => status_with_detail(
            Code::FailedPrecondition,
            err.to_string(),
            "PATCH_FAILED",
            Some(v1::error_detail::Detail::PatchFailed(v1::PatchFailed {
                op_index,
                path: String::new(),
                reason: err.to_string(),
            })),
        ),
        PatchError::DocumentTooLarge { size, limit } => status_with_detail(
            Code::InvalidArgument,
            err.to_string(),
            "LIMIT_EXCEEDED",
            Some(v1::error_detail::Detail::LimitExceeded(v1::LimitExceeded {
                limit: "DOCUMENT_SIZE".to_owned(),
                max: *limit as u64,
                actual: *size as u64,
            })),
        ),
    }
}

pub(super) fn map_store_error(err: &StoreError) -> Status {
    match err {
        StoreError::NotFound(_) => {
            status_with_detail(Code::NotFound, err.to_string(), "KEYSPACE_NOT_FOUND", None)
        }
        StoreError::AlreadyExists(_) => status_with_detail(
            Code::AlreadyExists,
            err.to_string(),
            "KEYSPACE_EXISTS",
            None,
        ),
        StoreError::Precondition(_) => status_with_detail(
            Code::Unavailable,
            err.to_string(),
            "FENCED",
            Some(unavailable_detail(v1::UnavailableReason::Fenced, 0)),
        ),
        StoreError::Unavailable(_) | StoreError::Indeterminate(_) => no_quorum(err.to_string(), 0),
        StoreError::Invalid(_) | StoreError::Corrupt { .. } | StoreError::Unreadable { .. } => {
            status_with_detail(Code::Internal, err.to_string(), "INTERNAL", None)
        }
    }
}

#[cfg(test)]
mod retry_tests;
#[cfg(test)]
mod tests;
