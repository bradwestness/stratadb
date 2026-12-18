//! Structured `strata.v1.ErrorDetail` construction for canonical gRPC status mapping
//! (`specs/proto.md` §6).

use std::collections::HashMap;

use bytes::Bytes;
use strata_node::coord::CoordError;
use strata_node::doc::{DocError, PatchError};
use strata_node::repl::ReplError;
use strata_proto::{ProtoError, encode_error_detail, v1};
use strata_substrate::StoreError;
use tonic::{Code, Status};

use super::convert::version_to_proto;

/// Canonical error domain stamped in every `strata.v1.ErrorInfo`.
pub const ERROR_DOMAIN: &str = "stratadb.io";

fn status_with_detail(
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

fn unavailable_detail(
    reason: v1::UnavailableReason,
    retry_after_ms: u64,
) -> v1::error_detail::Detail {
    v1::error_detail::Detail::Unavailable(v1::Unavailable {
        reason: reason as i32,
        retry_after_ms,
    })
}

pub(crate) fn archive_backpressure() -> Status {
    status_with_detail(
        Code::ResourceExhausted,
        "too many mutations awaiting archive confirmation for this partition",
        "BACKPRESSURE",
        Some(v1::error_detail::Detail::RetryAfter(v1::RetryAfter {
            delay_ms: 100,
            signal: v1::BackpressureSignal::UploadLag as i32,
        })),
    )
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
    status_with_detail(
        Code::Unavailable,
        "write cannot confirm durable archive coverage",
        "NO_QUORUM",
        Some(unavailable_detail(v1::UnavailableReason::NoQuorum, 0)),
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
        | CoordError::OwnerStillLive { .. } => status_with_detail(
            Code::Unavailable,
            err.to_string(),
            "FENCED",
            Some(unavailable_detail(v1::UnavailableReason::Fenced, 0)),
        ),
        CoordError::StormGuardOpen {
            cooldown_remaining_ms,
            ..
        } => status_with_detail(
            Code::Unavailable,
            err.to_string(),
            "NO_QUORUM",
            Some(unavailable_detail(
                v1::UnavailableReason::NoQuorum,
                *cooldown_remaining_ms,
            )),
        ),
        CoordError::AmbiguousWrite(_) => status_with_detail(
            Code::Unavailable,
            err.to_string(),
            "NO_QUORUM",
            Some(unavailable_detail(v1::UnavailableReason::NoQuorum, 0)),
        ),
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
        ReplError::QuorumFailed { .. } | ReplError::Transport(_) => status_with_detail(
            Code::Unavailable,
            err.to_string(),
            "NO_QUORUM",
            Some(unavailable_detail(v1::UnavailableReason::NoQuorum, 0)),
        ),
        ReplError::Coord(coord_err) => map_coord_error(coord_err),
        ReplError::Store(store_err) => map_store_error(store_err),
        ReplError::LogMismatch { .. }
        | ReplError::MissingLogDevice
        | ReplError::Log(_)
        | ReplError::A5Gap { .. }
        | ReplError::Codec(_) => {
            status_with_detail(Code::Internal, err.to_string(), "INTERNAL", None)
        }
    }
}

/// Maps owner document engine [`DocError`]s into canonical gRPC statuses with `ErrorDetail`.
#[must_use]
pub fn map_doc_error(err: &DocError) -> Status {
    match err {
        DocError::InvalidDocument(_)
        | DocError::InvalidKey(_)
        | DocError::InvalidKeyBytes(_)
        | DocError::InvalidRequest(_)
        | DocError::CrossGroupBatch { .. } => {
            status_with_detail(Code::InvalidArgument, err.to_string(), "BAD_REQUEST", None)
        }
        DocError::IdempotencyLookupUnavailable => Status::unavailable(err.to_string()),
        DocError::WriteAdmissionClosed => Status::unavailable("partition archive uploader stopped"),
        DocError::NotFound => {
            status_with_detail(Code::NotFound, err.to_string(), "DOCUMENT_NOT_FOUND", None)
        }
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
                    key: Bytes::new(),
                    expected: expected.map(version_to_proto),
                    actual: actual.map(version_to_proto),
                    exists: actual.is_some(),
                    op_index: 0,
                },
            )),
        ),
        DocError::Patch(patch_err) => map_patch_error(patch_err),
        DocError::Repl(repl_err) => map_repl_error(repl_err),
        DocError::Codec(_) => status_with_detail(Code::Internal, err.to_string(), "INTERNAL", None),
    }
}

fn map_patch_error(err: &PatchError) -> Status {
    match err {
        PatchError::InvalidPointer(_) | PatchError::InvalidJson(_) => {
            status_with_detail(Code::InvalidArgument, err.to_string(), "BAD_REQUEST", None)
        }
        PatchError::PathNotFound(path) | PatchError::ParentNotFound(path) => status_with_detail(
            Code::FailedPrecondition,
            err.to_string(),
            "PATCH_FAILED",
            Some(v1::error_detail::Detail::PatchFailed(v1::PatchFailed {
                op_index: 0,
                path: path.clone(),
                reason: err.to_string(),
            })),
        ),
        PatchError::TypeMismatch(_) | PatchError::IndexOutOfBounds { .. } => status_with_detail(
            Code::FailedPrecondition,
            err.to_string(),
            "PATCH_FAILED",
            Some(v1::error_detail::Detail::PatchFailed(v1::PatchFailed {
                op_index: 0,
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

fn map_store_error(err: &StoreError) -> Status {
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
        StoreError::Unavailable(_) | StoreError::Indeterminate(_) => status_with_detail(
            Code::Unavailable,
            err.to_string(),
            "NO_QUORUM",
            Some(unavailable_detail(v1::UnavailableReason::NoQuorum, 0)),
        ),
        StoreError::Invalid(_) | StoreError::Corrupt { .. } | StoreError::Unreadable { .. } => {
            status_with_detail(Code::Internal, err.to_string(), "INTERNAL", None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use strata_node::doc::DocumentVersion;
    use strata_substrate::{Epoch, LogPosition, ObjectPath};

    fn assert_status(status: &Status, code: Code, reason: &str) -> v1::ErrorDetail {
        assert_eq!(status.code(), code);
        let detail = strata_proto::decode_error_detail(status.details()).expect("decode detail");
        let info = detail.info.as_ref().expect("ErrorInfo");
        assert_eq!(info.domain, ERROR_DOMAIN);
        assert_eq!(info.reason, reason);
        detail
    }

    #[test]
    fn maps_limit_exceeded_to_invalid_argument() {
        let proto_status = map_proto_error(&ProtoError::PayloadTooLarge {
            field: "json",
            size: 2048,
            limit: 1024,
        });
        let detail = assert_status(&proto_status, Code::InvalidArgument, "LIMIT_EXCEEDED");
        assert!(matches!(
            detail.detail,
            Some(v1::error_detail::Detail::LimitExceeded(lim))
                if lim.limit == "json" && lim.max == 1024 && lim.actual == 2048
        ));

        let patch_status = map_doc_error(&DocError::Patch(PatchError::DocumentTooLarge {
            size: 5000,
            limit: 4096,
        }));
        let detail = assert_status(&patch_status, Code::InvalidArgument, "LIMIT_EXCEEDED");
        assert!(matches!(
            detail.detail,
            Some(v1::error_detail::Detail::LimitExceeded(lim))
                if lim.limit == "DOCUMENT_SIZE" && lim.max == 4096 && lim.actual == 5000
        ));
    }

    #[test]
    fn maps_coord_codec_to_internal_and_storm_guard_retry_hint() {
        let codec_status = map_coord_error(&CoordError::Codec("corrupt head json".to_owned()));
        let _ = assert_status(&codec_status, Code::Internal, "INTERNAL");

        let storm_status = map_coord_error(&CoordError::StormGuardOpen {
            consecutive_failures: 4,
            cooldown_remaining_ms: 12_500,
        });
        let detail = assert_status(&storm_status, Code::Unavailable, "NO_QUORUM");
        assert!(matches!(
            detail.detail,
            Some(v1::error_detail::Detail::Unavailable(u))
                if u.reason == v1::UnavailableReason::NoQuorum as i32 && u.retry_after_ms == 12_500
        ));

        let fenced_coord = map_coord_error(&CoordError::OwnerStillLive {
            owner: "n1".to_owned(),
        });
        let detail = assert_status(&fenced_coord, Code::Unavailable, "FENCED");
        assert!(matches!(
            detail.detail,
            Some(v1::error_detail::Detail::Unavailable(u))
                if u.reason == v1::UnavailableReason::Fenced as i32
        ));
    }

    #[test]
    fn maps_transient_repl_and_store_errors_to_unavailable_with_detail() {
        let fenced = map_repl_error(&ReplError::Fenced {
            promised_epoch: Epoch(3),
        });
        let detail = assert_status(&fenced, Code::Unavailable, "FENCED");
        assert!(matches!(
            detail.detail,
            Some(v1::error_detail::Detail::Unavailable(u))
                if u.reason == v1::UnavailableReason::Fenced as i32
        ));

        let stepped = map_repl_error(&ReplError::SteppedDown);
        let detail = assert_status(&stepped, Code::Unavailable, "FENCED");
        assert!(matches!(
            detail.detail,
            Some(v1::error_detail::Detail::Unavailable(u))
                if u.reason == v1::UnavailableReason::Fenced as i32
        ));

        let activating = map_repl_error(&ReplError::EpochNotActivated { epoch: Epoch(2) });
        let detail = assert_status(&activating, Code::Unavailable, "ACTIVATING");
        assert!(matches!(
            detail.detail,
            Some(v1::error_detail::Detail::Unavailable(u))
                if u.reason == v1::UnavailableReason::Activating as i32
        ));

        let store_unavail = map_coord_error(&CoordError::Store(StoreError::Unavailable(
            "s3 503".to_owned(),
        )));
        let detail = assert_status(&store_unavail, Code::Unavailable, "NO_QUORUM");
        assert!(matches!(
            detail.detail,
            Some(v1::error_detail::Detail::Unavailable(u))
                if u.reason == v1::UnavailableReason::NoQuorum as i32
        ));

        let store_precond = map_coord_error(&CoordError::Store(StoreError::Precondition(
            ObjectPath::parse("partitions/p0/head").expect("path"),
        )));
        let detail = assert_status(&store_precond, Code::Unavailable, "FENCED");
        assert!(matches!(
            detail.detail,
            Some(v1::error_detail::Detail::Unavailable(u))
                if u.reason == v1::UnavailableReason::Fenced as i32
        ));
    }

    #[test]
    fn maps_version_mismatch_to_aborted_version_conflict() {
        let actual = DocumentVersion {
            epoch: Epoch(1),
            position: LogPosition(7),
        };
        let exists_status = map_doc_error(&DocError::VersionMismatch {
            expected: None,
            actual: Some(actual),
        });
        let detail = assert_status(&exists_status, Code::Aborted, "VERSION_CONFLICT");
        assert!(matches!(
            detail.detail,
            Some(v1::error_detail::Detail::VersionConflict(vc))
                if vc.exists && vc.expected.is_none() && vc.actual.is_some()
        ));

        let expected = DocumentVersion {
            epoch: Epoch(1),
            position: LogPosition(5),
        };
        let stale_status = map_doc_error(&DocError::VersionMismatch {
            expected: Some(expected),
            actual: Some(actual),
        });
        let detail = assert_status(&stale_status, Code::Aborted, "VERSION_CONFLICT");
        assert!(matches!(
            detail.detail,
            Some(v1::error_detail::Detail::VersionConflict(vc))
                if vc.exists && vc.expected.is_some() && vc.actual.is_some()
        ));
    }

    #[test]
    fn maps_store_invalid_and_corruption_to_internal() {
        let coord_store_invalid = map_coord_error(&CoordError::Store(StoreError::Invalid(
            "malformed backend version token".to_owned(),
        )));
        let _ = assert_status(&coord_store_invalid, Code::Internal, "INTERNAL");

        let repl_store_invalid = map_repl_error(&ReplError::Store(StoreError::Invalid(
            "operation not supported".to_owned(),
        )));
        let _ = assert_status(&repl_store_invalid, Code::Internal, "INTERNAL");

        let corrupt_object = map_coord_error(&CoordError::Store(StoreError::Corrupt {
            path: ObjectPath::parse("partitions/p0/head").unwrap(),
            reason: "truncated header".into(),
        }));
        let _ = assert_status(&corrupt_object, Code::Internal, "INTERNAL");

        let corrupt_head_json = br#"{
            "partition_id": "p0",
            "epoch": 1,
            "revision": 1,
            "write_nonce": 1,
            "owner": "n/1",
            "replicas": ["n/1"],
            "learners": [],
            "degraded": true,
            "activated": false,
            "owner_history": {
                "1": { "partition_epoch": 1, "node_id": "n/1", "node_epoch": 0 }
            }
        }"#;
        let decode_err = strata_node::coord::PartitionHead::from_json_bytes(corrupt_head_json)
            .expect_err("corrupt identifier in head JSON must fail decode");
        let corrupt_status = map_coord_error(&decode_err);
        let _ = assert_status(&corrupt_status, Code::Internal, "INTERNAL");
    }
}
