use bytes::Bytes;
use strata_node::catalog::CatalogError;
use strata_node::coord::CoordError;
use strata_node::doc::{DocError, DocumentVersion, PatchError};
use strata_node::repl::ReplError;
use strata_proto::{ProtoError, v1};
use strata_substrate::{Epoch, LogPosition, ObjectPath, StoreError};
use tonic::{Code, Status};

use super::*;

pub(super) fn assert_status(status: &Status, code: Code, reason: &str) -> v1::ErrorDetail {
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

    let group_status = map_doc_error(&DocError::GroupSizeLimitExceeded {
        group_prefix: Bytes::from_static(b"g1"),
        limit: 1024,
        actual: 2048,
    });
    let detail = assert_status(&group_status, Code::InvalidArgument, "LIMIT_EXCEEDED");
    assert!(matches!(
        detail.detail,
        Some(v1::error_detail::Detail::LimitExceeded(lim))
            if lim.limit == "max_group_bytes" && lim.max == 1024 && lim.actual == 2048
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

#[test]
fn maps_moved_not_owner_and_catalog_errors() {
    let moved = moved_status(3, Vec::new(), "key out of range");
    let detail = assert_status(&moved, Code::FailedPrecondition, "MOVED");
    assert!(matches!(
        detail.detail,
        Some(v1::error_detail::Detail::Moved(m)) if m.routing_version == 3
    ));

    let not_owner = not_owner_status(
        "node-1".to_owned(),
        vec!["http://127.0.0.1:9001".to_owned()],
        "not owner",
    );
    let detail = assert_status(&not_owner, Code::FailedPrecondition, "NOT_OWNER");
    assert!(matches!(
        detail.detail,
        Some(v1::error_detail::Detail::NotOwner(no))
            if no.owner_node == "node-1" && no.replica_hints.len() == 1
    ));

    let exists = map_catalog_error(&CatalogError::KeyspaceExists {
        namespace: "default".to_owned(),
        keyspace: "orders".to_owned(),
    });
    let _ = assert_status(&exists, Code::AlreadyExists, "KEYSPACE_EXISTS");

    let not_found = map_catalog_error(&CatalogError::RoutingNotFound {
        namespace: "default".to_owned(),
        keyspace: "orders".to_owned(),
        version: 9,
    });
    let _ = assert_status(&not_found, Code::NotFound, "ROUTING_NOT_FOUND");
}
