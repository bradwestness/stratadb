//! Structured gRPC status helpers for catalog errors and `MOVED` / `NOT_OWNER` redirects.

use std::collections::HashMap;

use strata_node::catalog::CatalogError;
use strata_node::feed::FeedError;
use strata_node::split::SplitError;
use strata_proto::{encode_error_detail, v1};
use tonic::{Code, Status};

use super::{
    ERROR_DOMAIN, map_coord_error, map_doc_error, map_repl_error, map_store_error,
    status_with_detail, unavailable_detail,
};

/// Builds a canonical `OUT_OF_RANGE` (`POSITION_EXPIRED`) status when a feed cursor predates retention.
#[must_use]
pub fn position_expired_status(earliest_available: u64, message: impl Into<String>) -> Status {
    status_with_detail(
        Code::OutOfRange,
        message,
        "POSITION_EXPIRED",
        Some(v1::error_detail::Detail::PositionExpired(
            v1::PositionExpired { earliest_available },
        )),
    )
}

/// Maps pull change-feed [`FeedError`]s into canonical gRPC statuses with `ErrorDetail`.
#[must_use]
pub fn map_feed_error(err: &FeedError) -> Status {
    match err {
        FeedError::PositionExpired { earliest_available } => {
            position_expired_status(earliest_available.0, err.to_string())
        }
        FeedError::NotServing { partition_id } => not_owner_status(
            String::new(),
            Vec::new(),
            format!("node does not serve partition {partition_id:?}"),
        ),
        FeedError::InvalidRequest(_) => {
            status_with_detail(Code::InvalidArgument, err.to_string(), "BAD_REQUEST", None)
        }
        FeedError::Coord(e) => map_coord_error(e),
        FeedError::Store(e) => map_store_error(e),
        FeedError::Codec(_) | FeedError::Archive(_) => {
            status_with_detail(Code::Internal, err.to_string(), "INTERNAL", None)
        }
        FeedError::ScanLimitExceeded { max_entries } => super::limit_exceeded_status(
            "max_history_scan_entries",
            *max_entries,
            max_entries.saturating_add(1),
            err.to_string(),
        ),
    }
}

/// Builds a canonical `UNAVAILABLE` (`SPLIT_IN_PROGRESS`) retryable status.
#[must_use]
pub fn split_in_progress_status(partition_id: String, retry_after_ms: u64) -> Status {
    status_with_detail(
        Code::Unavailable,
        format!("partition {partition_id:?} is splitting; retry shortly"),
        "SPLIT_IN_PROGRESS",
        Some(v1::error_detail::Detail::SplitInProgress(
            v1::SplitInProgress {
                partition_id,
                retry_after_ms,
            },
        )),
    )
}

/// Builds a canonical `UNAVAILABLE` (`HANDOFF`) retryable status during graceful ownership transfer.
#[must_use]
pub fn handoff_status(retry_after_ms: u64) -> Status {
    status_with_detail(
        Code::Unavailable,
        "partition ownership handoff in progress; retry shortly",
        "HANDOFF",
        Some(unavailable_detail(
            v1::UnavailableReason::Handoff,
            retry_after_ms,
        )),
    )
}

/// Maps metadata-only [`SplitError`]s into canonical gRPC statuses with `ErrorDetail`.
#[must_use]
pub fn map_split_error(err: &SplitError) -> Status {
    match err {
        SplitError::NoValidSplitKey(_) | SplitError::InvalidRequest(_) | SplitError::Key(_) => {
            status_with_detail(Code::InvalidArgument, err.to_string(), "BAD_REQUEST", None)
        }
        SplitError::AbortedBeforeSeal | SplitError::Conflict(_) => {
            status_with_detail(Code::Aborted, err.to_string(), "SPLIT_CONFLICT", None)
        }
        SplitError::Coord(e) => map_coord_error(e),
        SplitError::Repl(e) => map_repl_error(e),
        SplitError::Doc(e) => map_doc_error(e),
        SplitError::Catalog(e) => map_catalog_error(e),
        SplitError::Store(e) => map_store_error(e),
        SplitError::Oblog(e) => crate::grpc::data_service::oblog::map_oblog_error(e),
        SplitError::Fold(_) | SplitError::Manifest(_) | SplitError::Sst(_) => {
            status_with_detail(Code::Internal, err.to_string(), "INTERNAL", None)
        }
    }
}

/// Builds a canonical `FAILED_PRECONDITION` (`MOVED`) redirect status with fresh routing info.
#[must_use]
pub fn moved_status(
    routing_version: u64,
    partitions: Vec<v1::PartitionRoute>,
    message: impl Into<String>,
) -> Status {
    status_with_detail(
        Code::FailedPrecondition,
        message,
        "MOVED",
        Some(v1::error_detail::Detail::Moved(v1::Moved {
            routing_version,
            partitions,
        })),
    )
}

/// Builds a canonical `FAILED_PRECONDITION` (`NOT_OWNER`) redirect status with owner hints.
#[must_use]
pub fn not_owner_status(
    owner_node: String,
    replica_hints: Vec<String>,
    message: impl Into<String>,
) -> Status {
    status_with_detail(
        Code::FailedPrecondition,
        message,
        "NOT_OWNER",
        Some(v1::error_detail::Detail::NotOwner(v1::NotOwner {
            owner_node,
            replica_hints,
        })),
    )
}

/// Maps keyspace catalog [`CatalogError`]s into canonical gRPC statuses with `ErrorDetail`.
#[must_use]
pub fn map_catalog_error(err: &CatalogError) -> Status {
    match err {
        CatalogError::InvalidName(_)
        | CatalogError::InvalidSchema(_)
        | CatalogError::InvalidRouting(_)
        | CatalogError::Key(_) => {
            status_with_detail(Code::InvalidArgument, err.to_string(), "BAD_REQUEST", None)
        }
        CatalogError::KeyspaceExists { .. } => status_with_detail(
            Code::AlreadyExists,
            err.to_string(),
            "KEYSPACE_EXISTS",
            None,
        ),
        CatalogError::KeyspaceNotFound { .. } => {
            status_with_detail(Code::NotFound, err.to_string(), "KEYSPACE_NOT_FOUND", None)
        }
        CatalogError::ConsumerNotFound { .. } => {
            status_with_detail(Code::NotFound, err.to_string(), "CONSUMER_NOT_FOUND", None)
        }
        CatalogError::ConsumerInUse { .. } => status_with_detail(
            Code::FailedPrecondition,
            err.to_string(),
            "CONSUMER_IN_USE",
            None,
        ),
        CatalogError::RoutingNotFound { .. } => {
            status_with_detail(Code::NotFound, err.to_string(), "ROUTING_NOT_FOUND", None)
        }
        CatalogError::KeyspaceDropped { purge_after_ms, .. } => {
            let mut metadata = HashMap::new();
            metadata.insert("purge_after".to_owned(), purge_after_ms.to_string());
            let envelope = v1::ErrorDetail {
                info: Some(v1::ErrorInfo {
                    reason: "KEYSPACE_DROPPED".to_owned(),
                    domain: ERROR_DOMAIN.to_owned(),
                    metadata,
                }),
                detail: None,
            };
            Status::with_details(
                Code::NotFound,
                err.to_string(),
                encode_error_detail(&envelope),
            )
        }
        CatalogError::KeyspacePurging { .. } => status_with_detail(
            Code::FailedPrecondition,
            err.to_string(),
            "KEYSPACE_PURGING",
            None,
        ),
        CatalogError::SchemaVersionConflict { .. } => status_with_detail(
            Code::FailedPrecondition,
            err.to_string(),
            "SCHEMA_VERSION_CONFLICT",
            None,
        ),
        CatalogError::VersionConflict { .. } => {
            status_with_detail(Code::Aborted, err.to_string(), "VERSION_CONFLICT", None)
        }
        CatalogError::IdExhausted => status_with_detail(
            Code::ResourceExhausted,
            err.to_string(),
            "ID_EXHAUSTED",
            None,
        ),
        CatalogError::Coord(coord_err) => map_coord_error(coord_err),
        CatalogError::Store(store_err) => map_store_error(store_err),
        CatalogError::Json(_) => {
            status_with_detail(Code::Internal, err.to_string(), "INTERNAL", None)
        }
    }
}
