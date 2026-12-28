//! Structured gRPC status helpers for catalog errors and `MOVED` / `NOT_OWNER` redirects.

use strata_node::catalog::CatalogError;
use strata_proto::v1;
use tonic::{Code, Status};

use super::{map_coord_error, map_store_error, status_with_detail};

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
        CatalogError::RoutingNotFound { .. } => {
            status_with_detail(Code::NotFound, err.to_string(), "ROUTING_NOT_FOUND", None)
        }
        CatalogError::KeyspaceDropped { .. } => status_with_detail(
            Code::FailedPrecondition,
            err.to_string(),
            "KEYSPACE_DROPPED",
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
