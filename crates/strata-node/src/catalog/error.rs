//! Error types for cluster keyspace ID claims, schema records, and versioned routing tables.

use strata_keys::KeyError;
use strata_substrate::StoreError;
use thiserror::Error;

use crate::coord::CoordError;

/// Errors raised while managing keyspaces, schemas, and versioned routing tables.
#[derive(Debug, Error)]
pub enum CatalogError {
    #[error("invalid catalog identifier: {0}")]
    InvalidName(String),
    #[error("invalid keyspace schema: {0}")]
    InvalidSchema(String),
    #[error("invalid routing table: {0}")]
    InvalidRouting(String),
    #[error("keyspace {namespace}/{keyspace} already exists")]
    KeyspaceExists { namespace: String, keyspace: String },
    #[error("keyspace {namespace}/{keyspace} not found")]
    KeyspaceNotFound { namespace: String, keyspace: String },
    #[error("keyspace {namespace}/{keyspace} is dropped (purge_after_ms={purge_after_ms})")]
    KeyspaceDropped {
        namespace: String,
        keyspace: String,
        purge_after_ms: u64,
    },
    #[error("keyspace {namespace}/{keyspace} purge deadline {purge_after_ms} has passed")]
    KeyspacePurging {
        namespace: String,
        keyspace: String,
        purge_after_ms: u64,
    },
    #[error(
        "schema version conflict on {namespace}/{keyspace}: expected {expected}, actual {actual}"
    )]
    SchemaVersionConflict {
        namespace: String,
        keyspace: String,
        expected: u64,
        actual: u64,
    },
    #[error("consumer group {consumer:?} not found for keyspace {namespace}/{keyspace}")]
    ConsumerNotFound {
        namespace: String,
        keyspace: String,
        consumer: String,
    },
    #[error("consumer group {consumer:?} on {namespace}/{keyspace} is in use: {reason}")]
    ConsumerInUse {
        namespace: String,
        keyspace: String,
        consumer: String,
        reason: String,
    },
    #[error("routing version {version} not found for keyspace {namespace}/{keyspace}")]
    RoutingNotFound {
        namespace: String,
        keyspace: String,
        version: u64,
    },
    #[error("catalog version conflict: expected {expected}, actual {actual}")]
    VersionConflict { expected: u64, actual: u64 },
    #[error("unable to allocate a free keyspace_id after exhausting claim retries")]
    IdExhausted,
    #[error("invalid key encoding: {0}")]
    Key(#[from] KeyError),
    #[error(transparent)]
    Coord(#[from] CoordError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("catalog JSON codec: {0}")]
    Json(#[from] serde_json::Error),
}
