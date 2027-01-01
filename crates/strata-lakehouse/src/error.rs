//! Typed errors for the StrataDB lakehouse exporter.

use strata_substrate::StoreError;
use stratadb_client::ClientError;
use thiserror::Error;

/// Errors returned by Parquet encoding, Iceberg v2 commits, and StrataDB feed export.
#[derive(Debug, Error)]
pub enum LakehouseError {
    /// Invalid configuration, column projection spec, or object path.
    #[error("invalid lakehouse configuration: {0}")]
    InvalidConfig(String),

    /// Object-store read/write/CAS failure.
    #[error("object store error: {0}")]
    Store(#[from] StoreError),

    /// Concurrent Iceberg commit conflict after exhausting CAS retries.
    #[error("concurrent table commit conflict: {0}")]
    CommitConflict(String),

    /// StrataDB client RPC or feed failure.
    #[error("StrataDB client error: {0}")]
    Client(#[from] ClientError),

    /// Arrow/Parquet serialization failure.
    #[error("Parquet encoding error: {0}")]
    Parquet(String),

    /// Iceberg Avro manifest/manifest-list encoding failure.
    #[error("Iceberg Avro error: {0}")]
    Avro(String),

    /// JSON metadata serialization/deserialization failure.
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
}
