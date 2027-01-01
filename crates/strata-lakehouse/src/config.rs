//! Configuration types and validation for [`crate::LakehouseExporter`].

use std::time::Duration;

use serde::{Deserialize, Serialize};
use stratadb_client::OnPositionExpired;

use crate::error::LakehouseError;
use crate::parquet_writer::DEFAULT_ZSTD_LEVEL;
use crate::schema::{ColumnProjection, ExportSchema};

/// Output table format written to the object store.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExportFormat {
    /// Full Apache Iceberg v2 table (Parquet data + Avro manifests/manifest-list + CAS metadata).
    #[default]
    Iceberg,
    /// Plain Hive-partitioned Parquet lake (`dt=YYYY-MM-DD/*.parquet` + `_strata_export_state.json`).
    Parquet,
}

/// Configuration for [`crate::LakehouseExporter`].
#[derive(Clone, Debug)]
pub struct ExportConfig {
    /// Source StrataDB namespace.
    pub namespace: String,
    /// Source StrataDB keyspace.
    pub keyspace: String,
    /// Durable StrataDB consumer group name (must match `[a-z][a-z0-9_]{0,62}`).
    pub consumer_group: String,
    /// Principal recorded on `EnsureConsumer`.
    pub principal: String,
    /// Object-store root prefix (tables land under `<prefix>/<namespace>/<keyspace>`).
    pub prefix: String,
    /// Optional base URI for Iceberg metadata paths (e.g. `s3://bucket` or `file:///tmp/lake`);
    /// when `None`, uses relative `<prefix>/<namespace>/<keyspace>`.
    pub base_uri: Option<String>,
    /// Output table format (`Iceberg` or `Parquet`).
    pub format: ExportFormat,
    /// Optional typed column projections promoted into Parquet/Iceberg columns.
    pub projections: Vec<ColumnProjection>,
    /// Maximum rows written into a single Parquet data file before splitting.
    pub max_rows_per_file: usize,
    /// Snapshot/Subscribe RPC batch size (`1..=1000`).
    pub rpc_batch_size: u32,
    /// ZSTD compression level for Parquet files (`1..=22`).
    pub zstd_level: i32,
    /// Include `previous_json` (`before` image) on updates and deletes.
    pub include_previous: bool,
    /// Mirror committed feed positions back to StrataDB via `Checkpoint`.
    pub commit_checkpoints: bool,
    /// Idle catch-up window for one-shot `Subscribe` drain.
    pub idle_timeout: Duration,
    /// Flush interval in continuous streaming mode.
    pub flush_interval: Duration,
    /// Recovery policy when the StrataDB log retention floor passes our saved cursor.
    pub on_position_expired: OnPositionExpired,
}

impl ExportConfig {
    /// Builds a sensible default [`ExportConfig`] for `namespace`/`keyspace`.
    #[must_use]
    pub fn new(namespace: impl Into<String>, keyspace: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            keyspace: keyspace.into(),
            consumer_group: "lakehouse_export".to_owned(),
            principal: "lakehouse_export".to_owned(),
            prefix: "lakehouse".to_owned(),
            base_uri: None,
            format: ExportFormat::Iceberg,
            projections: Vec::new(),
            max_rows_per_file: 100_000,
            rpc_batch_size: 500,
            zstd_level: DEFAULT_ZSTD_LEVEL,
            include_previous: false,
            commit_checkpoints: true,
            idle_timeout: Duration::from_millis(300),
            flush_interval: Duration::from_secs(5),
            on_position_expired: OnPositionExpired::Stop,
        }
    }

    /// Validates configuration invariants and builds the table's [`ExportSchema`].
    pub fn validate(&self) -> Result<ExportSchema, LakehouseError> {
        if self.namespace.trim().is_empty() || self.keyspace.trim().is_empty() {
            return Err(LakehouseError::InvalidConfig(
                "namespace and keyspace must be non-empty".into(),
            ));
        }
        if !is_valid_catalog_id(&self.consumer_group) {
            return Err(LakehouseError::InvalidConfig(format!(
                "consumer_group {:?} must match [a-z][a-z0-9_]{{0,62}}",
                self.consumer_group
            )));
        }
        if self.max_rows_per_file == 0 {
            return Err(LakehouseError::InvalidConfig(
                "max_rows_per_file must be >= 1".into(),
            ));
        }
        if self.rpc_batch_size == 0 || self.rpc_batch_size > 1000 {
            return Err(LakehouseError::InvalidConfig(
                "rpc_batch_size must be in 1..=1000".into(),
            ));
        }
        if self.idle_timeout.is_zero() {
            return Err(LakehouseError::InvalidConfig(
                "idle_timeout must be > 0".into(),
            ));
        }
        if self.flush_interval.is_zero() {
            return Err(LakehouseError::InvalidConfig(
                "flush_interval must be > 0".into(),
            ));
        }
        ExportSchema::new(self.projections.clone())
    }

    /// Returns `<prefix>/<namespace>/<keyspace>` normalized without leading/trailing slashes.
    #[must_use]
    pub fn table_prefix(&self) -> String {
        let p = self.prefix.trim_matches('/');
        if p.is_empty() {
            format!("{}/{}", self.namespace, self.keyspace)
        } else {
            format!("{p}/{}/{}", self.namespace, self.keyspace)
        }
    }

    /// Returns the full Iceberg `TableMetadata.location` URI.
    #[must_use]
    pub fn table_location(&self) -> String {
        let rel = self.table_prefix();
        match self.base_uri.as_deref().map(|s| s.trim_end_matches('/')) {
            Some(base) if !base.is_empty() => format!("{base}/{rel}"),
            _ => rel,
        }
    }
}

fn is_valid_catalog_id(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() || bytes.len() > 63 {
        return false;
    }
    bytes[0].is_ascii_lowercase()
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
}
