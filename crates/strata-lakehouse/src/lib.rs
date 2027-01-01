//! Zero-egress pure-Rust Apache Parquet and Apache Iceberg v2 lakehouse exporter for StrataDB.
//!
//! Writes ZSTD-compressed Apache Parquet data files (with Iceberg `PARQUET:field_id` metadata,
//! optional typed JSON/tuple-key column projections, and exact column min/max bounds) and
//! atomic CAS Apache Iceberg v2 metadata (`v{N}.metadata.json`, Avro manifests, Avro manifest
//! lists, and `version-hint.text`) directly into any [`strata_substrate::ObjectStore`]—enabling
//! zero-egress analytics in `DuckDB`, Trino, Spark, and `PyIceberg`.

pub mod config;
pub mod cursor;
pub mod error;
pub mod exporter;
mod feed_buffer;
mod feed_runner;
pub mod iceberg;
pub mod parquet_writer;
pub mod record;
pub mod schema;
mod stats;

pub use config::{ExportConfig, ExportFormat};
pub use cursor::CursorCondition;
pub use error::LakehouseError;
pub use exporter::{LakehouseExporter, SyncReport};
pub use iceberg::avro::{
    ManifestDataFile, ManifestListEntry, decode_manifest_list, encode_manifest,
    encode_manifest_list,
};
pub use iceberg::catalog::{
    ExportState, IcebergTableCommitter, PreparedDataFile, TableCommitOutcome,
};
pub use iceberg::metadata::{IcebergSnapshot, TableMetadata};
pub use iceberg::parquet_catalog::ParquetTableCommitter;
pub use parquet_writer::{DEFAULT_ZSTD_LEVEL, ParquetFileStats, write_parquet_file};
pub use record::{ExportOp, ExportRecord, key_elements_to_json, utc_day_from_micros};
pub use schema::{
    ColumnProjection, ColumnSource, ColumnType, ExportSchema, FIRST_PROJECTED_FIELD_ID,
};
