//! Apache Iceberg v2 `TableMetadata` JSON model (`format-version = 2`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::error::LakehouseError;
use crate::schema::{ExportSchema, FIELD_ID_COMMITTED_AT};

/// Iceberg partition field ID for `day(strata_committed_at)` (Iceberg v2 convention starts at 1000).
pub const PARTITION_FIELD_ID_DAY: i32 = 1000;

/// Property key storing the serialized StrataDB exporter cursor state inside `TableMetadata`.
pub const PROP_STRATA_EXPORT_STATE: &str = "strata.export.state";

/// Durable exporter progress persisted atomically alongside every lakehouse commit.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportState {
    /// Portable `"v1.<base64url>"` StrataDB `CursorSet` token after the last committed batch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_token: Option<String>,
    /// Cumulative number of records exported across all commits.
    #[serde(default)]
    pub total_records: u64,
    /// Cumulative number of Parquet data files written across all commits.
    #[serde(default)]
    pub total_files: u64,
    /// Most recent committed Iceberg snapshot ID (or commit sequence in Parquet mode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_snapshot_id: Option<i64>,
    /// Unique commit identifier used to disambiguate `StoreError::Indeterminate` writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_commit_id: Option<String>,
    /// Bounded recent commit IDs used to disambiguate overwritten `StoreError::Indeterminate`
    /// state updates in plain Parquet mode.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recent_commit_ids: Vec<String>,
}

/// Full Apache Iceberg v2 table metadata document (`v{N}.metadata.json`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct TableMetadata {
    /// Always `2` for Apache Iceberg Format Version 2.
    pub format_version: i32,
    /// Stable UUID uniquely identifying this Iceberg table.
    pub table_uuid: String,
    /// Canonical table root location (e.g. `s3://bucket/lakehouse/ns/ks` or relative path).
    pub location: String,
    /// Monotonic v2 sequence number incremented on every committed snapshot.
    pub last_sequence_number: i64,
    /// Last metadata update timestamp in epoch milliseconds.
    pub last_updated_ms: i64,
    /// Highest assigned schema column field ID.
    pub last_column_id: i32,
    /// Active schema ID (`0` for initial schema, incremented on schema evolution).
    pub current_schema_id: i32,
    /// Iceberg schema definitions.
    pub schemas: Vec<Value>,
    /// Active partition spec ID.
    pub default_spec_id: i32,
    /// Iceberg partition specs (`day(strata_committed_at)`).
    pub partition_specs: Vec<Value>,
    /// Highest assigned partition field ID.
    pub last_partition_id: i32,
    /// Active sort order ID (`0` = unsorted).
    pub default_sort_order_id: i32,
    /// Sort order definitions.
    pub sort_orders: Vec<Value>,
    /// Free-form table properties (including `strata.export.state` and `write.format.default`).
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    /// Active snapshot ID (`None` before first commit).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_snapshot_id: Option<i64>,
    /// Committed Iceberg snapshots.
    #[serde(default)]
    pub snapshots: Vec<IcebergSnapshot>,
    /// Snapshot history log.
    #[serde(default)]
    pub snapshot_log: Vec<SnapshotLogEntry>,
    /// Previous metadata file history log.
    #[serde(default)]
    pub metadata_log: Vec<MetadataLogEntry>,
    /// Named Iceberg refs (`main` branch pointing to `current_snapshot_id`).
    #[serde(default)]
    pub refs: BTreeMap<String, SnapshotRef>,
}

/// One committed Apache Iceberg v2 snapshot entry.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct IcebergSnapshot {
    /// Positive 64-bit snapshot ID.
    pub snapshot_id: i64,
    /// Previous snapshot ID, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_snapshot_id: Option<i64>,
    /// Monotonic v2 sequence number.
    pub sequence_number: i64,
    /// Commit timestamp in epoch milliseconds.
    pub timestamp_ms: i64,
    /// Full path/URI to this snapshot's Avro manifest list file.
    pub manifest_list: String,
    /// Required summary map (`operation: "append"`, `added-data-files`, `added-records`, etc.).
    pub summary: BTreeMap<String, String>,
    /// Schema ID used for this snapshot.
    pub schema_id: i32,
}

/// Snapshot history log entry (`snapshot-log`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct SnapshotLogEntry {
    pub timestamp_ms: i64,
    pub snapshot_id: i64,
}

/// Prior metadata version log entry (`metadata-log`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct MetadataLogEntry {
    pub timestamp_ms: i64,
    pub metadata_file: String,
}

/// Iceberg branch/tag reference (`refs["main"]`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct SnapshotRef {
    pub snapshot_id: i64,
    #[serde(rename = "type")]
    pub ref_type: String,
}

impl TableMetadata {
    /// Initializes a fresh Iceberg v2 table metadata document for `location` and `schema`.
    #[must_use]
    pub fn new(location: String, schema: &ExportSchema, now_ms: i64) -> Self {
        let mut properties = BTreeMap::new();
        properties.insert("write.format.default".to_owned(), "parquet".to_owned());
        properties.insert(
            "write.parquet.compression-codec".to_owned(),
            "zstd".to_owned(),
        );
        properties.insert("created-by".to_owned(), "stratadb-lakehouse".to_owned());

        Self {
            format_version: 2,
            table_uuid: Uuid::new_v4().to_string(),
            location,
            last_sequence_number: 0,
            last_updated_ms: now_ms,
            last_column_id: schema.last_column_id(),
            current_schema_id: 0,
            schemas: vec![schema.iceberg_schema_json()],
            default_spec_id: 0,
            partition_specs: vec![day_partition_spec_json()],
            last_partition_id: PARTITION_FIELD_ID_DAY,
            default_sort_order_id: 0,
            sort_orders: vec![json!({ "order-id": 0, "fields": [] })],
            properties,
            current_snapshot_id: None,
            snapshots: Vec::new(),
            snapshot_log: Vec::new(),
            metadata_log: Vec::new(),
            refs: BTreeMap::new(),
        }
    }

    /// Returns the active partition spec fields JSON array (`[{"source-id": 9, ...}]`).
    #[must_use]
    pub fn day_partition_fields_json() -> Value {
        json!([
            {
                "name": "strata_committed_at_day",
                "transform": "day",
                "source-id": FIELD_ID_COMMITTED_AT,
                "field-id": PARTITION_FIELD_ID_DAY,
            }
        ])
    }

    /// Parses the serialized [`ExportState`] stored in `properties["strata.export.state"]`.
    pub(crate) fn parse_export_state(&self) -> Result<ExportState, LakehouseError> {
        let Some(raw) = self.properties.get(PROP_STRATA_EXPORT_STATE) else {
            return Ok(ExportState::default());
        };
        Ok(serde_json::from_str(raw)?)
    }

    /// Appends a newly committed Iceberg v2 snapshot, updating `metadata_log`, `snapshot_log`,
    /// `refs["main"]`, and `properties["strata.export.state"]`.
    pub(crate) fn append_snapshot(
        &mut self,
        params: SnapshotAppendParams,
        next_state: &ExportState,
    ) -> Result<(), LakehouseError> {
        if params.prev_version > 0 {
            self.metadata_log.push(MetadataLogEntry {
                timestamp_ms: self.last_updated_ms,
                metadata_file: format!(
                    "{}/metadata/v{}.metadata.json",
                    self.location, params.prev_version
                ),
            });
        }
        let mut summary = BTreeMap::new();
        summary.insert("operation".to_owned(), "append".to_owned());
        summary.insert(
            "added-data-files".to_owned(),
            params.added_files.to_string(),
        );
        summary.insert("added-records".to_owned(), params.added_records.to_string());
        summary.insert(
            "added-files-size".to_owned(),
            params.added_bytes.to_string(),
        );
        summary.insert(
            "total-records".to_owned(),
            next_state.total_records.to_string(),
        );
        summary.insert(
            "total-data-files".to_owned(),
            next_state.total_files.to_string(),
        );

        self.last_sequence_number = params.next_seq;
        self.last_updated_ms = params.now_ms;
        self.current_snapshot_id = Some(params.snapshot_id);
        self.snapshots.push(IcebergSnapshot {
            snapshot_id: params.snapshot_id,
            parent_snapshot_id: params.parent_snapshot_id,
            sequence_number: params.next_seq,
            timestamp_ms: params.now_ms,
            manifest_list: params.manifest_list_uri,
            summary,
            schema_id: self.current_schema_id,
        });
        self.snapshot_log.push(SnapshotLogEntry {
            timestamp_ms: params.now_ms,
            snapshot_id: params.snapshot_id,
        });
        self.refs.insert(
            "main".to_owned(),
            SnapshotRef {
                snapshot_id: params.snapshot_id,
                ref_type: "branch".to_owned(),
            },
        );
        self.properties.insert(
            PROP_STRATA_EXPORT_STATE.to_owned(),
            serde_json::to_string(next_state)?,
        );
        Ok(())
    }
}

/// Parameters required to append one snapshot entry to [`TableMetadata`].
pub(crate) struct SnapshotAppendParams {
    pub(crate) prev_version: u64,
    pub(crate) snapshot_id: i64,
    pub(crate) parent_snapshot_id: Option<i64>,
    pub(crate) next_seq: i64,
    pub(crate) now_ms: i64,
    pub(crate) manifest_list_uri: String,
    pub(crate) added_files: usize,
    pub(crate) added_records: u64,
    pub(crate) added_bytes: u64,
}

/// Computes a strictly monotonic positive Iceberg snapshot ID.
#[must_use]
pub(crate) fn next_snapshot_id(prev: Option<i64>, now_ms: i64) -> i64 {
    let candidate = now_ms.max(1);
    match prev {
        Some(p) if candidate <= p => p.saturating_add(1),
        _ => candidate,
    }
}

/// Returns the Iceberg v2 `partition-specs` entry for `day(strata_committed_at)`.
#[must_use]
pub fn day_partition_spec_json() -> Value {
    json!({
        "spec-id": 0,
        "fields": TableMetadata::day_partition_fields_json(),
    })
}
