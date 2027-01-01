//! Export schema definition, typed JSON/key projections, and Arrow/Iceberg v2 schema mapping.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::LakehouseError;

/// Iceberg field IDs for the 12 fixed StrataDB CDC/document columns.
pub const FIELD_ID_KEY: i32 = 1;
pub const FIELD_ID_NAMESPACE: i32 = 2;
pub const FIELD_ID_KEYSPACE: i32 = 3;
pub const FIELD_ID_PARTITION_ID: i32 = 4;
pub const FIELD_ID_OP: i32 = 5;
pub const FIELD_ID_DELETED: i32 = 6;
pub const FIELD_ID_EPOCH: i32 = 7;
pub const FIELD_ID_POSITION: i32 = 8;
pub const FIELD_ID_COMMITTED_AT: i32 = 9;
pub const FIELD_ID_DELETE_REASON: i32 = 10;
pub const FIELD_ID_DOCUMENT_JSON: i32 = 11;
pub const FIELD_ID_PREVIOUS_JSON: i32 = 12;

/// Starting Iceberg field ID for user-defined projected columns.
pub const FIRST_PROJECTED_FIELD_ID: i32 = 100;

/// Supported Arrow/Iceberg primitive types for promoted analytics columns.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ColumnType {
    /// UTF-8 string (`Iceberg string`).
    Utf8,
    /// Signed 64-bit integer (`Iceberg long`).
    Int64,
    /// 64-bit IEEE-754 float (`Iceberg double`).
    Float64,
    /// Boolean (`Iceberg boolean`).
    Boolean,
    /// UTC timestamp in microseconds (`Iceberg timestamptz`).
    TimestampMicros,
}

impl ColumnType {
    /// Parses a user-facing type name (`string`, `int64`/`long`, `float64`/`double`, `bool`, `timestamp`).
    pub fn parse(raw: &str) -> Result<Self, LakehouseError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "string" | "utf8" | "str" => Ok(Self::Utf8),
            "int64" | "long" | "i64" | "int" => Ok(Self::Int64),
            "float64" | "double" | "f64" => Ok(Self::Float64),
            "bool" | "boolean" => Ok(Self::Boolean),
            "timestamp" | "timestamptz" | "timestamp_micros" => Ok(Self::TimestampMicros),
            other => Err(LakehouseError::InvalidConfig(format!(
                "unsupported column type {other:?}; expected string, int64, float64, bool, or timestamp"
            ))),
        }
    }

    /// Returns the Arrow [`DataType`] for this column type.
    #[must_use]
    pub fn arrow_type(self) -> DataType {
        match self {
            Self::Utf8 => DataType::Utf8,
            Self::Int64 => DataType::Int64,
            Self::Float64 => DataType::Float64,
            Self::Boolean => DataType::Boolean,
            Self::TimestampMicros => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        }
    }

    /// Returns the Apache Iceberg v2 primitive type name.
    #[must_use]
    pub const fn iceberg_type(self) -> &'static str {
        match self {
            Self::Utf8 => "string",
            Self::Int64 => "long",
            Self::Float64 => "double",
            Self::Boolean => "boolean",
            Self::TimestampMicros => "timestamptz",
        }
    }
}

/// Source selector for a projected analytics column.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ColumnSource {
    /// Dotted JSON field path extracted from the document body (e.g. `["pricing", "total_cents"]`).
    JsonPath(Vec<String>),
    /// Zero-based StrataDB tuple key element index (e.g. `@key.0`).
    KeyIndex(usize),
}

/// A promoted typed column extracted from each document or tuple key into Parquet/Iceberg.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnProjection {
    /// Output Parquet / Iceberg column name.
    pub name: String,
    /// Extraction source (JSON path or tuple key index).
    pub source: ColumnSource,
    /// Target Arrow / Iceberg data type.
    pub data_type: ColumnType,
    /// Stable Iceberg `PARQUET:field_id`.
    pub field_id: i32,
}

impl ColumnProjection {
    /// Parses `<name>:<type>:<path>` (e.g. `tenant:string:@key.0` or `total:int64:pricing.total`).
    pub fn parse_spec(spec: &str, field_id: i32) -> Result<Self, LakehouseError> {
        let mut parts = spec.splitn(3, ':');
        let name = parts.next().unwrap_or("").trim();
        let ty = parts.next().unwrap_or("").trim();
        let path = parts.next().unwrap_or("").trim();
        if name.is_empty() || ty.is_empty() || path.is_empty() {
            return Err(LakehouseError::InvalidConfig(format!(
                "invalid column spec {spec:?}; expected <name>:<type>:<json_path|@key.N>"
            )));
        }
        validate_column_name(name)?;
        let data_type = ColumnType::parse(ty)?;
        let source = parse_column_source(path)?;
        Ok(Self {
            name: name.to_owned(),
            source,
            data_type,
            field_id,
        })
    }
}

fn validate_column_name(name: &str) -> Result<(), LakehouseError> {
    let valid = name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && !name.starts_with(|c: char| c.is_ascii_digit());
    if !valid {
        return Err(LakehouseError::InvalidConfig(format!(
            "invalid column name {name:?}; must match [A-Za-z_][A-Za-z0-9_]*"
        )));
    }
    if is_reserved_core_column(name) {
        return Err(LakehouseError::InvalidConfig(format!(
            "projected column {name:?} collides with a built-in StrataDB export column"
        )));
    }
    Ok(())
}

fn is_reserved_core_column(name: &str) -> bool {
    matches!(
        name,
        "strata_key"
            | "strata_namespace"
            | "strata_keyspace"
            | "strata_partition_id"
            | "strata_op"
            | "strata_deleted"
            | "strata_epoch"
            | "strata_position"
            | "strata_committed_at"
            | "strata_delete_reason"
            | "document_json"
            | "previous_json"
    )
}

fn parse_column_source(path: &str) -> Result<ColumnSource, LakehouseError> {
    if let Some(rest) = path.strip_prefix("@key.") {
        let idx = rest.parse::<usize>().map_err(|_| {
            LakehouseError::InvalidConfig(format!(
                "invalid tuple key index {path:?}; expected @key.<non-negative-int>"
            ))
        })?;
        return Ok(ColumnSource::KeyIndex(idx));
    }
    let segments: Vec<String> = path
        .split('.')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    if segments.is_empty() {
        return Err(LakehouseError::InvalidConfig(format!(
            "column JSON path {path:?} must be non-empty"
        )));
    }
    Ok(ColumnSource::JsonPath(segments))
}

/// Complete Arrow + Iceberg v2 schema for exported StrataDB analytics tables.
#[derive(Clone, Debug)]
pub struct ExportSchema {
    projections: Vec<ColumnProjection>,
    arrow_schema: Arc<Schema>,
    last_column_id: i32,
}

impl ExportSchema {
    /// Builds an [`ExportSchema`] with the 12 core columns plus optional typed projections.
    pub fn new(projections: Vec<ColumnProjection>) -> Result<Self, LakehouseError> {
        let mut seen_names = std::collections::BTreeSet::new();
        let mut seen_ids = std::collections::BTreeSet::new();
        let mut max_id = FIELD_ID_PREVIOUS_JSON;
        for col in &projections {
            validate_column_name(&col.name)?;
            if !seen_names.insert(col.name.clone()) {
                return Err(LakehouseError::InvalidConfig(format!(
                    "duplicate projected column name {:?}",
                    col.name
                )));
            }
            if col.field_id <= FIELD_ID_PREVIOUS_JSON || !seen_ids.insert(col.field_id) {
                return Err(LakehouseError::InvalidConfig(format!(
                    "invalid or duplicate projected field_id {} for column {:?}",
                    col.field_id, col.name
                )));
            }
            max_id = max_id.max(col.field_id);
        }

        let mut fields = core_arrow_fields();
        for col in &projections {
            fields.push(field_with_id(
                &col.name,
                col.data_type.arrow_type(),
                true,
                col.field_id,
            ));
        }

        Ok(Self {
            projections,
            arrow_schema: Arc::new(Schema::new(fields)),
            last_column_id: max_id,
        })
    }

    /// Returns the Arrow schema (with `PARQUET:field_id` metadata on every field).
    #[must_use]
    pub fn arrow_schema(&self) -> Arc<Schema> {
        Arc::clone(&self.arrow_schema)
    }

    /// Returns the user-configured projected columns.
    #[must_use]
    pub fn projections(&self) -> &[ColumnProjection] {
        &self.projections
    }

    /// Returns the highest Iceberg column ID in this schema.
    #[must_use]
    pub const fn last_column_id(&self) -> i32 {
        self.last_column_id
    }

    /// Renders the Apache Iceberg v2 JSON schema object (`schema-id = 0`).
    #[must_use]
    pub fn iceberg_schema_json(&self) -> Value {
        self.iceberg_schema_json_with_id(0)
    }

    /// Renders the Apache Iceberg v2 JSON schema object with an explicit `schema-id`.
    #[must_use]
    pub fn iceberg_schema_json_with_id(&self, schema_id: i32) -> Value {
        let mut fields = vec![
            iceberg_field(FIELD_ID_KEY, "strata_key", true, "string"),
            iceberg_field(FIELD_ID_NAMESPACE, "strata_namespace", true, "string"),
            iceberg_field(FIELD_ID_KEYSPACE, "strata_keyspace", true, "string"),
            iceberg_field(FIELD_ID_PARTITION_ID, "strata_partition_id", true, "string"),
            iceberg_field(FIELD_ID_OP, "strata_op", true, "string"),
            iceberg_field(FIELD_ID_DELETED, "strata_deleted", true, "boolean"),
            iceberg_field(FIELD_ID_EPOCH, "strata_epoch", true, "long"),
            iceberg_field(FIELD_ID_POSITION, "strata_position", true, "long"),
            iceberg_field(
                FIELD_ID_COMMITTED_AT,
                "strata_committed_at",
                true,
                "timestamptz",
            ),
            iceberg_field(
                FIELD_ID_DELETE_REASON,
                "strata_delete_reason",
                false,
                "string",
            ),
            iceberg_field(FIELD_ID_DOCUMENT_JSON, "document_json", false, "string"),
            iceberg_field(FIELD_ID_PREVIOUS_JSON, "previous_json", false, "string"),
        ];
        for col in &self.projections {
            fields.push(iceberg_field(
                col.field_id,
                &col.name,
                false,
                col.data_type.iceberg_type(),
            ));
        }
        json!({
            "type": "struct",
            "schema-id": schema_id,
            "fields": fields,
        })
    }
}

fn core_arrow_fields() -> Vec<Field> {
    vec![
        field_with_id("strata_key", DataType::Utf8, false, FIELD_ID_KEY),
        field_with_id(
            "strata_namespace",
            DataType::Utf8,
            false,
            FIELD_ID_NAMESPACE,
        ),
        field_with_id("strata_keyspace", DataType::Utf8, false, FIELD_ID_KEYSPACE),
        field_with_id(
            "strata_partition_id",
            DataType::Utf8,
            false,
            FIELD_ID_PARTITION_ID,
        ),
        field_with_id("strata_op", DataType::Utf8, false, FIELD_ID_OP),
        field_with_id("strata_deleted", DataType::Boolean, false, FIELD_ID_DELETED),
        field_with_id("strata_epoch", DataType::Int64, false, FIELD_ID_EPOCH),
        field_with_id("strata_position", DataType::Int64, false, FIELD_ID_POSITION),
        field_with_id(
            "strata_committed_at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
            FIELD_ID_COMMITTED_AT,
        ),
        field_with_id(
            "strata_delete_reason",
            DataType::Utf8,
            true,
            FIELD_ID_DELETE_REASON,
        ),
        field_with_id(
            "document_json",
            DataType::Utf8,
            true,
            FIELD_ID_DOCUMENT_JSON,
        ),
        field_with_id(
            "previous_json",
            DataType::Utf8,
            true,
            FIELD_ID_PREVIOUS_JSON,
        ),
    ]
}

fn field_with_id(name: &str, data_type: DataType, nullable: bool, field_id: i32) -> Field {
    let mut meta = HashMap::with_capacity(1);
    meta.insert("PARQUET:field_id".to_owned(), field_id.to_string());
    Field::new(name, data_type, nullable).with_metadata(meta)
}

fn iceberg_field(id: i32, name: &str, required: bool, ty: &str) -> Value {
    json!({
        "id": id,
        "name": name,
        "required": required,
        "type": ty,
    })
}
