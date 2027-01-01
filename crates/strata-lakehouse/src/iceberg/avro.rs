//! Pure-Rust Apache Iceberg v2 Avro OCF encoders/decoders for Manifest (`-m0.avro`)
//! and Manifest List (`snap-*.avro`) files.

#[path = "avro_decode.rs"]
mod decode;

use std::collections::BTreeMap;

use apache_avro::types::Value as AvroValue;
use apache_avro::{Codec, DeflateSettings, Reader, Schema as AvroSchema, Writer};
use bytes::Bytes;
use serde_json::Value as JsonValue;

use crate::error::LakehouseError;
use crate::iceberg::metadata::TableMetadata;
use crate::parquet_writer::ParquetFileStats;

use self::decode::parse_manifest_list_record;

/// Metadata for one Parquet data file included in an Iceberg v2 Avro manifest.
#[derive(Clone, Debug)]
pub struct ManifestDataFile {
    /// Full URI/location of the Parquet file (matching `TableMetadata.location` prefix).
    pub file_path: String,
    /// Per-file metrics and Iceberg binary column bounds.
    pub stats: ParquetFileStats,
}

/// One manifest-file entry written into (or carried forward from) an Iceberg v2 manifest list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestListEntry {
    pub manifest_path: String,
    pub manifest_length: i64,
    pub partition_spec_id: i32,
    pub content: i32,
    pub sequence_number: i64,
    pub min_sequence_number: i64,
    pub added_snapshot_id: i64,
    pub added_files_count: i32,
    pub existing_files_count: i32,
    pub deleted_files_count: i32,
    pub added_rows_count: i64,
    pub existing_rows_count: i64,
    pub deleted_rows_count: i64,
    /// Optional min/max `day` partition values across files in this manifest (for partition pruning).
    pub min_partition_day: Option<i32>,
    pub max_partition_day: Option<i32>,
}

const MANIFEST_ENTRY_AVRO_SCHEMA: &str = r#"{
  "type": "record",
  "name": "manifest_entry",
  "fields": [
    {"name": "status", "type": "int", "field-id": 0},
    {"name": "snapshot_id", "type": ["null", "long"], "default": null, "field-id": 1},
    {"name": "sequence_number", "type": ["null", "long"], "default": null, "field-id": 3},
    {"name": "file_sequence_number", "type": ["null", "long"], "default": null, "field-id": 4},
    {
      "name": "data_file",
      "field-id": 2,
      "type": {
        "type": "record",
        "name": "r2",
        "fields": [
          {"name": "content", "type": "int", "field-id": 134},
          {"name": "file_path", "type": "string", "field-id": 100},
          {"name": "file_format", "type": "string", "field-id": 101},
          {
            "name": "partition",
            "field-id": 102,
            "type": {
              "type": "record",
              "name": "r102",
              "fields": [
                {"name": "strata_committed_at_day", "type": ["null", "int"], "default": null, "field-id": 1000}
              ]
            }
          },
          {"name": "record_count", "type": "long", "field-id": 103},
          {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
          {
            "name": "column_sizes",
            "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k117_v118", "fields": [{"name": "key", "type": "int", "field-id": 117}, {"name": "value", "type": "long", "field-id": 118}]}}],
            "default": null,
            "field-id": 108
          },
          {
            "name": "value_counts",
            "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k119_v120", "fields": [{"name": "key", "type": "int", "field-id": 119}, {"name": "value", "type": "long", "field-id": 120}]}}],
            "default": null,
            "field-id": 109
          },
          {
            "name": "null_value_counts",
            "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k121_v122", "fields": [{"name": "key", "type": "int", "field-id": 121}, {"name": "value", "type": "long", "field-id": 122}]}}],
            "default": null,
            "field-id": 110
          },
          {
            "name": "lower_bounds",
            "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k126_v127", "fields": [{"name": "key", "type": "int", "field-id": 126}, {"name": "value", "type": "bytes", "field-id": 127}]}}],
            "default": null,
            "field-id": 125
          },
          {
            "name": "upper_bounds",
            "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k129_v130", "fields": [{"name": "key", "type": "int", "field-id": 129}, {"name": "value", "type": "bytes", "field-id": 130}]}}],
            "default": null,
            "field-id": 128
          }
        ]
      }
    }
  ]
}"#;

const MANIFEST_LIST_AVRO_SCHEMA: &str = r#"{
  "type": "record",
  "name": "manifest_file",
  "fields": [
    {"name": "manifest_path", "type": "string", "field-id": 500},
    {"name": "manifest_length", "type": "long", "field-id": 501},
    {"name": "partition_spec_id", "type": "int", "field-id": 502},
    {"name": "content", "type": "int", "field-id": 517},
    {"name": "sequence_number", "type": "long", "field-id": 515},
    {"name": "min_sequence_number", "type": "long", "field-id": 516},
    {"name": "added_snapshot_id", "type": "long", "field-id": 503},
    {"name": "added_files_count", "type": "int", "field-id": 504},
    {"name": "existing_files_count", "type": "int", "field-id": 505},
    {"name": "deleted_files_count", "type": "int", "field-id": 506},
    {"name": "added_rows_count", "type": "long", "field-id": 512},
    {"name": "existing_rows_count", "type": "long", "field-id": 513},
    {"name": "deleted_rows_count", "type": "long", "field-id": 514},
    {
      "name": "partitions",
      "field-id": 507,
      "type": [
        "null",
        {
          "type": "array",
          "element-id": 508,
          "items": {
            "type": "record",
            "name": "r508",
            "fields": [
              {"name": "contains_null", "type": "boolean", "field-id": 509},
              {"name": "contains_nan", "type": ["null", "boolean"], "default": null, "field-id": 518},
              {"name": "lower_bound", "type": ["null", "bytes"], "default": null, "field-id": 510},
              {"name": "upper_bound", "type": ["null", "bytes"], "default": null, "field-id": 511}
            ]
          }
        }
      ],
      "default": null
    }
  ]
}"#;

/// Encodes an Iceberg v2 Avro manifest file for newly added Parquet data files.
pub fn encode_manifest(
    schema_json: &JsonValue,
    schema_id: i32,
    snapshot_id: i64,
    sequence_number: i64,
    files: &[ManifestDataFile],
) -> Result<Bytes, LakehouseError> {
    let avro_schema = AvroSchema::parse_str(MANIFEST_ENTRY_AVRO_SCHEMA)
        .map_err(|e| LakehouseError::Avro(format!("parse manifest schema: {e}")))?;
    let mut writer = Writer::with_codec(
        &avro_schema,
        Vec::new(),
        Codec::Deflate(DeflateSettings::default()),
    )
    .map_err(|e| LakehouseError::Avro(format!("init manifest writer: {e}")))?;

    add_meta(&mut writer, "schema", &serde_json::to_string(schema_json)?)?;
    add_meta(&mut writer, "schema-id", &schema_id.to_string())?;
    add_meta(
        &mut writer,
        "partition-spec",
        &serde_json::to_string(&TableMetadata::day_partition_fields_json())?,
    )?;
    add_meta(&mut writer, "partition-spec-id", "0")?;
    add_meta(&mut writer, "format-version", "2")?;
    add_meta(&mut writer, "content", "data")?;

    for file in files {
        let entry = build_manifest_entry_value(snapshot_id, sequence_number, file);
        writer
            .append_value(entry)
            .map_err(|e| LakehouseError::Avro(format!("append manifest entry: {e}")))?;
    }

    let bytes = writer
        .into_inner()
        .map_err(|e| LakehouseError::Avro(format!("finalize manifest avro: {e}")))?;
    Ok(Bytes::from(bytes))
}

/// Encodes an Iceberg v2 Avro manifest list (`snap-*.avro`) referencing all active manifests.
pub fn encode_manifest_list(
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    sequence_number: i64,
    entries: &[ManifestListEntry],
) -> Result<Bytes, LakehouseError> {
    let avro_schema = AvroSchema::parse_str(MANIFEST_LIST_AVRO_SCHEMA)
        .map_err(|e| LakehouseError::Avro(format!("parse manifest-list schema: {e}")))?;
    let mut writer = Writer::with_codec(
        &avro_schema,
        Vec::new(),
        Codec::Deflate(DeflateSettings::default()),
    )
    .map_err(|e| LakehouseError::Avro(format!("init manifest-list writer: {e}")))?;

    add_meta(&mut writer, "snapshot-id", &snapshot_id.to_string())?;
    if let Some(parent) = parent_snapshot_id {
        add_meta(&mut writer, "parent-snapshot-id", &parent.to_string())?;
    }
    add_meta(&mut writer, "sequence-number", &sequence_number.to_string())?;
    add_meta(&mut writer, "format-version", "2")?;

    for entry in entries {
        writer
            .append_value(build_manifest_list_value(entry))
            .map_err(|e| LakehouseError::Avro(format!("append manifest-list entry: {e}")))?;
    }

    let bytes = writer
        .into_inner()
        .map_err(|e| LakehouseError::Avro(format!("finalize manifest-list avro: {e}")))?;
    Ok(Bytes::from(bytes))
}

/// Maximum accepted compressed Avro manifest-list file size (`16 MiB`).
pub const MAX_MANIFEST_LIST_AVRO_BYTES: usize = 16 * 1024 * 1024;
/// Maximum number of manifest-list rows decoded from a single Avro manifest list.
const MAX_MANIFEST_LIST_ENTRIES: usize = 16_384;
/// Maximum cumulative decoded string/metadata bytes across a manifest list (`32 MiB`).
const MAX_MANIFEST_LIST_DECODED_BYTES: usize = 32 * 1024 * 1024;

/// Decodes existing [`ManifestListEntry`] records from a prior Iceberg v2 manifest list file.
pub fn decode_manifest_list(bytes: &[u8]) -> Result<Vec<ManifestListEntry>, LakehouseError> {
    if bytes.len() > MAX_MANIFEST_LIST_AVRO_BYTES {
        return Err(LakehouseError::Avro(format!(
            "manifest-list avro exceeds {MAX_MANIFEST_LIST_AVRO_BYTES} bytes"
        )));
    }
    let reader = Reader::new(bytes)
        .map_err(|e| LakehouseError::Avro(format!("read manifest-list avro: {e}")))?;
    let mut out = Vec::new();
    let mut decoded_bytes: usize = 0;
    for item in reader {
        if out.len() >= MAX_MANIFEST_LIST_ENTRIES {
            return Err(LakehouseError::Avro(format!(
                "manifest-list exceeds {MAX_MANIFEST_LIST_ENTRIES} entries"
            )));
        }
        let val =
            item.map_err(|e| LakehouseError::Avro(format!("decode manifest-list row: {e}")))?;
        let AvroValue::Record(fields) = val else {
            return Err(LakehouseError::Avro(
                "manifest-list entry is not a record".into(),
            ));
        };
        let entry = parse_manifest_list_record(&fields)?;
        decoded_bytes = decoded_bytes.saturating_add(entry.manifest_path.len() + 128);
        if decoded_bytes > MAX_MANIFEST_LIST_DECODED_BYTES {
            return Err(LakehouseError::Avro(format!(
                "decoded manifest-list exceeds {MAX_MANIFEST_LIST_DECODED_BYTES} bytes"
            )));
        }
        out.push(entry);
    }
    Ok(out)
}

fn add_meta(writer: &mut Writer<'_, Vec<u8>>, k: &str, v: &str) -> Result<(), LakehouseError> {
    writer
        .add_user_metadata(k.to_owned(), v.as_bytes())
        .map_err(|e| LakehouseError::Avro(format!("set avro metadata {k}: {e}")))
}

fn build_manifest_entry_value(
    snapshot_id: i64,
    sequence_number: i64,
    file: &ManifestDataFile,
) -> AvroValue {
    let partition = AvroValue::Record(vec![(
        "strata_committed_at_day".to_owned(),
        AvroValue::Union(1, Box::new(AvroValue::Int(file.stats.partition_day))),
    )]);
    let data_file = AvroValue::Record(vec![
        ("content".to_owned(), AvroValue::Int(0)),
        (
            "file_path".to_owned(),
            AvroValue::String(file.file_path.clone()),
        ),
        (
            "file_format".to_owned(),
            AvroValue::String("PARQUET".to_owned()),
        ),
        ("partition".to_owned(), partition),
        (
            "record_count".to_owned(),
            AvroValue::Long(file.stats.record_count),
        ),
        (
            "file_size_in_bytes".to_owned(),
            AvroValue::Long(file.stats.file_size_bytes),
        ),
        (
            "column_sizes".to_owned(),
            opt_int_long_map(&file.stats.column_sizes),
        ),
        (
            "value_counts".to_owned(),
            opt_int_long_map(&file.stats.value_counts),
        ),
        (
            "null_value_counts".to_owned(),
            opt_int_long_map(&file.stats.null_value_counts),
        ),
        (
            "lower_bounds".to_owned(),
            opt_int_bytes_map(&file.stats.lower_bounds),
        ),
        (
            "upper_bounds".to_owned(),
            opt_int_bytes_map(&file.stats.upper_bounds),
        ),
    ]);

    AvroValue::Record(vec![
        ("status".to_owned(), AvroValue::Int(1)), // 1 = ADDED
        (
            "snapshot_id".to_owned(),
            AvroValue::Union(1, Box::new(AvroValue::Long(snapshot_id))),
        ),
        (
            "sequence_number".to_owned(),
            AvroValue::Union(1, Box::new(AvroValue::Long(sequence_number))),
        ),
        (
            "file_sequence_number".to_owned(),
            AvroValue::Union(1, Box::new(AvroValue::Long(sequence_number))),
        ),
        ("data_file".to_owned(), data_file),
    ])
}

fn opt_int_long_map(map: &BTreeMap<i32, i64>) -> AvroValue {
    if map.is_empty() {
        return AvroValue::Union(0, Box::new(AvroValue::Null));
    }
    let items: Vec<AvroValue> = map
        .iter()
        .map(|(&k, &v)| {
            AvroValue::Record(vec![
                ("key".to_owned(), AvroValue::Int(k)),
                ("value".to_owned(), AvroValue::Long(v)),
            ])
        })
        .collect();
    AvroValue::Union(1, Box::new(AvroValue::Array(items)))
}

fn opt_int_bytes_map(map: &BTreeMap<i32, Vec<u8>>) -> AvroValue {
    if map.is_empty() {
        return AvroValue::Union(0, Box::new(AvroValue::Null));
    }
    let items: Vec<AvroValue> = map
        .iter()
        .map(|(&k, v)| {
            AvroValue::Record(vec![
                ("key".to_owned(), AvroValue::Int(k)),
                ("value".to_owned(), AvroValue::Bytes(v.clone())),
            ])
        })
        .collect();
    AvroValue::Union(1, Box::new(AvroValue::Array(items)))
}

fn build_manifest_list_value(entry: &ManifestListEntry) -> AvroValue {
    let partitions = match (entry.min_partition_day, entry.max_partition_day) {
        (Some(lo), Some(hi)) => {
            let summary = AvroValue::Record(vec![
                ("contains_null".to_owned(), AvroValue::Boolean(false)),
                (
                    "contains_nan".to_owned(),
                    AvroValue::Union(1, Box::new(AvroValue::Boolean(false))),
                ),
                (
                    "lower_bound".to_owned(),
                    AvroValue::Union(1, Box::new(AvroValue::Bytes(lo.to_le_bytes().to_vec()))),
                ),
                (
                    "upper_bound".to_owned(),
                    AvroValue::Union(1, Box::new(AvroValue::Bytes(hi.to_le_bytes().to_vec()))),
                ),
            ]);
            AvroValue::Union(1, Box::new(AvroValue::Array(vec![summary])))
        }
        _ => AvroValue::Union(0, Box::new(AvroValue::Null)),
    };

    AvroValue::Record(vec![
        (
            "manifest_path".to_owned(),
            AvroValue::String(entry.manifest_path.clone()),
        ),
        (
            "manifest_length".to_owned(),
            AvroValue::Long(entry.manifest_length),
        ),
        (
            "partition_spec_id".to_owned(),
            AvroValue::Int(entry.partition_spec_id),
        ),
        ("content".to_owned(), AvroValue::Int(entry.content)),
        (
            "sequence_number".to_owned(),
            AvroValue::Long(entry.sequence_number),
        ),
        (
            "min_sequence_number".to_owned(),
            AvroValue::Long(entry.min_sequence_number),
        ),
        (
            "added_snapshot_id".to_owned(),
            AvroValue::Long(entry.added_snapshot_id),
        ),
        (
            "added_files_count".to_owned(),
            AvroValue::Int(entry.added_files_count),
        ),
        (
            "existing_files_count".to_owned(),
            AvroValue::Int(entry.existing_files_count),
        ),
        (
            "deleted_files_count".to_owned(),
            AvroValue::Int(entry.deleted_files_count),
        ),
        (
            "added_rows_count".to_owned(),
            AvroValue::Long(entry.added_rows_count),
        ),
        (
            "existing_rows_count".to_owned(),
            AvroValue::Long(entry.existing_rows_count),
        ),
        (
            "deleted_rows_count".to_owned(),
            AvroValue::Long(entry.deleted_rows_count),
        ),
        ("partitions".to_owned(), partitions),
    ])
}
