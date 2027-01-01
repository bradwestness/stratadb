//! Arrow [`RecordBatch`] construction, typed JSON/key projection, Iceberg column statistics,
//! and ZSTD-compressed Apache Parquet serialization.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Float64Builder, Int64Builder, StringBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde_json::Value;
use strata_keys::KeyElement;

use crate::error::LakehouseError;
use crate::record::ExportRecord;
use crate::schema::{
    ColumnProjection, ColumnSource, ColumnType, ExportSchema, FIELD_ID_COMMITTED_AT,
    FIELD_ID_DELETE_REASON, FIELD_ID_DELETED, FIELD_ID_DOCUMENT_JSON, FIELD_ID_EPOCH, FIELD_ID_KEY,
    FIELD_ID_KEYSPACE, FIELD_ID_NAMESPACE, FIELD_ID_OP, FIELD_ID_PARTITION_ID, FIELD_ID_POSITION,
    FIELD_ID_PREVIOUS_JSON,
};
use crate::stats::StatsAccum;

/// Default ZSTD compression level for exported Parquet files (fast, high ratio).
pub const DEFAULT_ZSTD_LEVEL: i32 = 3;

/// Per-file metrics and Iceberg v2 single-value binary column bounds computed during Parquet write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParquetFileStats {
    /// Total rows written to this Parquet file.
    pub record_count: i64,
    /// Exact encoded byte length of the Parquet file.
    pub file_size_bytes: i64,
    /// Iceberg `day(strata_committed_at)` partition integer (days since 1970-01-01).
    pub partition_day: i32,
    /// UTC date string (`YYYY-MM-DD`) for Hive/Iceberg partition directory `dt=YYYY-MM-DD`.
    pub partition_date: String,
    /// Total value count per Iceberg field ID (including nulls).
    pub value_counts: BTreeMap<i32, i64>,
    /// Null value count per Iceberg field ID.
    pub null_value_counts: BTreeMap<i32, i64>,
    /// Compressed column chunk sizes per Iceberg field ID (populated from Parquet metadata).
    pub column_sizes: BTreeMap<i32, i64>,
    /// Iceberg Spec Appendix D single-value binary lower bounds per field ID.
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    /// Iceberg Spec Appendix D single-value binary upper bounds per field ID.
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
}

/// Encodes `records` into a ZSTD-compressed Apache Parquet byte buffer with Iceberg field IDs
/// and column statistics.
pub fn write_parquet_file(
    schema: &ExportSchema,
    records: &[ExportRecord],
    partition_day: i32,
    partition_date: String,
    zstd_level: i32,
) -> Result<(Bytes, ParquetFileStats), LakehouseError> {
    if records.is_empty() {
        return Err(LakehouseError::InvalidConfig(
            "cannot write an empty Parquet file".into(),
        ));
    }

    let mut stats = StatsAccum::default();
    let parsed_docs: Vec<Option<Value>> = if schema.projections().is_empty() {
        Vec::new()
    } else {
        records
            .iter()
            .map(|r| {
                r.document_json
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<Value>(s).ok())
            })
            .collect()
    };

    let mut columns = build_core_columns(records, &mut stats);
    for proj in schema.projections() {
        columns.push(build_projected_column(
            records,
            &parsed_docs,
            proj,
            &mut stats,
        ));
    }

    let arrow_schema = schema.arrow_schema();
    let batch = RecordBatch::try_new(Arc::clone(&arrow_schema), columns)
        .map_err(|e| LakehouseError::Parquet(format!("build Arrow RecordBatch: {e}")))?;

    let level = ZstdLevel::try_new(zstd_level).map_err(|e| {
        LakehouseError::InvalidConfig(format!("invalid zstd level {zstd_level}: {e}"))
    })?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(level))
        .build();

    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, arrow_schema, Some(props))
        .map_err(|e| LakehouseError::Parquet(format!("create Parquet ArrowWriter: {e}")))?;
    writer
        .write(&batch)
        .map_err(|e| LakehouseError::Parquet(format!("write Parquet batch: {e}")))?;
    let file_meta = writer
        .close()
        .map_err(|e| LakehouseError::Parquet(format!("close Parquet writer: {e}")))?;

    let column_sizes = extract_column_sizes(&file_meta, schema);
    let record_count = i64::try_from(records.len()).unwrap_or(i64::MAX);
    let file_size_bytes = i64::try_from(out.len()).unwrap_or(i64::MAX);
    Ok((
        Bytes::from(out),
        ParquetFileStats {
            record_count,
            file_size_bytes,
            partition_day,
            partition_date,
            value_counts: stats.value_counts,
            null_value_counts: stats.null_value_counts,
            column_sizes,
            lower_bounds: stats.lower_bounds,
            upper_bounds: stats.upper_bounds,
        },
    ))
}

fn extract_column_sizes(
    meta: &parquet::file::metadata::ParquetMetaData,
    schema: &ExportSchema,
) -> BTreeMap<i32, i64> {
    let mut field_ids = vec![
        FIELD_ID_KEY,
        FIELD_ID_NAMESPACE,
        FIELD_ID_KEYSPACE,
        FIELD_ID_PARTITION_ID,
        FIELD_ID_OP,
        FIELD_ID_DELETED,
        FIELD_ID_EPOCH,
        FIELD_ID_POSITION,
        FIELD_ID_COMMITTED_AT,
        FIELD_ID_DELETE_REASON,
        FIELD_ID_DOCUMENT_JSON,
        FIELD_ID_PREVIOUS_JSON,
    ];
    for p in schema.projections() {
        field_ids.push(p.field_id);
    }
    let mut sizes = BTreeMap::new();
    for rg in meta.row_groups() {
        for (idx, col) in rg.columns().iter().enumerate() {
            if let Some(&fid) = field_ids.get(idx) {
                *sizes.entry(fid).or_insert(0) += col.compressed_size();
            }
        }
    }
    sizes
}

fn build_core_columns(records: &[ExportRecord], stats: &mut StatsAccum) -> Vec<ArrayRef> {
    let n = records.len();
    let mut key = StringBuilder::with_capacity(n, n * 24);
    let mut ns = StringBuilder::with_capacity(n, n * 12);
    let mut ks = StringBuilder::with_capacity(n, n * 12);
    let mut pid = StringBuilder::with_capacity(n, n * 8);
    let mut op = StringBuilder::with_capacity(n, n * 8);
    let mut deleted = BooleanBuilder::with_capacity(n);
    let mut epoch = Int64Builder::with_capacity(n);
    let mut position = Int64Builder::with_capacity(n);
    let mut committed_at = TimestampMicrosecondBuilder::with_capacity(n).with_timezone("UTC");
    let mut del_reason = StringBuilder::with_capacity(n, n * 8);
    let mut doc_json = StringBuilder::with_capacity(n, n * 64);
    let mut prev_json = StringBuilder::with_capacity(n, n * 16);

    for r in records {
        key.append_value(&r.key_json);
        stats.record_str(FIELD_ID_KEY, &r.key_json);

        ns.append_value(&r.namespace);
        stats.record_str(FIELD_ID_NAMESPACE, &r.namespace);

        ks.append_value(&r.keyspace);
        stats.record_str(FIELD_ID_KEYSPACE, &r.keyspace);

        pid.append_value(&r.partition_id);
        stats.record_str(FIELD_ID_PARTITION_ID, &r.partition_id);

        let op_str = r.op.as_str();
        op.append_value(op_str);
        stats.record_str(FIELD_ID_OP, op_str);

        let is_del = r.op == crate::record::ExportOp::Delete;
        deleted.append_value(is_del);
        stats.record_bool(FIELD_ID_DELETED, is_del);

        epoch.append_value(r.epoch);
        stats.record_i64(FIELD_ID_EPOCH, r.epoch);

        position.append_value(r.position);
        stats.record_i64(FIELD_ID_POSITION, r.position);

        committed_at.append_value(r.committed_at_micros);
        stats.record_i64(FIELD_ID_COMMITTED_AT, r.committed_at_micros);

        append_opt_str(
            &mut del_reason,
            r.delete_reason.as_deref(),
            FIELD_ID_DELETE_REASON,
            stats,
        );
        append_opt_str(
            &mut doc_json,
            r.document_json.as_deref(),
            FIELD_ID_DOCUMENT_JSON,
            stats,
        );
        append_opt_str(
            &mut prev_json,
            r.previous_json.as_deref(),
            FIELD_ID_PREVIOUS_JSON,
            stats,
        );
    }

    vec![
        Arc::new(key.finish()),
        Arc::new(ns.finish()),
        Arc::new(ks.finish()),
        Arc::new(pid.finish()),
        Arc::new(op.finish()),
        Arc::new(deleted.finish()),
        Arc::new(epoch.finish()),
        Arc::new(position.finish()),
        Arc::new(committed_at.finish()),
        Arc::new(del_reason.finish()),
        Arc::new(doc_json.finish()),
        Arc::new(prev_json.finish()),
    ]
}

fn append_opt_str(
    builder: &mut StringBuilder,
    val: Option<&str>,
    field_id: i32,
    stats: &mut StatsAccum,
) {
    if let Some(s) = val {
        builder.append_value(s);
        stats.record_str(field_id, s);
    } else {
        builder.append_null();
        stats.record_null(field_id);
    }
}

fn build_projected_column(
    records: &[ExportRecord],
    parsed_docs: &[Option<Value>],
    proj: &ColumnProjection,
    stats: &mut StatsAccum,
) -> ArrayRef {
    match proj.data_type {
        ColumnType::Utf8 => build_proj_str(records, parsed_docs, proj, stats),
        ColumnType::Int64 => build_proj_i64(records, parsed_docs, proj, stats),
        ColumnType::Float64 => build_proj_f64(records, parsed_docs, proj, stats),
        ColumnType::Boolean => build_proj_bool(records, parsed_docs, proj, stats),
        ColumnType::TimestampMicros => build_proj_ts(records, parsed_docs, proj, stats),
    }
}

fn extract_raw_value<'a>(
    rec: &'a ExportRecord,
    doc: Option<&'a Value>,
    source: &ColumnSource,
) -> Option<Extracted<'a>> {
    match source {
        ColumnSource::KeyIndex(idx) => rec.key.get(*idx).map(Extracted::Key),
        ColumnSource::JsonPath(segments) => {
            let mut cur = doc?;
            for seg in segments {
                cur = cur.get(seg.as_str())?;
            }
            Some(Extracted::Json(cur))
        }
    }
}

#[derive(Clone, Copy)]
enum Extracted<'a> {
    Key(&'a KeyElement),
    Json(&'a Value),
}

fn build_proj_str(
    records: &[ExportRecord],
    parsed_docs: &[Option<Value>],
    proj: &ColumnProjection,
    stats: &mut StatsAccum,
) -> ArrayRef {
    let mut b = StringBuilder::with_capacity(records.len(), records.len() * 16);
    for (rec, doc) in records.iter().zip(parsed_docs.iter()) {
        let val = extract_raw_value(rec, doc.as_ref(), &proj.source).and_then(extracted_as_string);
        append_opt_str(&mut b, val.as_deref(), proj.field_id, stats);
    }
    Arc::new(b.finish())
}

fn build_proj_i64(
    records: &[ExportRecord],
    parsed_docs: &[Option<Value>],
    proj: &ColumnProjection,
    stats: &mut StatsAccum,
) -> ArrayRef {
    let mut b = Int64Builder::with_capacity(records.len());
    for (rec, doc) in records.iter().zip(parsed_docs.iter()) {
        let val = extract_raw_value(rec, doc.as_ref(), &proj.source).and_then(extracted_as_i64);
        if let Some(n) = val {
            b.append_value(n);
            stats.record_i64(proj.field_id, n);
        } else {
            b.append_null();
            stats.record_null(proj.field_id);
        }
    }
    Arc::new(b.finish())
}

fn build_proj_f64(
    records: &[ExportRecord],
    parsed_docs: &[Option<Value>],
    proj: &ColumnProjection,
    stats: &mut StatsAccum,
) -> ArrayRef {
    let mut b = Float64Builder::with_capacity(records.len());
    for (rec, doc) in records.iter().zip(parsed_docs.iter()) {
        let val = extract_raw_value(rec, doc.as_ref(), &proj.source).and_then(extracted_as_f64);
        if let Some(f) = val {
            b.append_value(f);
            stats.record_f64(proj.field_id, f);
        } else {
            b.append_null();
            stats.record_null(proj.field_id);
        }
    }
    Arc::new(b.finish())
}

fn build_proj_bool(
    records: &[ExportRecord],
    parsed_docs: &[Option<Value>],
    proj: &ColumnProjection,
    stats: &mut StatsAccum,
) -> ArrayRef {
    let mut b = BooleanBuilder::with_capacity(records.len());
    for (rec, doc) in records.iter().zip(parsed_docs.iter()) {
        let val = extract_raw_value(rec, doc.as_ref(), &proj.source).and_then(extracted_as_bool);
        if let Some(v) = val {
            b.append_value(v);
            stats.record_bool(proj.field_id, v);
        } else {
            b.append_null();
            stats.record_null(proj.field_id);
        }
    }
    Arc::new(b.finish())
}

fn build_proj_ts(
    records: &[ExportRecord],
    parsed_docs: &[Option<Value>],
    proj: &ColumnProjection,
    stats: &mut StatsAccum,
) -> ArrayRef {
    let mut b = TimestampMicrosecondBuilder::with_capacity(records.len()).with_timezone("UTC");
    for (rec, doc) in records.iter().zip(parsed_docs.iter()) {
        let val = extract_raw_value(rec, doc.as_ref(), &proj.source).and_then(extracted_as_i64);
        if let Some(ts) = val {
            b.append_value(ts);
            stats.record_i64(proj.field_id, ts);
        } else {
            b.append_null();
            stats.record_null(proj.field_id);
        }
    }
    Arc::new(b.finish())
}

fn extracted_as_string(v: Extracted<'_>) -> Option<String> {
    match v {
        Extracted::Key(KeyElement::String(s)) | Extracted::Json(Value::String(s)) => {
            Some(s.clone())
        }
        Extracted::Key(KeyElement::Int64(n) | KeyElement::Timestamp(n)) => Some(n.to_string()),
        Extracted::Key(KeyElement::Uint64(u)) => Some(u.to_string()),
        Extracted::Key(KeyElement::Bool(b)) | Extracted::Json(Value::Bool(b)) => {
            Some(b.to_string())
        }
        Extracted::Key(KeyElement::Uuid(u)) => Some(u.to_string()),
        Extracted::Json(Value::Number(n)) => Some(n.to_string()),
        _ => None,
    }
}

fn extracted_as_i64(v: Extracted<'_>) -> Option<i64> {
    match v {
        Extracted::Key(KeyElement::Int64(n) | KeyElement::Timestamp(n)) => Some(*n),
        Extracted::Key(KeyElement::Uint64(u)) => i64::try_from(*u).ok(),
        Extracted::Json(Value::Number(n)) => n.as_i64(),
        Extracted::Json(Value::String(s)) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

#[allow(clippy::cast_precision_loss)]
fn extracted_as_f64(v: Extracted<'_>) -> Option<f64> {
    match v {
        Extracted::Key(KeyElement::Float64(f)) => Some(*f),
        Extracted::Key(KeyElement::Int64(n) | KeyElement::Timestamp(n)) => Some(*n as f64),
        Extracted::Key(KeyElement::Uint64(u)) => Some(*u as f64),
        Extracted::Json(Value::Number(n)) => n.as_f64(),
        Extracted::Json(Value::String(s)) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

fn extracted_as_bool(v: Extracted<'_>) -> Option<bool> {
    match v {
        Extracted::Key(KeyElement::Bool(b)) | Extracted::Json(Value::Bool(b)) => Some(*b),
        _ => None,
    }
}
