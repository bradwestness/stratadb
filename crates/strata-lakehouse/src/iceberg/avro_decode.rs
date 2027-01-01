//! Avro manifest-list record decoding helpers for [`super`].

use std::collections::BTreeMap;

use apache_avro::types::Value as AvroValue;

use crate::error::LakehouseError;

use super::ManifestListEntry;

pub(super) fn parse_manifest_list_record(
    fields: &[(String, AvroValue)],
) -> Result<ManifestListEntry, LakehouseError> {
    let map: BTreeMap<&str, &AvroValue> = fields.iter().map(|(k, v)| (k.as_str(), v)).collect();
    let (min_day, max_day) = parse_day_summary(map.get("partitions").copied());
    Ok(ManifestListEntry {
        manifest_path: avro_str(&map, "manifest_path")?,
        manifest_length: avro_i64(&map, "manifest_length")?,
        partition_spec_id: avro_i32(&map, "partition_spec_id")?,
        content: avro_i32(&map, "content")?,
        sequence_number: avro_i64(&map, "sequence_number")?,
        min_sequence_number: avro_i64(&map, "min_sequence_number")?,
        added_snapshot_id: avro_i64(&map, "added_snapshot_id")?,
        added_files_count: avro_i32(&map, "added_files_count")?,
        existing_files_count: avro_i32(&map, "existing_files_count")?,
        deleted_files_count: avro_i32(&map, "deleted_files_count")?,
        added_rows_count: avro_i64(&map, "added_rows_count")?,
        existing_rows_count: avro_i64(&map, "existing_rows_count")?,
        deleted_rows_count: avro_i64(&map, "deleted_rows_count")?,
        min_partition_day: min_day,
        max_partition_day: max_day,
    })
}

fn avro_str(map: &BTreeMap<&str, &AvroValue>, key: &str) -> Result<String, LakehouseError> {
    match map.get(key) {
        Some(AvroValue::String(s)) => Ok(s.clone()),
        _ => Err(LakehouseError::Avro(format!("missing string field {key}"))),
    }
}

fn avro_i32(map: &BTreeMap<&str, &AvroValue>, key: &str) -> Result<i32, LakehouseError> {
    match map.get(key) {
        Some(AvroValue::Int(v)) => Ok(*v),
        _ => Err(LakehouseError::Avro(format!("missing int field {key}"))),
    }
}

fn avro_i64(map: &BTreeMap<&str, &AvroValue>, key: &str) -> Result<i64, LakehouseError> {
    match map.get(key) {
        Some(AvroValue::Long(v)) => Ok(*v),
        _ => Err(LakehouseError::Avro(format!("missing long field {key}"))),
    }
}

fn parse_day_summary(val: Option<&AvroValue>) -> (Option<i32>, Option<i32>) {
    let Some(AvroValue::Union(_, inner)) = val else {
        return (None, None);
    };
    let AvroValue::Array(items) = inner.as_ref() else {
        return (None, None);
    };
    let Some(AvroValue::Record(fields)) = items.first() else {
        return (None, None);
    };
    let mut lo = None;
    let mut hi = None;
    for (k, v) in fields {
        if let AvroValue::Union(_, b) = v
            && let AvroValue::Bytes(raw) = b.as_ref()
            && let Ok(arr) = <[u8; 4]>::try_from(raw.as_slice())
        {
            let day = i32::from_le_bytes(arr);
            if k == "lower_bound" {
                lo = Some(day);
            } else if k == "upper_bound" {
                hi = Some(day);
            }
        }
    }
    (lo, hi)
}
