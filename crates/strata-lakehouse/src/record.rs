//! Normalized document and change-feed records for lakehouse export.

use chrono::DateTime;
use serde_json::{Value, json};
use strata_keys::KeyElement;
use stratadb_client::{ClientDeleteReason, Document, FeedChangeEvent};

/// Microseconds in one UTC calendar day (`86_400 * 1_000_000`).
pub const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Operation kind recorded in every exported Parquet/Iceberg row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExportOp {
    /// Initial baseline document emitted during `Snapshot`.
    Snapshot,
    /// Live insert or update emitted during `Subscribe`.
    Upsert,
    /// Tombstone delete emitted during `Subscribe`.
    Delete,
}

impl ExportOp {
    /// Canonical lowercase string representation written to `strata_op`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Snapshot => "snapshot",
            Self::Upsert => "upsert",
            Self::Delete => "delete",
        }
    }
}

/// One normalized row ready for Arrow/Parquet serialization.
#[derive(Clone, Debug, PartialEq)]
pub struct ExportRecord {
    /// Raw tuple key elements (used for `@key.N` typed projections).
    pub key: Vec<KeyElement>,
    /// Canonical JSON array representation of `key` (written to `strata_key`).
    pub key_json: String,
    /// Source StrataDB namespace.
    pub namespace: String,
    /// Source StrataDB keyspace.
    pub keyspace: String,
    /// Source StrataDB partition ID.
    pub partition_id: String,
    /// Row operation kind (`snapshot`, `upsert`, or `delete`).
    pub op: ExportOp,
    /// Source partition epoch (clamped to `i64` for Iceberg `long`).
    pub epoch: i64,
    /// Source log position (clamped to `i64` for Iceberg `long`).
    pub position: i64,
    /// Commit or last-update timestamp in UTC microseconds since Unix epoch.
    pub committed_at_micros: i64,
    /// Delete reason when `op == ExportOp::Delete`.
    pub delete_reason: Option<String>,
    /// Document JSON payload (`after` for snapshot/upsert, `None` for delete).
    pub document_json: Option<String>,
    /// Previous document JSON payload (`before` on update/delete when available).
    pub previous_json: Option<String>,
}

impl ExportRecord {
    /// Converts a snapshot [`Document`] into an [`ExportRecord`].
    #[must_use]
    pub fn from_snapshot_document(
        namespace: &str,
        keyspace: &str,
        partition_id: &str,
        doc: &Document,
    ) -> Self {
        let key_json = key_elements_to_json(&doc.key);
        let doc_json = String::from_utf8_lossy(&doc.json).into_owned();
        Self {
            key: doc.key.clone(),
            key_json,
            namespace: namespace.to_owned(),
            keyspace: keyspace.to_owned(),
            partition_id: partition_id.to_owned(),
            op: ExportOp::Snapshot,
            epoch: u64_to_i64(doc.version.epoch),
            position: u64_to_i64(doc.version.position),
            committed_at_micros: doc.updated_at_micros,
            delete_reason: None,
            document_json: Some(doc_json),
            previous_json: None,
        }
    }

    /// Converts a live [`FeedChangeEvent`] into an [`ExportRecord`].
    #[must_use]
    pub fn from_feed_change(
        namespace: &str,
        keyspace: &str,
        change: &FeedChangeEvent,
        include_previous: bool,
    ) -> Self {
        let key_json = key_elements_to_json(&change.key);
        let op = if change.is_delete {
            ExportOp::Delete
        } else {
            ExportOp::Upsert
        };
        let document_json = if change.is_delete {
            None
        } else {
            change
                .new_json
                .as_ref()
                .map(|b| String::from_utf8_lossy(b).into_owned())
        };
        let previous_json = if include_previous {
            change
                .old_json
                .as_ref()
                .map(|b| String::from_utf8_lossy(b).into_owned())
        } else {
            None
        };
        let delete_reason = change.delete_reason.map(delete_reason_str);
        Self {
            key: change.key.clone(),
            key_json,
            namespace: namespace.to_owned(),
            keyspace: keyspace.to_owned(),
            partition_id: change.partition_id.clone(),
            op,
            epoch: u64_to_i64(change.epoch),
            position: u64_to_i64(change.position),
            committed_at_micros: change.committed_at_micros,
            delete_reason,
            document_json,
            previous_json,
        }
    }

    /// Computes the Iceberg `day(committed_at)` integer (days since 1970-01-01) and `YYYY-MM-DD` label.
    #[must_use]
    pub fn partition_day(&self) -> (i32, String) {
        utc_day_from_micros(self.committed_at_micros)
    }
}

/// Computes `(days_since_unix_epoch, "YYYY-MM-DD")` for Iceberg `day` partitioning.
#[must_use]
pub fn utc_day_from_micros(micros: i64) -> (i32, String) {
    let days_i64 = micros.div_euclid(MICROS_PER_DAY);
    let days = i32::try_from(days_i64).unwrap_or(0);
    let secs = i64::from(days).saturating_mul(86_400);
    let label = DateTime::from_timestamp(secs, 0).map_or_else(
        || "1970-01-01".to_owned(),
        |dt| dt.format("%Y-%m-%d").to_string(),
    );
    (days, label)
}

/// Serializes a StrataDB tuple key to canonical compact JSON array text.
#[must_use]
pub fn key_elements_to_json(elements: &[KeyElement]) -> String {
    let arr: Vec<Value> = elements.iter().map(key_element_to_json_value).collect();
    serde_json::to_string(&Value::Array(arr)).unwrap_or_else(|_| "[]".to_owned())
}

/// Converts a single [`KeyElement`] into a [`serde_json::Value`].
#[must_use]
pub fn key_element_to_json_value(el: &KeyElement) -> Value {
    match el {
        KeyElement::Null => Value::Null,
        KeyElement::Bool(b) => Value::Bool(*b),
        KeyElement::Int64(n) | KeyElement::Timestamp(n) => json!(n),
        KeyElement::Uint64(u) => json!(u),
        KeyElement::Float64(f) => json!(f),
        KeyElement::String(s) => Value::String(s.clone()),
        KeyElement::Bytes(b) => json!({ "$bytes": hex_encode(b) }),
        KeyElement::Uuid(u) => Value::String(u.to_string()),
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn delete_reason_str(reason: ClientDeleteReason) -> String {
    match reason {
        ClientDeleteReason::Explicit => "explicit".to_owned(),
        ClientDeleteReason::Expired => "expired".to_owned(),
        ClientDeleteReason::Evicted => "evicted".to_owned(),
        _ => "unknown".to_owned(),
    }
}

fn u64_to_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}
