//! Immutable operator audit log (`gen-{g}/audit/{YYYYMMDD}/{record_id}.json`, `specs/formats.md` §5).
//!
//! Every destructive or break-glass operator RPC (`DrainNode`, `Scrub`, `RestoreToPoint`,
//! `RestoreCluster`, `UnsafeRecover`, rolling-upgrade gate changes) records a create-only
//! JSON document capturing the actor, action, target, reason, outcome, and deterministic
//! timestamp. Audit objects are covered by DR dual-upload mirroring (`strata_node::dr::mirror`).

use std::collections::BTreeMap;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError};

use crate::coord::error::validate_segment_id;

use super::OpsError;

/// Maximum serialized audit JSON record size (64 KiB).
pub const MAX_AUDIT_RECORD_BYTES: usize = 64 * 1024;

/// Authenticated (or anonymous operator) principal recorded on an [`AuditRecord`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditActor {
    pub sub: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
}

impl AuditActor {
    /// Creates an operator actor identity.
    #[must_use]
    pub fn new(sub: impl Into<String>, client_id: Option<String>) -> Self {
        Self {
            sub: sub.into(),
            client_id,
        }
    }

    /// Default local operator identity when authentication is disabled.
    #[must_use]
    pub fn local_operator() -> Self {
        Self {
            sub: "local-operator".to_owned(),
            client_id: None,
        }
    }
}

/// Auditable operator action kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AuditAction {
    DrainNode,
    Scrub,
    RestoreToPoint,
    RestoreCluster,
    UnsafeRecover,
    UpgradeGateChanged,
    ProfileSwitch,
    ApplySchema,
    DropKeyspace,
    UndropKeyspace,
    SplitPartition,
    DropConsumer,
    FreezeRegion,
    PromoteRegion,
    Switchover,
}

/// Immutable JSON audit record stored at `gen-{g}/audit/{YYYYMMDD}/{record_id}.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditRecord {
    pub record_id: String,
    pub generation: u64,
    pub timestamp_us: u64,
    pub actor: AuditActor,
    pub action: AuditAction,
    pub target: String,
    pub reason: String,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub details: BTreeMap<String, String>,
}

impl AuditRecord {
    /// Builds a deterministic sortable audit record ID (`{timestamp_us:020}-{nonce:08x}`).
    #[must_use]
    pub fn deterministic_id(timestamp_us: u64, nonce: u32) -> String {
        format!("{timestamp_us:020}-{nonce:08x}")
    }

    /// Validates all fields and serialized byte bounds before writing.
    pub fn validate(&self) -> Result<(), OpsError> {
        if self.generation == 0 {
            return Err(OpsError::InvalidArgument(
                "audit generation must be >= 1".to_owned(),
            ));
        }
        validate_segment_id(&self.record_id)?;
        if self.actor.sub.trim().is_empty() {
            return Err(OpsError::InvalidArgument(
                "audit actor.sub must be non-empty".to_owned(),
            ));
        }
        if self.target.trim().is_empty() {
            return Err(OpsError::InvalidArgument(
                "audit target must be non-empty".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Converts a UTC Unix timestamp in microseconds into a `YYYYMMDD` calendar string
/// using Howard Hinnant's deterministic civil-from-days algorithm (zero external deps).
#[must_use]
pub fn audit_day_string(timestamp_us: u64) -> String {
    let secs = timestamp_us / 1_000_000;
    let days = i64::try_from(secs / 86_400).unwrap_or(0);
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097).cast_unsigned();
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = i64::try_from(yoe).unwrap_or(0) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    format!("{year:04}{m:02}{d:02}")
}

/// Builds the immutable object path `gen-{generation}/audit/{yyyymmdd}/{record_id}.json`.
pub fn audit_record_path(
    generation: u64,
    yyyymmdd: &str,
    record_id: &str,
) -> Result<ObjectPath, OpsError> {
    if generation == 0 {
        return Err(OpsError::InvalidArgument(
            "audit generation must be >= 1".to_owned(),
        ));
    }
    if yyyymmdd.len() != 8 || !yyyymmdd.bytes().all(|b| b.is_ascii_digit()) {
        return Err(OpsError::InvalidArgument(format!(
            "invalid audit day {yyyymmdd:?} (expected YYYYMMDD)"
        )));
    }
    validate_segment_id(record_id)?;
    ObjectPath::parse(format!(
        "gen-{generation}/audit/{yyyymmdd}/{record_id}.json"
    ))
    .map_err(|e| OpsError::InvalidArgument(e.to_string()))
}

/// Persists `record` immutably using `PutMode::Create`.
///
/// If a deterministic ID collides with an existing record, appends a deterministic numeric
/// retry suffix (`-1` .. `-63`) so concurrent audit records on the same microsecond never overwrite.
pub async fn write_audit_record<S: ObjectStore>(
    store: &S,
    record: &AuditRecord,
) -> Result<ObjectPath, OpsError> {
    record.validate()?;
    let day = audit_day_string(record.timestamp_us);
    for attempt in 0_u32..64 {
        let mut candidate = record.clone();
        if attempt > 0 {
            candidate.record_id = format!("{}-{attempt}", record.record_id);
        }
        let path = audit_record_path(candidate.generation, &day, &candidate.record_id)?;
        let bytes = serde_json::to_vec(&candidate)
            .map_err(|e| OpsError::Codec(format!("encode audit record: {e}")))?;
        if bytes.len() > MAX_AUDIT_RECORD_BYTES {
            return Err(OpsError::Codec(format!(
                "audit record exceeds {MAX_AUDIT_RECORD_BYTES} bytes"
            )));
        }
        let payload = Bytes::from(bytes);
        match store.put(&path, payload.clone(), PutMode::Create).await {
            Ok(_) => return Ok(path),
            Err(StoreError::AlreadyExists(_)) => {}
            Err(err @ StoreError::Indeterminate(_)) => {
                match store
                    .get_for_readback(&path, Some(0..MAX_AUDIT_RECORD_BYTES as u64 + 1))
                    .await
                {
                    Ok(obj) if obj.bytes == payload => return Ok(path),
                    Ok(_) => {}
                    Err(_) => return Err(OpsError::Store(err)),
                }
            }
            Err(err) => return Err(OpsError::Store(err)),
        }
    }
    Err(OpsError::InvalidArgument(
        "exhausted deterministic audit record ID collision retries".to_owned(),
    ))
}

/// Lists immutable audit records under `gen-{generation}/audit/[{yyyymmdd}/]` up to `limit`.
pub async fn list_audit_records<S: ObjectStore>(
    store: &S,
    generation: u64,
    yyyymmdd: Option<&str>,
    limit: usize,
) -> Result<Vec<AuditRecord>, OpsError> {
    if generation == 0 {
        return Err(OpsError::InvalidArgument(
            "audit generation must be >= 1".to_owned(),
        ));
    }
    let prefix_str = match yyyymmdd {
        Some(day) => {
            if day.len() != 8 || !day.bytes().all(|b| b.is_ascii_digit()) {
                return Err(OpsError::InvalidArgument(format!(
                    "invalid audit day {day:?} (expected YYYYMMDD)"
                )));
            }
            format!("gen-{generation}/audit/{day}")
        }
        None => format!("gen-{generation}/audit"),
    };
    let prefix =
        ObjectPath::parse(prefix_str).map_err(|e| OpsError::InvalidArgument(e.to_string()))?;
    let mut records = Vec::new();
    let mut start_after: Option<ObjectPath> = None;
    while records.len() < limit {
        let page = store.list(Some(&prefix), start_after.as_ref()).await?;
        if page.is_empty() {
            break;
        }
        let last_path = page.last().map(|m| m.path.clone());
        for meta in &page {
            let obj = store
                .get(&meta.path, Some(0..MAX_AUDIT_RECORD_BYTES as u64 + 1))
                .await?;
            if obj.bytes.len() > MAX_AUDIT_RECORD_BYTES {
                return Err(OpsError::Codec(format!(
                    "audit record {} exceeds {MAX_AUDIT_RECORD_BYTES} bytes",
                    meta.path
                )));
            }
            let rec: AuditRecord = serde_json::from_slice(&obj.bytes)
                .map_err(|e| OpsError::Codec(format!("decode audit record {}: {e}", meta.path)))?;
            records.push(rec);
            if records.len() >= limit {
                break;
            }
        }
        start_after = last_path;
        if start_after.is_none() {
            break;
        }
    }
    Ok(records)
}
