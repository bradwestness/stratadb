//! Single-record poison isolation, `{ks}.deadletter.{consumer}` persistence, and replay
//! (`specs/client-behavior.md` §6.2).

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_keys::{KeyElement, encode_tuple};
use strata_substrate::Env;

use crate::doc::{
    DeleteRequest, DocError, DocumentVersion, PartitionDocumentStore, PutRequest, ScanPattern,
    ScanRequest,
};

use super::leases::{DeliveryAttempt, LeaseDoc};
use super::{FeedChange, FeedChangeKind};

/// Default attempt limit before a handler-failing record is classified as poison (`5`).
pub const DEFAULT_HANDLER_MAX_ATTEMPTS: u32 = 5;

/// Classification of a poison record (`specs/client-behavior.md` §6.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PoisonReason {
    /// Deterministic deserialization failure (`1` attempt).
    Deserialization,
    /// Deterministic unknown wire operation (`1` attempt).
    UnknownOperation,
    /// User handler returned an error (`5` default attempts).
    Handler,
}

impl PoisonReason {
    /// Maximum attempts permitted before applying [`PoisonPolicy`].
    #[must_use]
    pub const fn max_attempts(self, configured_handler_max: u32) -> u32 {
        match self {
            Self::Deserialization | Self::UnknownOperation => 1,
            Self::Handler => {
                if configured_handler_max == 0 {
                    DEFAULT_HANDLER_MAX_ATTEMPTS
                } else {
                    configured_handler_max
                }
            }
        }
    }
}

/// Action taken once a record reaches its poison attempt limit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PoisonPolicy {
    /// Default: persist `PoisonChangeDoc` to `{ks}.deadletter.{consumer}` and advance checkpoint.
    #[default]
    DeadLetter,
    /// Invoke a custom poison callback and advance checkpoint on success.
    Handler,
    /// Halt processor and surface `PoisonStop` without advancing past the poison record.
    Stop,
}

/// Dead-letter document stored in `{ks}.deadletter.{consumer}` (`specs/client-behavior.md` §6.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoisonChangeDoc {
    pub partition_id: String,
    pub position: u64,
    pub epoch: u64,
    pub op_index: u32,
    pub source_key_hex: String,
    pub reason: PoisonReason,
    pub error: String,
    pub attempts: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_json: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_json: Option<String>,
    pub recorded_at_ms: u64,
}

/// Result of attempting to process one isolated record against `lease.delivery`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoisonDisposition {
    /// Attempts remaining; retry after backoff with updated `lease.delivery`.
    Retry { attempts: u32 },
    /// Attempt limit reached; apply [`PoisonPolicy`].
    Poisoned { attempts: u32 },
}

/// Encodes `(source_key_bytes, version_position, op_index)` for `{ks}.deadletter.{consumer}`.
#[must_use]
pub fn deadletter_key(source_key: &[u8], position: u64, op_index: u32) -> Bytes {
    encode_tuple(&[
        KeyElement::Bytes(Bytes::copy_from_slice(source_key)),
        KeyElement::Int64(i64::try_from(position).unwrap_or(i64::MAX)),
        KeyElement::Int64(i64::from(op_index)),
    ])
    .expect("valid dead-letter tuple key")
}

/// Deterministic idempotency key `dl:{pid}:{position}:{op_index}` preventing duplicate DLQ entries.
#[must_use]
pub fn deadletter_idempotency_key(partition_id: &str, position: u64, op_index: u32) -> String {
    format!("dl:{partition_id}:{position}:{op_index}")
}

/// Increments the persisted single-record attempt counter in `lease.delivery` and decides
/// whether to retry or classify the record as poison.
pub fn record_delivery_failure(
    lease: &mut LeaseDoc,
    position: u64,
    reason: PoisonReason,
    configured_handler_max: u32,
) -> PoisonDisposition {
    let next_attempts = match &lease.delivery {
        Some(existing) if existing.position == position => existing.attempts.saturating_add(1),
        _ => 1,
    };
    lease.delivery = Some(DeliveryAttempt {
        position,
        attempts: next_attempts,
    });
    let limit = reason.max_attempts(configured_handler_max);
    if next_attempts >= limit {
        PoisonDisposition::Poisoned {
            attempts: next_attempts,
        }
    } else {
        PoisonDisposition::Retry {
            attempts: next_attempts,
        }
    }
}

/// Builds a [`PoisonChangeDoc`] embedding verbatim `old` and `new` JSON payloads.
#[must_use]
pub fn build_poison_doc(
    change: &FeedChange,
    reason: PoisonReason,
    error: impl Into<String>,
    attempts: u32,
    recorded_at_ms: u64,
) -> PoisonChangeDoc {
    let (old_json, new_json) = match &change.kind {
        FeedChangeKind::Upsert {
            old_json, new_json, ..
        } => (
            old_json
                .as_ref()
                .map(|b| String::from_utf8_lossy(b).into_owned()),
            Some(String::from_utf8_lossy(new_json).into_owned()),
        ),
        FeedChangeKind::Delete { old_json, .. } => {
            (Some(String::from_utf8_lossy(old_json).into_owned()), None)
        }
    };
    PoisonChangeDoc {
        partition_id: change.cursor.partition_id.clone(),
        position: change.cursor.position.0,
        epoch: change.cursor.epoch.0,
        op_index: change.op_index,
        source_key_hex: crate::catalog::encode_hex(&change.key),
        reason,
        error: error.into(),
        attempts,
        old_json,
        new_json,
        recorded_at_ms,
    }
}

/// Writes `poison` to `{ks}.deadletter.{consumer}` using its deterministic idempotency key.
pub async fn write_dead_letter<E: Env>(
    env: &E,
    dlq_store: &mut PartitionDocumentStore,
    source_key: &[u8],
    poison: &PoisonChangeDoc,
) -> Result<DocumentVersion, DocError> {
    let key = deadletter_key(source_key, poison.position, poison.op_index);
    let idem = deadletter_idempotency_key(&poison.partition_id, poison.position, poison.op_index);
    let json = serde_json::to_vec(poison)
        .map(Bytes::from)
        .map_err(|e| DocError::Codec(format!("encode PoisonChangeDoc: {e}")))?;
    let res = dlq_store
        .put(
            env,
            PutRequest {
                key,
                json,
                idempotency_key: Some(idem),
                ..PutRequest::default()
            },
        )
        .await?;
    Ok(res.version)
}

/// Summary of one [`replay_dead_letters`] sweep.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeadLetterReplayReport {
    pub replayed_succeeded: usize,
    pub replayed_failed: usize,
}

/// Scans `{ks}.deadletter.{consumer}` in key order, invokes `handler` per record, deletes on
/// success (`if_version`), or increments `attempts` on failure (`specs/client-behavior.md` §6.2).
pub async fn replay_dead_letters<E, F>(
    env: &E,
    dlq_store: &mut PartitionDocumentStore,
    mut handler: F,
) -> Result<DeadLetterReplayReport, DocError>
where
    E: Env,
    F: FnMut(&PoisonChangeDoc) -> Result<(), String>,
{
    let page = dlq_store
        .scan_linearizable(
            env,
            &ScanRequest {
                pattern: ScanPattern::new(),
                limit: crate::doc::MAX_SCAN_LIMIT,
                ..ScanRequest::default()
            },
        )
        .await?;
    let mut report = DeadLetterReplayReport::default();
    for stored in page.documents {
        let mut doc: PoisonChangeDoc = serde_json::from_slice(&stored.json)
            .map_err(|e| DocError::Codec(format!("decode PoisonChangeDoc: {e}")))?;
        match handler(&doc) {
            Ok(()) => {
                let _ = dlq_store
                    .delete(
                        env,
                        DeleteRequest {
                            key: stored.key,
                            if_version: Some(stored.version),
                            idempotency_key: None,
                        },
                    )
                    .await?;
                report.replayed_succeeded += 1;
            }
            Err(err) => {
                doc.attempts = doc.attempts.saturating_add(1);
                doc.error = err;
                let updated = serde_json::to_vec(&doc)
                    .map(Bytes::from)
                    .map_err(|e| DocError::Codec(format!("encode PoisonChangeDoc: {e}")))?;
                let _ = dlq_store
                    .put(
                        env,
                        PutRequest {
                            key: stored.key,
                            json: updated,
                            if_version: Some(stored.version),
                            ..PutRequest::default()
                        },
                    )
                    .await?;
                report.replayed_failed += 1;
            }
        }
    }
    Ok(report)
}
