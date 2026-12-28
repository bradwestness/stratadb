//! `{ks}.leases.{consumer}` document models and atomic lease/lineage operations
//! (`specs/client-behavior.md` §6.1).

use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_keys::{KeyElement, encode_tuple};
use strata_substrate::{Env, LogPosition};

use crate::doc::{
    BatchMutation, BatchRequest, DeleteRequest, DocError, DocumentVersion, PartitionDocumentStore,
    PutRequest, ScanPattern, ScanRequest,
};

use super::LineageEvent;

/// Standard lease renewal and rebalancing interval (`10 s`).
pub const LEASE_RENEW_INTERVAL: Duration = Duration::from_secs(10);

/// Clock-free monotonic expiry threshold: unchanged version for `30 s` expires a lease or instance.
pub const LEASE_EXPIRY_WINDOW: Duration = Duration::from_secs(30);

/// Maximum number of position-expiry gap records retained per partition lease.
pub const MAX_LEASE_GAP_HISTORY: usize = 10;

/// Heartbeat document stored at `("instance", instance_id)` in `{ks}.leases.{consumer}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstanceHeartbeatDoc {
    pub instance_id: String,
}

/// Persisted single-record delivery retry tracker so crashes still reach `max_attempts`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryAttempt {
    pub position: u64,
    pub attempts: u32,
}

/// Audit record appended to `LeaseDoc::gaps` when an opt-in `OnPositionExpired` policy restarts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GapRecord {
    pub from: u64,
    pub to: u64,
    pub policy: String,
    pub at_ms: u64,
}

/// Partition lease & checkpoint document stored at `("lease", partition_id)` in `{ks}.leases.{consumer}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LeaseDoc {
    pub partition_id: String,
    pub owner: Option<String>,
    pub position: u64,
    #[serde(default)]
    pub epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<DeliveryAttempt>,
    #[serde(default)]
    pub gaps: Vec<GapRecord>,
}

/// Observed lease document paired with its authoritative `DocumentVersion` for CAS renewal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedLease {
    pub doc: LeaseDoc,
    pub version: DocumentVersion,
}

/// Observed instance heartbeat paired with its `DocumentVersion` for monotonic liveness tracking.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedInstance {
    pub doc: InstanceHeartbeatDoc,
    pub version: DocumentVersion,
}

/// Encodes `("init", "init")` in `{ks}.leases.{consumer}`.
#[must_use]
pub fn lease_init_key() -> Bytes {
    encode_str_pair("init", "init")
}

/// Encodes `("instance", instance_id)` in `{ks}.leases.{consumer}`.
#[must_use]
pub fn lease_instance_key(instance_id: &str) -> Bytes {
    encode_str_pair("instance", instance_id)
}

/// Encodes `("lease", partition_id)` in `{ks}.leases.{consumer}`.
#[must_use]
pub fn lease_partition_key(partition_id: &str) -> Bytes {
    encode_str_pair("lease", partition_id)
}

/// Encodes `("control", command)` in `{ks}.leases.{consumer}`.
#[must_use]
pub fn lease_control_key(command: &str) -> Bytes {
    encode_str_pair("control", command)
}

fn encode_str_pair(kind: &str, id: &str) -> Bytes {
    encode_tuple(&[
        KeyElement::String(kind.to_owned()),
        KeyElement::String(id.to_owned()),
    ])
    .expect("valid lease tuple key")
}

/// Idempotently seeds `("init", "init")` and initial partition lease documents (`if_not_exists`).
pub async fn seed_initial_leases<E: Env>(
    env: &E,
    lease_store: &mut PartitionDocumentStore,
    partition_ids: &[String],
    initial_position: LogPosition,
) -> Result<bool, DocError> {
    let init_res = lease_store
        .put(
            env,
            PutRequest {
                key: lease_init_key(),
                json: Bytes::from_static(br#"{"initialized":true}"#),
                if_not_exists: true,
                ..PutRequest::default()
            },
        )
        .await;
    match init_res {
        Ok(_) => {}
        Err(DocError::VersionMismatch { .. }) => return Ok(false),
        Err(err) => return Err(err),
    }

    for pid in partition_ids {
        let doc = LeaseDoc {
            partition_id: pid.clone(),
            owner: None,
            position: initial_position.0,
            epoch: 0,
            parent: None,
            delivery: None,
            gaps: Vec::new(),
        };
        let json = encode_doc_json(&doc)?;
        match lease_store
            .put(
                env,
                PutRequest {
                    key: lease_partition_key(pid),
                    json,
                    if_not_exists: true,
                    ..PutRequest::default()
                },
            )
            .await
        {
            Ok(_) | Err(DocError::VersionMismatch { .. }) => {}
            Err(err) => return Err(err),
        }
    }
    Ok(true)
}

/// Rewrites `("instance", instance_id)` so its `DocumentVersion` advances for monotonic liveness.
pub async fn heartbeat_instance<E: Env>(
    env: &E,
    lease_store: &mut PartitionDocumentStore,
    instance_id: &str,
) -> Result<DocumentVersion, DocError> {
    let json = encode_doc_json(&InstanceHeartbeatDoc {
        instance_id: instance_id.to_owned(),
    })?;
    let res = lease_store
        .put(
            env,
            PutRequest {
                key: lease_instance_key(instance_id),
                json,
                ..PutRequest::default()
            },
        )
        .await?;
    Ok(res.version)
}

/// Lists all observed partition leases under `("lease", *)` in partition ID order.
pub async fn list_leases<E: Env>(
    env: &E,
    lease_store: &mut PartitionDocumentStore,
) -> Result<Vec<ObservedLease>, DocError> {
    let page = lease_store
        .scan_linearizable(
            env,
            &ScanRequest {
                pattern: ScanPattern::new()
                    .eq(KeyElement::String("lease".to_owned()))
                    .any(),
                limit: crate::doc::MAX_SCAN_LIMIT,
                ..ScanRequest::default()
            },
        )
        .await?;
    let mut out = Vec::with_capacity(page.documents.len());
    for stored in page.documents {
        let doc: LeaseDoc = decode_doc_json(&stored.json)?;
        out.push(ObservedLease {
            doc,
            version: stored.version,
        });
    }
    out.sort_by(|a, b| a.doc.partition_id.cmp(&b.doc.partition_id));
    Ok(out)
}

/// Lists all observed instance heartbeats under `("instance", *)`.
pub async fn list_instances<E: Env>(
    env: &E,
    lease_store: &mut PartitionDocumentStore,
) -> Result<Vec<ObservedInstance>, DocError> {
    let page = lease_store
        .scan_linearizable(
            env,
            &ScanRequest {
                pattern: ScanPattern::new()
                    .eq(KeyElement::String("instance".to_owned()))
                    .any(),
                limit: crate::doc::MAX_SCAN_LIMIT,
                ..ScanRequest::default()
            },
        )
        .await?;
    let mut out = Vec::with_capacity(page.documents.len());
    for stored in page.documents {
        let doc: InstanceHeartbeatDoc = decode_doc_json(&stored.json)?;
        out.push(ObservedInstance {
            doc,
            version: stored.version,
        });
    }
    out.sort_by(|a, b| a.doc.instance_id.cmp(&b.doc.instance_id));
    Ok(out)
}

/// Conditionally updates a partition lease via `Put(if_version = expected_version)`.
pub async fn update_lease_cas<E: Env>(
    env: &E,
    lease_store: &mut PartitionDocumentStore,
    expected_version: DocumentVersion,
    lease: &LeaseDoc,
) -> Result<DocumentVersion, DocError> {
    let json = encode_doc_json(lease)?;
    let res = lease_store
        .put(
            env,
            PutRequest {
                key: lease_partition_key(&lease.partition_id),
                json,
                if_version: Some(expected_version),
                ..PutRequest::default()
            },
        )
        .await?;
    Ok(res.version)
}

/// Executes ONE atomic `Batch` in the `"lease"` transaction group deleting the sealed parent
/// lease (`if_version = parent_version`) and creating each child lease (`if_not_exists = true`,
/// `position = lineage.seal_position`, `owner = self_id`) (`specs/client-behavior.md` §6.1).
pub async fn apply_split_lineage_batch<E: Env>(
    env: &E,
    lease_store: &mut PartitionDocumentStore,
    parent_version: DocumentVersion,
    lineage: &LineageEvent,
    owner_id: &str,
) -> Result<DocumentVersion, DocError> {
    let mut ops = Vec::with_capacity(1 + lineage.child_partition_ids.len());
    ops.push(BatchMutation::Delete(DeleteRequest {
        key: lease_partition_key(&lineage.partition_id),
        if_version: Some(parent_version),
        idempotency_key: None,
    }));
    for child_id in &lineage.child_partition_ids {
        let child_doc = LeaseDoc {
            partition_id: child_id.clone(),
            owner: Some(owner_id.to_owned()),
            position: lineage.seal_position.0,
            epoch: 0,
            parent: Some(lineage.partition_id.clone()),
            delivery: None,
            gaps: Vec::new(),
        };
        ops.push(BatchMutation::Put(PutRequest {
            key: lease_partition_key(child_id),
            json: encode_doc_json(&child_doc)?,
            if_not_exists: true,
            ..PutRequest::default()
        }));
    }
    let res = lease_store
        .batch(
            env,
            BatchRequest {
                ops,
                idempotency_key: None,
            },
        )
        .await?;
    Ok(res.version)
}

/// Gracefully releases all leases held by `instance_id` (`owner = None`) and deletes its
/// instance heartbeat record for immediate takeover (`specs/client-behavior.md` §6.1).
pub async fn release_instance_gracefully<E: Env>(
    env: &E,
    lease_store: &mut PartitionDocumentStore,
    instance_id: &str,
) -> Result<usize, DocError> {
    let leases = list_leases(env, lease_store).await?;
    let mut released = 0;
    for mut obs in leases {
        if obs.doc.owner.as_deref() != Some(instance_id) {
            continue;
        }
        obs.doc.owner = None;
        if update_lease_cas(env, lease_store, obs.version, &obs.doc)
            .await
            .is_ok()
        {
            released += 1;
        }
    }
    let _ = lease_store
        .delete(
            env,
            DeleteRequest {
                key: lease_instance_key(instance_id),
                if_version: None,
                idempotency_key: None,
            },
        )
        .await?;
    Ok(released)
}

fn encode_doc_json<T: Serialize>(value: &T) -> Result<Bytes, DocError> {
    serde_json::to_vec(value)
        .map(Bytes::from)
        .map_err(|e| DocError::Codec(format!("encode lease document: {e}")))
}

fn decode_doc_json<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T, DocError> {
    serde_json::from_slice(bytes)
        .map_err(|e| DocError::Codec(format!("decode lease document: {e}")))
}
