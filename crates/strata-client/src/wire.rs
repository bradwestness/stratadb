//! Private conversions between public `strata-client` domain types and `strata_proto::v1`
//! wire messages (ensuring protobuf/tonic types never leak out of the SDK).

use strata_keys::{KeyElement, KeyPattern, PatternElem};
use strata_proto::v1;
use uuid::Uuid;

use crate::error::ClientError;
use crate::routing::{CachedRoutingTable, PartitionRouteEntry};
use crate::types::{
    BatchMutation, ClientDeleteReason, DocVersion, Document, KeyspaceRef, PatchOp,
    QueryMetricsSummary, ReadMode, WriteDurability,
};

pub(crate) fn ks_to_proto(ks: &KeyspaceRef) -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: ks.namespace.clone(),
        keyspace: ks.keyspace.clone(),
    }
}

pub(crate) fn version_to_proto(v: DocVersion) -> v1::DocumentVersion {
    v1::DocumentVersion {
        epoch: v.epoch,
        position: v.position,
    }
}

pub(crate) fn version_from_proto(v: Option<v1::DocumentVersion>) -> DocVersion {
    v.map_or(DocVersion::default(), |ver| DocVersion {
        epoch: ver.epoch,
        position: ver.position,
    })
}

pub(crate) fn consistency_to_proto(mode: Option<ReadMode>) -> i32 {
    match mode {
        None => v1::ReadConsistency::Unspecified as i32,
        Some(ReadMode::Linearizable) => v1::ReadConsistency::Linearizable as i32,
        Some(ReadMode::Eventual) => v1::ReadConsistency::Eventual as i32,
    }
}

pub(crate) fn durability_to_proto(dur: Option<WriteDurability>) -> i32 {
    match dur {
        None => v1::Durability::Unspecified as i32,
        Some(WriteDurability::Replicated) => v1::Durability::Replicated as i32,
        Some(WriteDurability::Archived) => v1::Durability::Archived as i32,
    }
}

pub(crate) fn verify_achieved_durability(
    requested: Option<WriteDurability>,
    achieved_raw: i32,
) -> Result<Option<WriteDurability>, ClientError> {
    let achieved = match v1::Durability::try_from(achieved_raw) {
        Ok(v1::Durability::Replicated) => Some(WriteDurability::Replicated),
        Ok(v1::Durability::Archived) => Some(WriteDurability::Archived),
        _ => None,
    };
    if requested == Some(WriteDurability::Archived) && achieved != Some(WriteDurability::Archived) {
        return Err(ClientError::DurabilityUnconfirmed {
            message: format!(
                "requested ARCHIVED durability, but server reported achieved_durability={achieved_raw}"
            ),
            outcome_unknown: true,
        });
    }
    Ok(achieved)
}

pub(crate) fn delete_reason_from_proto(raw: i32) -> Option<ClientDeleteReason> {
    match v1::DeleteReason::try_from(raw) {
        Ok(v1::DeleteReason::Unspecified) => None,
        Ok(v1::DeleteReason::Explicit) => Some(ClientDeleteReason::Explicit),
        Ok(v1::DeleteReason::Expired) => Some(ClientDeleteReason::Expired),
        Ok(v1::DeleteReason::Evicted) => Some(ClientDeleteReason::Evicted),
        Err(_) => Some(ClientDeleteReason::Unknown),
    }
}

pub(crate) fn key_elem_to_proto(elem: &KeyElement) -> Result<v1::KeyValue, ClientError> {
    let value = match elem {
        KeyElement::String(s) => v1::key_value::Value::StringValue(s.clone()),
        KeyElement::Int64(v) => v1::key_value::Value::Int64Value(*v),
        KeyElement::Uint64(v) => v1::key_value::Value::Uint64Value(*v),
        KeyElement::Float64(v) => {
            if v.is_nan() {
                return Err(ClientError::InvalidRequest {
                    message: "NaN is not permitted in tuple keys".to_owned(),
                });
            }
            v1::key_value::Value::Float64Value(*v)
        }
        KeyElement::Bool(v) => v1::key_value::Value::BoolValue(*v),
        KeyElement::Bytes(b) => v1::key_value::Value::BytesValue(b.clone()),
        KeyElement::Uuid(u) => {
            v1::key_value::Value::UuidValue(bytes::Bytes::copy_from_slice(u.as_bytes()))
        }
        KeyElement::Timestamp(ts) => v1::key_value::Value::TimestampMicros(*ts),
        KeyElement::Null => {
            return Err(ClientError::InvalidRequest {
                message: "Null key element is not representable in TupleKey".to_owned(),
            });
        }
    };
    Ok(v1::KeyValue { value: Some(value) })
}

pub(crate) fn key_elem_from_proto(val: v1::KeyValue) -> Result<KeyElement, ClientError> {
    match val.value {
        Some(v1::key_value::Value::StringValue(s)) => Ok(KeyElement::String(s)),
        Some(v1::key_value::Value::Int64Value(v)) => Ok(KeyElement::Int64(v)),
        Some(v1::key_value::Value::Uint64Value(v)) => Ok(KeyElement::Uint64(v)),
        Some(v1::key_value::Value::Float64Value(v)) => Ok(KeyElement::Float64(v)),
        Some(v1::key_value::Value::BoolValue(v)) => Ok(KeyElement::Bool(v)),
        Some(v1::key_value::Value::BytesValue(b)) => Ok(KeyElement::Bytes(b)),
        Some(v1::key_value::Value::UuidValue(b)) => {
            let raw: [u8; 16] =
                b.as_ref()
                    .try_into()
                    .map_err(|_| ClientError::Deserialization {
                        message: "UUID key value must be exactly 16 bytes".to_owned(),
                    })?;
            Ok(KeyElement::Uuid(Uuid::from_bytes(raw)))
        }
        Some(v1::key_value::Value::TimestampMicros(ts)) => Ok(KeyElement::Timestamp(ts)),
        None => Ok(KeyElement::Null),
    }
}

pub(crate) fn tuple_to_proto(elems: &[KeyElement]) -> Result<v1::TupleKey, ClientError> {
    let mut components = Vec::with_capacity(elems.len());
    for elem in elems {
        components.push(key_elem_to_proto(elem)?);
    }
    Ok(v1::TupleKey { components })
}

pub(crate) fn pattern_to_proto(pattern: &KeyPattern) -> Result<v1::KeyPattern, ClientError> {
    let mut components = Vec::with_capacity(pattern.0.len());
    for elem in &pattern.0 {
        let matcher = match elem {
            PatternElem::Eq(k) => v1::key_component_matcher::Matcher::Exact(key_elem_to_proto(k)?),
            PatternElem::Any => v1::key_component_matcher::Matcher::Any(true),
        };
        components.push(v1::KeyComponentMatcher {
            matcher: Some(matcher),
        });
    }
    Ok(v1::KeyPattern { components })
}

pub(crate) fn doc_from_proto(doc: v1::Document) -> Result<Document, ClientError> {
    let mut key = Vec::new();
    if let Some(tk) = doc.key {
        key.reserve(tk.components.len());
        for c in tk.components {
            key.push(key_elem_from_proto(c)?);
        }
    }
    Ok(Document {
        key,
        encoded_key: doc.encoded_key,
        json: doc.json,
        version: version_from_proto(doc.version),
        updated_at_micros: doc.updated_at_micros,
        expires_at_micros: doc.expires_at_micros,
    })
}

pub(crate) fn patch_op_to_proto(op: &PatchOp) -> v1::PatchOp {
    let inner = match op {
        PatchOp::Set { path, json_value } => v1::patch_op::Op::Set(v1::PatchSetOp {
            path: path.clone(),
            json_value: json_value.clone(),
        }),
        PatchOp::Add { path, json_value } => v1::patch_op::Op::Add(v1::PatchAddOp {
            path: path.clone(),
            json_value: json_value.clone(),
        }),
        PatchOp::Remove { path } => {
            v1::patch_op::Op::Remove(v1::PatchRemoveOp { path: path.clone() })
        }
        PatchOp::Replace { path, json_value } => v1::patch_op::Op::Replace(v1::PatchReplaceOp {
            path: path.clone(),
            json_value: json_value.clone(),
        }),
        PatchOp::IncrementInt { path, delta } => {
            v1::patch_op::Op::Increment(v1::PatchIncrementOp {
                path: path.clone(),
                delta: Some(v1::patch_increment_op::Delta::IntDelta(*delta)),
            })
        }
        PatchOp::IncrementFloat { path, delta } => {
            v1::patch_op::Op::Increment(v1::PatchIncrementOp {
                path: path.clone(),
                delta: Some(v1::patch_increment_op::Delta::FloatDelta(*delta)),
            })
        }
        PatchOp::Move { from_path, to_path } => v1::patch_op::Op::Move(v1::PatchMoveOp {
            from_path: from_path.clone(),
            to_path: to_path.clone(),
        }),
    };
    v1::PatchOp { op: Some(inner) }
}

pub(crate) fn batch_op_to_proto(
    ks: &KeyspaceRef,
    mutation: &BatchMutation,
) -> Result<v1::BatchOp, ClientError> {
    let inner = match mutation {
        BatchMutation::Put { key, json, options } => v1::batch_op::Op::Put(v1::PutRequest {
            keyspace: Some(ks_to_proto(ks)),
            key: Some(tuple_to_proto(key)?),
            json: json.clone(),
            if_version: options.if_version.map(version_to_proto),
            if_not_exists: options.if_not_exists,
            idempotency_key: options.idempotency_key.clone().unwrap_or_default(),
            ttl_seconds: options.ttl_seconds,
            return_previous: options.return_previous,
            durability: durability_to_proto(options.durability),
            never_expire: options.never_expire,
        }),
        BatchMutation::Patch { key, ops, options } => v1::batch_op::Op::Patch(v1::PatchRequest {
            keyspace: Some(ks_to_proto(ks)),
            key: Some(tuple_to_proto(key)?),
            ops: ops.iter().map(patch_op_to_proto).collect(),
            precondition_cel: options.precondition_cel.clone(),
            if_version: options.if_version.map(version_to_proto),
            idempotency_key: options.idempotency_key.clone().unwrap_or_default(),
            ttl_seconds: options.ttl_seconds,
            return_document: options.return_document,
            durability: durability_to_proto(options.durability),
            never_expire: options.never_expire,
        }),
        BatchMutation::Delete { key, options } => v1::batch_op::Op::Delete(v1::DeleteRequest {
            keyspace: Some(ks_to_proto(ks)),
            key: Some(tuple_to_proto(key)?),
            if_version: options.if_version.map(version_to_proto),
            idempotency_key: options.idempotency_key.clone().unwrap_or_default(),
            durability: durability_to_proto(options.durability),
        }),
    };
    Ok(v1::BatchOp { op: Some(inner) })
}

pub(crate) fn routing_from_proto(resp: v1::GetRoutingResponse) -> CachedRoutingTable {
    let mut partitions: Vec<PartitionRouteEntry> = resp
        .partitions
        .into_iter()
        .filter(|p| !p.sealed)
        .map(|p| {
            let replica_zones = p.replica_zones;
            let replica_addrs = p
                .replica_addrs
                .into_iter()
                .enumerate()
                .map(|(i, a)| {
                    let z = replica_zones.get(i).cloned().unwrap_or_default();
                    (a, z)
                })
                .collect();
            PartitionRouteEntry {
                partition_id: p.partition_id,
                min_key: p.start_key,
                max_key: p.end_key,
                owner_addr: p.owner_addr,
                owner_zone: p.owner_zone,
                replica_addrs,
            }
        })
        .collect();
    partitions.sort_by(|a, b| a.min_key.cmp(&b.min_key));
    CachedRoutingTable {
        routing_version: resp.routing_version,
        partitions,
    }
}

pub(crate) const fn metrics_from_proto(
    m: &v1::QueryMetrics,
    filter_errors: u64,
    partial: bool,
) -> QueryMetricsSummary {
    QueryMetricsSummary {
        keys_examined: m.keys_examined,
        documents_returned: m.docs_returned,
        filter_errors,
        skip_seeks: m.seeks,
        partial,
    }
}
