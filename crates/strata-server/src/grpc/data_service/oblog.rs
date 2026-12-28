//! Stateless `object` and `memory-object` `StrataData` handlers (`Get`, `Put`, `Delete`)
//! backed by [`strata_node::oblog::OblogOwner`] and [`strata_node::oblog::CoalescedNodeEpochChecker`].

use bytes::Bytes;
use strata_node::doc::{
    CommittedMutation, DeleteReason, DeleteRequest, DocError, DocLogRecord, DocRecordKind,
    DocumentExpiry, DocumentVersion, PreviousDocSnapshot, PutRequest, StoredDocument,
};
use strata_node::oblog::{OblogError, WarmDocument};
use strata_proto::v1;
use strata_substrate::{Clock, Env};
use tonic::Status;

use super::super::convert::{stored_doc_to_proto, version_to_proto};
use super::super::{ServerContext, StatelessRuntime, map_doc_error};

fn map_oblog_error(err: &OblogError) -> Status {
    match err {
        OblogError::Fenced | OblogError::HeadConflict(_) | OblogError::NotActivated(_) => {
            Status::unavailable(err.to_string())
        }
        OblogError::InvalidConfig
        | OblogError::InvalidProfile(_)
        | OblogError::InvalidPartition(_) => Status::invalid_argument(err.to_string()),
        _ => Status::internal(err.to_string()),
    }
}

fn warm_to_stored(key: Bytes, doc: &WarmDocument) -> StoredDocument {
    StoredDocument {
        key,
        json: doc.json.clone(),
        version: DocumentVersion {
            epoch: doc.epoch,
            position: doc.position,
        },
        updated_at_micros: doc.updated_at_micros,
        expiry: doc.expiry,
    }
}

pub(super) async fn oblog_get(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    key: Bytes,
    consistency: i32,
) -> Result<v1::GetResponse, Status> {
    if consistency != v1::ReadConsistency::Eventual as i32 {
        stateless
            .epoch_checker
            .confirm(ctx.env.as_ref())
            .await
            .map_err(|e| map_oblog_error(&e))?;
    }
    let guard = stateless.owner.lock().await;
    if guard.is_stepped_down() {
        return Err(Status::unavailable("oblog owner stepped down"));
    }
    let read_position = guard.commit_index().0;
    let now_us = ctx.env.clock().wall().0;
    let doc = guard
        .get_document(&key)
        .filter(|warm| !warm.expiry.is_expired(now_us))
        .map(|warm| warm_to_stored(key, warm))
        .map(stored_doc_to_proto)
        .transpose()?;
    Ok(v1::GetResponse {
        document: doc,
        read_position,
    })
}

pub(super) async fn oblog_put(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    req: PutRequest,
    return_previous: bool,
) -> Result<v1::PutResponse, Status> {
    let mut guard = stateless.owner.lock().await;
    if guard.is_stepped_down() {
        return Err(Status::unavailable("oblog owner stepped down"));
    }
    let now_wall_us = ctx.env.clock().wall().0;
    let existing = guard
        .get_document(&req.key)
        .filter(|doc| !doc.expiry.is_expired(now_wall_us))
        .cloned();
    if req.if_not_exists
        && let Some(prev) = &existing
    {
        return Err(map_doc_error(&DocError::VersionMismatch {
            expected: None,
            actual: Some(DocumentVersion {
                epoch: prev.epoch,
                position: prev.position,
            }),
        }));
    }
    if let Some(expected) = req.if_version {
        let actual = existing.as_ref().map(|d| DocumentVersion {
            epoch: d.epoch,
            position: d.position,
        });
        if actual != Some(expected) {
            return Err(map_doc_error(&DocError::VersionMismatch {
                expected: Some(expected),
                actual,
            }));
        }
    }
    let previous_snap = existing.as_ref().map(|d| PreviousDocSnapshot {
        json: d.json.clone(),
        version: DocumentVersion {
            epoch: d.epoch,
            position: d.position,
        },
        updated_at_micros: d.updated_at_micros,
        expiry: d.expiry,
    });
    let now_us = i64::try_from(now_wall_us).unwrap_or(i64::MAX);
    let expiry = DocumentExpiry::resolve_put(req.expiry, None, now_wall_us);
    let record = DocLogRecord {
        kind: DocRecordKind::Put,
        idempotency_key: req.idempotency_key,
        request_fingerprint: 0,
        updated_at_micros: now_us,
        mutations: vec![CommittedMutation::Put {
            key: req.key.clone(),
            new_json: req.json,
            previous: previous_snap,
            expiry,
        }],
    };
    let encoded = record.encode().map_err(|e| map_doc_error(&e))?;
    let positions = guard
        .commit_batch(ctx.env.as_ref(), vec![encoded])
        .await
        .map_err(|e| map_oblog_error(&e))?;
    let position = positions
        .first()
        .copied()
        .ok_or_else(|| Status::internal("oblog commit batch returned no position"))?;
    let version = DocumentVersion {
        epoch: guard.head().epoch,
        position,
    };
    let previous = if return_previous {
        existing
            .as_ref()
            .map(|d| stored_doc_to_proto(warm_to_stored(req.key, d)))
            .transpose()?
    } else {
        None
    };
    Ok(v1::PutResponse {
        version: Some(version_to_proto(version)),
        previous,
        deduplicated: false,
        achieved_durability: v1::Durability::Archived as i32,
    })
}

pub(super) async fn oblog_delete(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    req: DeleteRequest,
) -> Result<v1::DeleteResponse, Status> {
    let mut guard = stateless.owner.lock().await;
    if guard.is_stepped_down() {
        return Err(Status::unavailable("oblog owner stepped down"));
    }
    let now_wall_us = ctx.env.clock().wall().0;
    let existing = guard
        .get_document(&req.key)
        .filter(|doc| !doc.expiry.is_expired(now_wall_us))
        .cloned();
    if let Some(expected) = req.if_version {
        let actual = existing.as_ref().map(|d| DocumentVersion {
            epoch: d.epoch,
            position: d.position,
        });
        if actual != Some(expected) {
            return Err(map_doc_error(&DocError::VersionMismatch {
                expected: Some(expected),
                actual,
            }));
        }
    }
    let Some(prev) = existing else {
        return Ok(v1::DeleteResponse {
            deleted: false,
            version: None,
            previous: None,
            deduplicated: false,
            achieved_durability: v1::Durability::Archived as i32,
        });
    };
    let now_us = i64::try_from(now_wall_us).unwrap_or(i64::MAX);
    let record = DocLogRecord {
        kind: DocRecordKind::Delete,
        idempotency_key: req.idempotency_key,
        request_fingerprint: 0,
        updated_at_micros: now_us,
        mutations: vec![CommittedMutation::Delete {
            key: req.key.clone(),
            previous: PreviousDocSnapshot {
                json: prev.json.clone(),
                version: DocumentVersion {
                    epoch: prev.epoch,
                    position: prev.position,
                },
                updated_at_micros: prev.updated_at_micros,
                expiry: prev.expiry,
            },
            reason: DeleteReason::Write,
        }],
    };
    let encoded = record.encode().map_err(|e| map_doc_error(&e))?;
    let positions = guard
        .commit_batch(ctx.env.as_ref(), vec![encoded])
        .await
        .map_err(|e| map_oblog_error(&e))?;
    let position = positions
        .first()
        .copied()
        .ok_or_else(|| Status::internal("oblog commit batch returned no position"))?;
    let version = DocumentVersion {
        epoch: guard.head().epoch,
        position,
    };
    let previous = Some(stored_doc_to_proto(warm_to_stored(req.key, &prev))?);
    Ok(v1::DeleteResponse {
        deleted: true,
        version: Some(version_to_proto(version)),
        previous,
        deduplicated: false,
        achieved_durability: v1::Durability::Archived as i32,
    })
}
