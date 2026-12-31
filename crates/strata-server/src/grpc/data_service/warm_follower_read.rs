//! `EVENTUAL` read execution against mounted remote `memory-object` warm followers (`O2`).
//!
//! Executes cold SST reads unlocked (outside `wf.follower.lock()`) so slow object-store I/O
//! never stalls live `Follow` ingestion or concurrent in-memory reads (`M3`).

use bytes::Bytes;
use strata_keys::decode_tuple;
use strata_node::cel::{CelMatch, CelProgram};
use strata_node::doc::{DocumentVersion, ScanPage, ScanRequest, StoredDocument};
use strata_node::index::is_local_index_key;
use strata_node::oblog::{WarmDocument, scan_overlay_and_sst};
use strata_node::sst::BaseSnapshot;
use strata_node::sst::manifest::ManifestScope;
use strata_proto::v1;
use strata_substrate::{Clock, Env, Epoch, LogPosition};
use tonic::{Response, Status};

use crate::grpc::ServerContext;
use crate::grpc::convert::{stored_doc_to_proto, version_to_proto};
use crate::runtime::warm_follower_runtime::MountedWarmFollower;

use super::dynamic::moved_for_keyspace;
use super::oblog::map_oblog_error;

const LOCAL_INDEX_KEY_ERR: &str =
    "reserved internal local index prefix is forbidden in client keys";

/// Redirects write RPCs hitting a warm-follower-only pod with retryable `MOVED` instead of
/// terminal `NOT_FOUND` (`C1`).
pub(super) async fn maybe_redirect_warm_write(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
) -> Result<(), Status> {
    if ctx.warm_followers.has_keyspace(ns, ks).await {
        return Err(moved_for_keyspace(
            ctx,
            ns,
            ks,
            format!(
                "keyspace {ns}/{ks} is warm-followed read-only on this node; route writes to owner"
            ),
        )
        .await);
    }
    Ok(())
}

pub(super) async fn warm_get_from_mounted(
    ctx: &ServerContext,
    wf: &MountedWarmFollower,
    key: Bytes,
) -> Result<Response<v1::GetResponse>, Status> {
    if is_local_index_key(&key) {
        return Err(Status::invalid_argument(LOCAL_INDEX_KEY_ERR));
    }
    let now_us = ctx.env.clock().wall().0;
    let (doc, _epoch, read_position) = fetch_warm_doc_unlocked(ctx, wf, &key).await?;
    let proto_doc = match doc {
        Some(warm) if !warm.expiry.is_expired(now_us) => {
            Some(stored_doc_to_proto(StoredDocument {
                key,
                json: warm.json,
                version: DocumentVersion {
                    epoch: warm.epoch,
                    position: warm.position,
                },
                updated_at_micros: warm.updated_at_micros,
                expiry: warm.expiry,
            })?)
        }
        _ => None,
    };
    Ok(Response::new(v1::GetResponse {
        document: proto_doc,
        read_position: read_position.0,
    }))
}

pub(super) async fn warm_get_many_item(
    ctx: &ServerContext,
    wf: &MountedWarmFollower,
    idx: usize,
    key: Bytes,
    filter_cel: Option<&str>,
) -> Result<(Option<v1::GetManyItem>, u64), Status> {
    if is_local_index_key(&key) {
        return Err(Status::invalid_argument(LOCAL_INDEX_KEY_ERR));
    }
    let cel = match filter_cel {
        Some(src) if !src.trim().is_empty() => Some(
            CelProgram::compile(src)
                .map_err(|e| Status::invalid_argument(format!("invalid filter_cel: {e}")))?,
        ),
        _ => None,
    };
    let now_us = ctx.env.clock().wall().0;
    let (doc, epoch, read_pos) = fetch_warm_doc_unlocked(ctx, wf, &key).await?;

    let mut filter_errors = 0u64;
    let mut filter_error = false;
    let matched = match doc {
        Some(warm) if !warm.expiry.is_expired(now_us) => {
            let stored = StoredDocument {
                key,
                json: warm.json,
                version: DocumentVersion {
                    epoch: warm.epoch,
                    position: warm.position,
                },
                updated_at_micros: warm.updated_at_micros,
                expiry: warm.expiry,
            };
            if let Some(ref prog) = cel {
                let decoded_key = decode_tuple(&stored.key).unwrap_or_default();
                match prog.eval_bool(&stored.json, &decoded_key) {
                    CelMatch::Matched => Some(stored),
                    CelMatch::NotMatched => None,
                    CelMatch::RuntimeError => {
                        filter_errors = 1;
                        filter_error = true;
                        None
                    }
                }
            } else {
                Some(stored)
            }
        }
        _ => None,
    };
    let item = v1::GetManyItem {
        request_index: u32::try_from(idx).unwrap_or(u32::MAX),
        document: matched.map(stored_doc_to_proto).transpose()?,
        read_position: Some(version_to_proto(DocumentVersion {
            epoch,
            position: read_pos,
        })),
        filter_error,
    };
    Ok((Some(item), filter_errors))
}

/// Scans a single mounted warm follower unlocked (snapshot overlay -> SST I/O without holding
/// `wf.follower.lock()`), filtering reserved local secondary index keys.
pub(super) async fn warm_scan_single_partition(
    ctx: &ServerContext,
    wf: &MountedWarmFollower,
    domain_req: &ScanRequest,
) -> Result<ScanPage, Status> {
    let now_us = ctx.env.clock().wall().0;
    let (overlay, applied_pos) = wf.follower.lock().await.scan_snapshot();
    let scope = ManifestScope::new(wf.generation, &wf.partition_id)
        .map_err(|e| Status::internal(format!("manifest scope: {e}")))?;
    let mut page = scan_overlay_and_sst(
        ctx.env.as_ref(),
        Some(scope),
        &overlay,
        applied_pos,
        domain_req,
        now_us,
    )
    .await
    .map_err(|e| map_oblog_error(&e))?;
    page.documents.retain(|d| !is_local_index_key(&d.key));
    page.metrics.docs_returned = page.documents.len() as u64;
    Ok(page)
}

async fn fetch_warm_doc_unlocked(
    ctx: &ServerContext,
    wf: &MountedWarmFollower,
    key: &[u8],
) -> Result<(Option<WarmDocument>, Epoch, LogPosition), Status> {
    {
        let mut follower = wf.follower.lock().await;
        if let Some(hit) = follower.try_get_local_cached(key) {
            return Ok((hit, follower.applied_epoch(), follower.applied_position()));
        }
    }
    let scope = ManifestScope::new(wf.generation, &wf.partition_id)
        .map_err(|e| Status::internal(format!("manifest scope: {e}")))?;
    let snapshot = BaseSnapshot::load(ctx.env.as_ref(), scope)
        .await
        .map_err(|e| Status::unavailable(format!("load warm follower SST base: {e}")))?;
    let sst_pos = snapshot.applied_position();
    let cold_rec = snapshot
        .get(key)
        .await
        .map_err(|e| Status::unavailable(format!("read warm follower SST: {e}")))?;
    let cold_doc = cold_rec.and_then(|rec| {
        let json = rec.value?;
        Some(WarmDocument {
            json,
            epoch: rec.version.epoch,
            position: rec.version.position,
            updated_at_micros: rec.updated_at_micros,
            expiry: rec.expiry,
        })
    });

    let mut follower = wf.follower.lock().await;
    follower.advance_base(sst_pos);
    // Re-check overlay in case a newer write landed while we read cold SST unlocked.
    if let Some(fresh_hit) = follower.try_get_local_cached(key) {
        return Ok((
            fresh_hit,
            follower.applied_epoch(),
            follower.applied_position(),
        ));
    }
    if let Some(ref warm) = cold_doc {
        follower.cache_cold_sst_doc(Bytes::copy_from_slice(key), warm.clone());
    }
    let read_pos = follower.applied_position().max(sst_pos);
    let epoch = follower.applied_epoch();
    Ok((cold_doc, epoch, read_pos))
}
