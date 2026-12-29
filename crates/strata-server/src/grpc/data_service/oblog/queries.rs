//! Stateless `object` and `memory-object` query handlers (`Scan`, `GetMany`, `Snapshot`).

use std::collections::BTreeMap;
use std::ops::Bound;

use bytes::Bytes;
use strata_keys::decode_tuple;
use strata_node::cel::{CelMatch, CelProgram};
use strata_node::doc::{
    DocumentVersion, GetManyEntry, GetManyRequest, GetManyResult, MAX_GET_MANY_KEYS,
    MAX_SCAN_LIMIT, ScanMetrics, ScanPage, ScanRequest, StoredDocument,
};
use strata_node::oblog::WarmDocument;
use strata_proto::v1;
use strata_substrate::{Clock, Env, Epoch};
use tokio::sync::{mpsc, watch};
use tonic::{Response, Status};

use crate::grpc::convert::{stored_doc_to_proto, version_to_proto};
use crate::grpc::data_service::routing_guard::ensure_active_keyspace_for;
use crate::grpc::{
    ServerContext, StatelessRuntime, TrackedRpcContext, unauthenticated_status, wait_for_shutdown,
};

use super::helpers::{map_oblog_error, warm_to_stored};

async fn confirm_read_consistency(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    consistency: i32,
) -> Result<(), Status> {
    if consistency != v1::ReadConsistency::Eventual as i32 {
        stateless
            .epoch_checker
            .confirm(ctx.env.as_ref())
            .await
            .map_err(|e| map_oblog_error(&e))?;
    }
    Ok(())
}

pub(in crate::grpc::data_service) async fn oblog_scan(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    req: &ScanRequest,
    consistency: i32,
) -> Result<ScanPage, Status> {
    let started_ns = ctx.env.clock().now().0;
    let limit = if req.limit == 0 {
        100
    } else if req.limit > MAX_SCAN_LIMIT {
        return Err(Status::invalid_argument(format!(
            "scan limit {} exceeds maximum {MAX_SCAN_LIMIT}",
            req.limit
        )));
    } else {
        req.limit
    };
    let cel = req
        .filter_cel
        .as_deref()
        .map(CelProgram::compile)
        .transpose()
        .map_err(|e| Status::invalid_argument(format!("invalid filter_cel: {e}")))?;
    let now_us = ctx.env.clock().wall().0;

    let (matched, has_more, mut metrics, read_position) = if consistency
        == v1::ReadConsistency::Eventual as i32
        && let Some(follower_arc) = &stateless.follower
    {
        let f = follower_arc.lock().await;
        let (m, more, metrics) = scan_docs_map(f.documents(), req, cel.as_ref(), now_us, limit);
        (m, more, metrics, f.applied_position())
    } else {
        confirm_read_consistency(ctx, stateless, consistency).await?;
        let guard = stateless.owner.lock().await;
        if guard.is_stepped_down() {
            return Err(Status::unavailable("oblog owner stepped down"));
        }
        let (m, more, metrics) = scan_docs_map(guard.documents(), req, cel.as_ref(), now_us, limit);
        (m, more, metrics, guard.commit_index())
    };

    let next_page_token = has_more
        .then(|| matched.last().map(|d| d.key.clone()))
        .flatten();
    metrics.docs_returned = matched.len() as u64;
    metrics.execution_micros = ctx.env.clock().now().0.saturating_sub(started_ns) / 1_000;
    Ok(ScanPage {
        documents: matched,
        next_page_token,
        metrics,
        read_position,
    })
}

fn scan_docs_map(
    docs_map: &BTreeMap<Bytes, WarmDocument>,
    req: &ScanRequest,
    cel: Option<&CelProgram>,
    now_us: u64,
    limit: usize,
) -> (Vec<StoredDocument>, bool, ScanMetrics) {
    let mut metrics = ScanMetrics::default();
    let mut matched = Vec::with_capacity(limit.min(256));
    let mut has_more = false;
    let range_bounds = match (&req.page_token, req.reverse) {
        (Some(tok), false) => (Bound::Excluded(tok.clone()), Bound::Unbounded),
        (Some(tok), true) => (Bound::Unbounded, Bound::Excluded(tok.clone())),
        (None, _) => (Bound::Unbounded, Bound::Unbounded),
    };
    let iter: Box<dyn Iterator<Item = (&Bytes, &WarmDocument)> + '_> = if req.reverse {
        Box::new(docs_map.range(range_bounds).rev())
    } else {
        Box::new(docs_map.range(range_bounds))
    };
    for (k, warm) in iter {
        if !matches_scan_entry(k, warm, req, cel, now_us, &mut metrics) {
            continue;
        }
        if matched.len() == limit {
            has_more = true;
            break;
        }
        matched.push(warm_to_stored(k.clone(), warm));
    }
    (matched, has_more, metrics)
}

fn matches_scan_entry(
    k: &Bytes,
    warm: &WarmDocument,
    req: &ScanRequest,
    cel: Option<&CelProgram>,
    now_us: u64,
    metrics: &mut ScanMetrics,
) -> bool {
    if warm.expiry.is_expired(now_us) {
        return false;
    }
    metrics.keys_examined += 1;
    let Ok(tuple) = decode_tuple(k) else {
        return false;
    };
    if !req.pattern.matches_tuple(&tuple) {
        return false;
    }
    let Some(prog) = cel else {
        return true;
    };
    match prog.eval_bool(&warm.json, &tuple) {
        CelMatch::Matched => true,
        CelMatch::NotMatched => false,
        CelMatch::RuntimeError => {
            metrics.filter_errors += 1;
            false
        }
    }
}

pub(in crate::grpc::data_service) async fn oblog_get_many(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    req: &GetManyRequest,
    consistency: i32,
) -> Result<(GetManyResult, Epoch), Status> {
    if req.keys.len() > MAX_GET_MANY_KEYS {
        return Err(Status::invalid_argument(format!(
            "GetMany key count {} exceeds maximum {MAX_GET_MANY_KEYS}",
            req.keys.len()
        )));
    }
    let cel = req
        .filter_cel
        .as_deref()
        .map(CelProgram::compile)
        .transpose()
        .map_err(|e| Status::invalid_argument(format!("invalid filter_cel: {e}")))?;
    let now_us = ctx.env.clock().wall().0;

    let (found_docs, epoch, read_position) = if consistency == v1::ReadConsistency::Eventual as i32
        && let Some(follower_arc) = &stateless.follower
    {
        let f = follower_arc.lock().await;
        let docs = collect_requested_keys(f.documents(), &req.keys, now_us);
        (docs, f.applied_epoch(), f.applied_position())
    } else {
        confirm_read_consistency(ctx, stateless, consistency).await?;
        let guard = stateless.owner.lock().await;
        if guard.is_stepped_down() {
            return Err(Status::unavailable("oblog owner stepped down"));
        }
        let docs = collect_requested_keys(guard.documents(), &req.keys, now_us);
        (docs, guard.head().epoch, guard.commit_index())
    };

    let mut entries = Vec::with_capacity(found_docs.len());
    let mut filter_errors = 0_u64;
    for (idx, found) in found_docs.into_iter().enumerate() {
        let (document, filter_error) = eval_get_many_cel(found, cel.as_ref());
        if filter_error {
            filter_errors += 1;
        }
        entries.push(GetManyEntry {
            request_index: u32::try_from(idx).unwrap_or(u32::MAX),
            document,
            filter_error,
        });
    }
    Ok((
        GetManyResult {
            entries,
            read_position,
            filter_errors,
        },
        epoch,
    ))
}

fn collect_requested_keys(
    docs_map: &BTreeMap<Bytes, WarmDocument>,
    keys: &[Bytes],
    now_us: u64,
) -> Vec<Option<StoredDocument>> {
    keys.iter()
        .map(|key| {
            docs_map
                .get(key)
                .filter(|w| !w.expiry.is_expired(now_us))
                .map(|w| warm_to_stored(key.clone(), w))
        })
        .collect()
}

fn eval_get_many_cel(
    found: Option<StoredDocument>,
    cel: Option<&CelProgram>,
) -> (Option<StoredDocument>, bool) {
    match (found, cel) {
        (Some(doc), Some(prog)) => {
            if let Ok(tuple) = decode_tuple(&doc.key) {
                match prog.eval_bool(&doc.json, &tuple) {
                    CelMatch::Matched => (Some(doc), false),
                    CelMatch::NotMatched => (None, false),
                    CelMatch::RuntimeError => (None, true),
                }
            } else {
                (None, true)
            }
        }
        (doc, None) => (doc, false),
        (None, Some(_)) => (None, false),
    }
}

pub(in crate::grpc::data_service) async fn oblog_snapshot(
    tracked: TrackedRpcContext,
    stateless: StatelessRuntime,
    ns: String,
    ks: String,
    resume_after: Option<Bytes>,
    batch_size: usize,
    token_expires_at_s: Option<u64>,
) -> Result<Response<super::super::snapshot::SnapshotStream>, Status> {
    confirm_read_consistency(
        &tracked.ctx,
        &stateless,
        v1::ReadConsistency::Linearizable as i32,
    )
    .await?;
    let now_us = tracked.ctx.env.clock().wall().0;
    let (live, epoch, commit_pos) = {
        let guard = stateless.owner.lock().await;
        if guard.is_stepped_down() {
            return Err(Status::unavailable("oblog owner stepped down"));
        }
        let range = match &resume_after {
            Some(cur) => (Bound::Excluded(cur.clone()), Bound::Unbounded),
            None => (Bound::Unbounded, Bound::Unbounded),
        };
        let docs: Vec<StoredDocument> = guard
            .documents()
            .range(range)
            .filter(|(_, w)| !w.expiry.is_expired(now_us))
            .map(|(k, w)| warm_to_stored(k.clone(), w))
            .collect();
        (docs, guard.head().epoch, guard.commit_index())
    };
    let chunk_size = if batch_size == 0 {
        256
    } else {
        batch_size.min(1_000)
    };
    let snap_ver = DocumentVersion {
        epoch,
        position: commit_pos,
    };
    let (tx, rx) = mpsc::channel(32);
    tokio::spawn(async move {
        stream_oblog_snapshot_chunks(
            tracked,
            ns,
            ks,
            live,
            chunk_size,
            snap_ver,
            token_expires_at_s,
            tx,
        )
        .await;
    });
    Ok(Response::new(Box::pin(
        tokio_stream::wrappers::ReceiverStream::new(rx),
    )))
}

#[allow(clippy::too_many_arguments)]
async fn stream_oblog_snapshot_chunks(
    tracked: TrackedRpcContext,
    ns: String,
    ks: String,
    live: Vec<StoredDocument>,
    chunk_size: usize,
    snap_ver: DocumentVersion,
    token_expires_at_s: Option<u64>,
    tx: mpsc::Sender<Result<v1::SnapshotBatch, Status>>,
) {
    let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
    if !check_oblog_snapshot_active(&tracked, &ns, &ks, token_expires_at_s, &tx).await {
        return;
    }
    if live.is_empty() {
        let batch = v1::SnapshotBatch {
            documents: Vec::new(),
            snapshot_position: Some(version_to_proto(snap_ver)),
            resume_after: Bytes::new(),
            done: true,
        };
        let _ = send_batch_or_shutdown(&tx, batch, &mut shutdown_rx).await;
        return;
    }
    let total_chunks = live.len().div_ceil(chunk_size);
    for (idx, chunk) in live.chunks(chunk_size).enumerate() {
        if *shutdown_rx.borrow() || tx.is_closed() {
            return;
        }
        if !check_oblog_snapshot_active(&tracked, &ns, &ks, token_expires_at_s, &tx).await {
            return;
        }
        let mut proto_docs = Vec::with_capacity(chunk.len());
        for doc in chunk {
            match stored_doc_to_proto(doc.clone()) {
                Ok(d) => proto_docs.push(d),
                Err(status) => {
                    let _ = tx.try_send(Err(status));
                    return;
                }
            }
        }
        let batch = v1::SnapshotBatch {
            documents: proto_docs,
            snapshot_position: Some(version_to_proto(snap_ver)),
            resume_after: chunk.last().map_or_default(|d| d.key.clone()),
            done: idx + 1 == total_chunks,
        };
        if !send_batch_or_shutdown(&tx, batch, &mut shutdown_rx).await {
            return;
        }
    }
}

async fn check_oblog_snapshot_active(
    tracked: &TrackedRpcContext,
    ns: &str,
    ks: &str,
    token_expires_at_s: Option<u64>,
    tx: &mpsc::Sender<Result<v1::SnapshotBatch, Status>>,
) -> bool {
    if token_expires_at_s.is_some_and(|exp| tracked.ctx.now_unix_secs() > exp) {
        let _ = tx.try_send(Err(unauthenticated_status("bearer token expired")));
        return false;
    }
    if let Err(status) = ensure_active_keyspace_for(&tracked.ctx, ns, ks).await {
        let _ = tx.try_send(Err(status));
        return false;
    }
    true
}

async fn send_batch_or_shutdown(
    tx: &mpsc::Sender<Result<v1::SnapshotBatch, Status>>,
    batch: v1::SnapshotBatch,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            let _ = tx.try_send(Err(Status::unavailable("server shutting down")));
            false
        }
        res = tx.send(Ok(batch)) => res.is_ok(),
    }
}
