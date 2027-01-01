//! Stateless `object` and `memory-object` query handlers (`Scan`, `GetMany`, `Snapshot`)
//! reading transparently across both folded SST bases and active in-memory overlays.

use bytes::Bytes;
use strata_keys::decode_tuple;
use strata_node::cel::{CelMatch, CelProgram};
use strata_node::doc::{
    DocumentVersion, GetManyEntry, GetManyRequest, GetManyResult, MAX_GET_MANY_KEYS, ScanPage,
    ScanRequest, StoredDocument,
};
use strata_node::index::is_local_index_key;
use strata_proto::v1;
use strata_substrate::{Clock, Env, Epoch};
use tokio::sync::{mpsc, watch};
use tonic::{Response, Status};

use crate::grpc::convert::{stored_doc_to_proto, version_to_proto};
use crate::grpc::data_service::routing_guard::ensure_active_keyspace_for;
use crate::grpc::{
    ServerContext, StatelessRuntime, TrackedRpcContext, unauthenticated_status, wait_for_shutdown,
};

use super::helpers::{lock_oblog_owner_or_cancel, map_oblog_error, warm_to_stored};

async fn confirm_read_consistency(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    consistency: i32,
) -> Result<(), Status> {
    if consistency != v1::ReadConsistency::Eventual as i32 {
        let mut force_cancel = ctx.subscribe_force_cancel();
        super::super::run_store_op_or_cancel(
            &mut force_cancel,
            stateless.epoch_checker.confirm(ctx.env.as_ref()),
        )
        .await?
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
    confirm_read_consistency(ctx, stateless, consistency).await?;
    let now_us = ctx.env.clock().wall().0;
    let guard = lock_oblog_owner_or_cancel(ctx, stateless).await?;
    if guard.is_stepped_down() {
        return Err(Status::unavailable("oblog owner stepped down"));
    }
    let mut force_cancel = ctx.subscribe_force_cancel();
    super::super::run_store_op_or_cancel(
        &mut force_cancel,
        guard.scan_merged(ctx.env.as_ref(), req, now_us),
    )
    .await?
    .map_err(|e| map_oblog_error(&e))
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
        let mut f = follower_arc.lock().await;
        let mut docs = Vec::with_capacity(req.keys.len());
        for key in &req.keys {
            let found = f
                .get_eventual_merged(ctx.env.as_ref(), ctx.generation(), key)
                .await
                .map_err(|e| map_oblog_error(&e))?
                .filter(|w| !w.expiry.is_expired(now_us))
                .map(|w| warm_to_stored(key.clone(), &w));
            docs.push(found);
        }
        (docs, f.applied_epoch(), f.applied_position())
    } else {
        confirm_read_consistency(ctx, stateless, consistency).await?;
        let mut guard = lock_oblog_owner_or_cancel(ctx, stateless).await?;
        if guard.is_stepped_down() {
            return Err(Status::unavailable("oblog owner stepped down"));
        }
        let mut docs = Vec::with_capacity(req.keys.len());
        for key in &req.keys {
            let found = guard
                .get_document_merged(ctx.env.as_ref(), key)
                .await
                .map_err(|e| map_oblog_error(&e))?
                .filter(|w| !w.expiry.is_expired(now_us))
                .map(|w| warm_to_stored(key.clone(), &w));
            docs.push(found);
        }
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
    let snap_ver = {
        let guard = super::helpers::lock_oblog_owner_or_cancel(&tracked.ctx, &stateless).await?;
        if guard.is_stepped_down() {
            return Err(Status::unavailable("oblog owner stepped down"));
        }
        DocumentVersion {
            epoch: guard.head().epoch,
            position: guard.commit_index(),
        }
    };
    let chunk_size = if batch_size == 0 {
        256
    } else {
        batch_size.min(1_000)
    };
    let Ok(stream_permit) =
        std::sync::Arc::clone(&tracked.ctx.snapshot_streams).try_acquire_owned()
    else {
        return Err(Status::resource_exhausted(
            "maximum concurrent snapshot stream limit reached",
        ));
    };
    let (tx, rx) = mpsc::channel(32);
    tokio::spawn(async move {
        let _permit = stream_permit;
        stream_oblog_snapshot_chunks(
            tracked,
            stateless,
            ns,
            ks,
            resume_after,
            now_us,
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
    stateless: StatelessRuntime,
    ns: String,
    ks: String,
    mut cursor: Option<Bytes>,
    now_us: u64,
    chunk_size: usize,
    snap_ver: DocumentVersion,
    token_expires_at_s: Option<u64>,
    tx: mpsc::Sender<Result<v1::SnapshotBatch, Status>>,
) {
    let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
    loop {
        if *shutdown_rx.borrow() || tx.is_closed() {
            return;
        }
        if !check_oblog_snapshot_active(
            &tracked,
            &ns,
            &ks,
            token_expires_at_s,
            &tx,
            &mut shutdown_rx,
        )
        .await
        {
            return;
        }
        let page = match load_oblog_snapshot_page(
            &tracked.ctx,
            &stateless,
            cursor.clone(),
            chunk_size,
            now_us,
        )
        .await
        {
            Ok(p) => p,
            Err(status) => {
                let _ = send_snapshot_item_or_shutdown(&tx, Err(status), &mut shutdown_rx).await;
                return;
            }
        };
        let done = page.next_page_token.is_none();
        cursor = page.next_page_token;
        let mut proto_docs = Vec::with_capacity(page.documents.len());
        for doc in page.documents {
            if is_local_index_key(&doc.key) {
                continue;
            }
            match stored_doc_to_proto(doc) {
                Ok(d) => proto_docs.push(d),
                Err(status) => {
                    let _ =
                        send_snapshot_item_or_shutdown(&tx, Err(status), &mut shutdown_rx).await;
                    return;
                }
            }
        }
        let resume_after = cursor
            .clone()
            .or_else(|| proto_docs.last().map(|_| Bytes::new()))
            .unwrap_or_default();
        let batch = v1::SnapshotBatch {
            documents: proto_docs,
            snapshot_position: Some(version_to_proto(snap_ver)),
            resume_after,
            done,
        };
        if !send_snapshot_item_or_shutdown(&tx, Ok(batch), &mut shutdown_rx).await || done {
            return;
        }
    }
}

async fn load_oblog_snapshot_page(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    page_token: Option<Bytes>,
    limit: usize,
    now_us: u64,
) -> Result<strata_node::doc::ScanPage, Status> {
    let guard = super::helpers::lock_oblog_owner_or_cancel(ctx, stateless).await?;
    if guard.is_stepped_down() {
        return Err(Status::unavailable("oblog owner stepped down"));
    }
    let mut force_cancel = ctx.subscribe_force_cancel();
    super::super::run_store_op_or_cancel(
        &mut force_cancel,
        guard.scan_merged(
            ctx.env.as_ref(),
            &strata_node::doc::ScanRequest {
                pattern: strata_node::doc::ScanPattern::new(),
                limit,
                page_token,
                ..strata_node::doc::ScanRequest::default()
            },
            now_us,
        ),
    )
    .await?
    .map_err(|e| map_oblog_error(&e))
}

async fn check_oblog_snapshot_active(
    tracked: &TrackedRpcContext,
    ns: &str,
    ks: &str,
    token_expires_at_s: Option<u64>,
    tx: &mpsc::Sender<Result<v1::SnapshotBatch, Status>>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    if token_expires_at_s.is_some_and(|exp| tracked.ctx.now_unix_secs() > exp) {
        let _ = send_snapshot_item_or_shutdown(
            tx,
            Err(unauthenticated_status("bearer token expired")),
            shutdown_rx,
        )
        .await;
        return false;
    }
    if let Err(status) = ensure_active_keyspace_for(&tracked.ctx, ns, ks).await {
        let _ = send_snapshot_item_or_shutdown(tx, Err(status), shutdown_rx).await;
        return false;
    }
    true
}

async fn send_snapshot_item_or_shutdown(
    tx: &mpsc::Sender<Result<v1::SnapshotBatch, Status>>,
    item: Result<v1::SnapshotBatch, Status>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            let _ = tx.try_send(Err(Status::unavailable("server shutting down")));
            false
        }
        res = tx.send(item) => res.is_ok(),
    }
}
