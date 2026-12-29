//! `StrataData::Snapshot` server-streaming handler pinned to one consistent `snapshot_position`.

use std::pin::Pin;

use strata_proto::v1;
use strata_proto::validate::validate_snapshot_request;
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Response, Status};

use crate::grpc::convert::{ensure_hosted_keyspace, stored_doc_to_proto, version_to_proto};
use crate::grpc::{
    TrackedRpcContext, map_doc_error, map_proto_error, not_owner_status, unauthenticated_status,
    wait_for_shutdown,
};

use super::lock_owner_store_or_shutdown;

pub(super) type SnapshotStream =
    Pin<Box<dyn Stream<Item = Result<v1::SnapshotBatch, Status>> + Send + 'static>>;

const SNAPSHOT_CHANNEL_CAPACITY: usize = 32;

pub(super) fn snapshot_op(
    tracked: TrackedRpcContext,
    req: v1::SnapshotRequest,
    token_expires_at_s: Option<u64>,
) -> Result<Response<SnapshotStream>, Status> {
    validate_snapshot_request(&req).map_err(|e| map_proto_error(&e))?;
    ensure_hosted_keyspace(
        req.keyspace.as_ref(),
        &tracked.ctx.namespace,
        &tracked.ctx.keyspace,
    )?;
    if req.partition_id != tracked.ctx.partition_id {
        return Err(not_owner_status(
            String::new(),
            Vec::new(),
            format!(
                "partition {:?} is not hosted on this node",
                req.partition_id
            ),
        ));
    }

    let (tx, rx) = mpsc::channel(SNAPSHOT_CHANNEL_CAPACITY);
    let initial_resume = (!req.resume_after.is_empty()).then_some(req.resume_after);
    let batch_size = req.batch_size as usize;
    tokio::spawn(async move {
        stream_snapshot_pages(tracked, initial_resume, batch_size, token_expires_at_s, tx).await;
    });
    Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
}

async fn stream_snapshot_pages(
    tracked: TrackedRpcContext,
    mut resume_after: Option<bytes::Bytes>,
    batch_size: usize,
    token_expires_at_s: Option<u64>,
    tx: mpsc::Sender<Result<v1::SnapshotBatch, Status>>,
) {
    let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
    // Pin a single linearizable point-in-time cut once at stream open so every streamed page
    // observes the exact same `snapshot_position` without holding the owner lock across pages.
    let cut = {
        let mut guard = match lock_owner_store_or_shutdown(&tracked.ctx).await {
            Ok(g) => g,
            Err(status) => {
                let _ = tx.send(Err(status)).await;
                return;
            }
        };
        let cut_res = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => {
                let _ = tx.send(Err(Status::unavailable("server shutting down"))).await;
                return;
            }
            res = guard.capture_snapshot_cut(tracked.ctx.env.as_ref()) => res,
        };
        drop(guard);
        match cut_res {
            Ok(cut) => cut,
            Err(err) => {
                let _ = tx.send(Err(map_doc_error(&err))).await;
                return;
            }
        }
    };

    loop {
        if *shutdown_rx.borrow() || tx.is_closed() {
            return;
        }
        if token_expires_at_s.is_some_and(|exp| tracked.ctx.now_unix_secs() > exp) {
            let _ = tx
                .send(Err(unauthenticated_status("bearer token expired")))
                .await;
            return;
        }
        let page_res = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => {
                let _ = tx.send(Err(Status::unavailable("server shutting down"))).await;
                return;
            }
            res = cut.next_page(tracked.ctx.env.as_ref(), resume_after.clone(), batch_size) => res,
        };
        let page = match page_res {
            Ok(p) => p,
            Err(err) => {
                let _ = tx.send(Err(map_doc_error(&err))).await;
                return;
            }
        };
        let mut docs = Vec::with_capacity(page.documents.len());
        for doc in page.documents {
            match stored_doc_to_proto(doc) {
                Ok(proto) => docs.push(proto),
                Err(status) => {
                    let _ = tx.send(Err(status)).await;
                    return;
                }
            }
        }
        let next_resume = page.resume_after;
        let done = page.done;
        let batch = v1::SnapshotBatch {
            documents: docs,
            snapshot_position: Some(version_to_proto(page.snapshot_position)),
            resume_after: next_resume.clone().unwrap_or_default(),
            done,
        };
        if tx.send(Ok(batch)).await.is_err() || done {
            return;
        }
        resume_after = next_resume;
    }
}
