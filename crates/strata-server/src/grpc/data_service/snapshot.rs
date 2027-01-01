//! `StrataData::Snapshot` server-streaming handler pinned to one consistent `snapshot_position`.

use std::num::NonZeroU64;
use std::pin::Pin;
use std::sync::Arc;

use strata_node::catalog::load_latest_routing;
use strata_node::coord::PartitionState;
use strata_node::doc::FrozenSnapshotCut;
use strata_proto::v1;
use strata_proto::validate::validate_snapshot_request;
use strata_substrate::Env;
use tokio::sync::{mpsc, watch};
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Response, Status};

use crate::grpc::admin_service::catalog_ops::routing_table_to_proto_partitions;
use crate::grpc::convert::{ensure_hosted_keyspace, stored_doc_to_proto, version_to_proto};
use crate::grpc::partitions::MountedPartition;
use crate::grpc::snapshot_pins::SnapshotPinGuard;
use crate::grpc::{
    TrackedRpcContext, map_doc_error, map_proto_error, moved_status, not_owner_status,
    unauthenticated_status, wait_for_shutdown,
};

use super::lock_owner_store_or_shutdown;
use super::routing_guard::{build_moved_status_for, ensure_active_keyspace_for};

pub(super) type SnapshotStream =
    Pin<Box<dyn Stream<Item = Result<v1::SnapshotBatch, Status>> + Send + 'static>>;

const SNAPSHOT_CHANNEL_CAPACITY: usize = 32;

/// Frozen point-in-time snapshot cut paired with an RAII manifest pin protecting its SST base
/// from concurrent garbage collection until the stream finishes (`I10`).
pub(in crate::grpc) struct PinnedSnapshotCut {
    pub(in crate::grpc) cut: FrozenSnapshotCut,
    _pin: Option<SnapshotPinGuard>,
}

pub(super) async fn snapshot_op(
    tracked: TrackedRpcContext,
    ns: String,
    ks: String,
    req: v1::SnapshotRequest,
    token_expires_at_s: Option<u64>,
) -> Result<Response<SnapshotStream>, Status> {
    validate_snapshot_request(&req).map_err(|e| map_proto_error(&e))?;
    let dynamic_part = tracked.ctx.partitions.find_by_id(&req.partition_id).await;
    if let Some(ref part) = dynamic_part {
        if part.namespace != ns || part.keyspace != ks {
            return Err(not_owner_status(
                String::new(),
                Vec::new(),
                format!(
                    "partition {:?} does not belong to {ns}/{ks}",
                    req.partition_id
                ),
            ));
        }
    } else if ns != tracked.ctx.namespace
        || ks != tracked.ctx.keyspace
        || req.partition_id != tracked.ctx.partition_id
    {
        if let Some(moved) = try_catalog_moved_status(&tracked, &ns, &ks, &req.partition_id).await?
        {
            return Err(moved);
        }
        ensure_hosted_keyspace(
            req.keyspace.as_ref(),
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
        )?;
        return Err(not_owner_status(
            String::new(),
            Vec::new(),
            format!(
                "partition {:?} is not hosted on this node",
                req.partition_id
            ),
        ));
    }

    let initial_resume = (!req.resume_after.is_empty()).then_some(req.resume_after);
    let batch_size = req.batch_size as usize;
    let maybe_stateless = if let Some(ref part) = dynamic_part {
        part.as_stateless().cloned()
    } else {
        tracked.ctx.stateless.read().await.clone()
    };
    if let Some(stateless) = maybe_stateless {
        return super::oblog::queries::oblog_snapshot(
            tracked,
            stateless,
            ns,
            ks,
            initial_resume,
            batch_size,
            token_expires_at_s,
        )
        .await;
    }
    let Ok(stream_permit) = Arc::clone(&tracked.ctx.snapshot_streams).try_acquire_owned() else {
        return Err(Status::resource_exhausted(
            "maximum concurrent snapshot stream limit reached",
        ));
    };
    let (tx, rx) = mpsc::channel(SNAPSHOT_CHANNEL_CAPACITY);
    tokio::spawn(async move {
        let _permit = stream_permit;
        stream_snapshot_pages(
            tracked,
            ns,
            ks,
            dynamic_part,
            initial_resume,
            batch_size,
            token_expires_at_s,
            tx,
        )
        .await;
    });
    Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
}

pub(in crate::grpc) async fn try_catalog_moved_status(
    tracked: &TrackedRpcContext,
    ns: &str,
    ks: &str,
    partition_id: &str,
) -> Result<Option<Status>, Status> {
    let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
    let loaded = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = load_latest_routing(
            tracked.ctx.env.primary_store(),
            tracked.ctx.generation(),
            ns,
            ks,
        ) => {
            res.ok().map(|(table, _)| table)
        }
    };
    let Some(table) = loaded else {
        return Ok(None);
    };
    let routes = routing_table_to_proto_partitions(&tracked.ctx, &table).unwrap_or_default();
    Ok(Some(moved_status(
        table.version.get(),
        routes,
        format!("partition {partition_id:?} in {ns}/{ks} is not hosted on this node"),
    )))
}

pub(in crate::grpc) async fn capture_cut(
    tracked: &TrackedRpcContext,
    dynamic_part: Option<&Arc<MountedPartition>>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<PinnedSnapshotCut, Status> {
    if let Some(part) = dynamic_part {
        if *shutdown_rx.borrow() {
            return Err(Status::unavailable("server shutting down"));
        }
        let Some((env, _, store_arc)) = part.as_full() else {
            return Err(Status::internal(format!(
                "partition {} is stateless, expected Full snapshot store",
                part.partition_id
            )));
        };
        let mut guard = tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown_rx) => {
                return Err(Status::unavailable("server shutting down"));
            }
            guard = store_arc.lock() => guard,
        };
        if tracked.ctx.is_shutting_down() {
            return Err(Status::unavailable("server shutting down"));
        }
        if guard.owner().head().state == PartitionState::Split || guard.owner().is_stepped_down() {
            let head = guard.owner().head().clone();
            drop(guard);
            return Err(build_moved_status_for(
                &tracked.ctx,
                &part.namespace,
                &part.keyspace,
                &head,
            )
            .await);
        }
        let cut = tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown_rx) => {
                return Err(Status::unavailable("server shutting down"));
            }
            res = guard.capture_snapshot_cut(env.as_ref()) => {
                res.map_err(|e| map_doc_error(&e))?
            }
        };
        let head_gen = NonZeroU64::new(guard.owner().head().generation)
            .unwrap_or_else(|| tracked.ctx.generation());
        let pin = tracked.ctx.snapshot_pins.pin_manifest(
            head_gen,
            &part.partition_id,
            cut.base_manifest_version(),
        );
        return Ok(PinnedSnapshotCut { cut, _pin: pin });
    }
    let mut guard = lock_owner_store_or_shutdown(&tracked.ctx).await?;
    if guard.owner().head().state == PartitionState::Split || guard.owner().is_stepped_down() {
        let head = guard.owner().head().clone();
        drop(guard);
        return Err(build_moved_status_for(
            &tracked.ctx,
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
            &head,
        )
        .await);
    }
    let cut = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = guard.capture_snapshot_cut(tracked.ctx.env.as_ref()) => {
            res.map_err(|e| map_doc_error(&e))?
        }
    };
    let head_gen = NonZeroU64::new(guard.owner().head().generation)
        .unwrap_or_else(|| tracked.ctx.generation());
    let pin = tracked.ctx.snapshot_pins.pin_manifest(
        head_gen,
        &tracked.ctx.partition_id,
        cut.base_manifest_version(),
    );
    Ok(PinnedSnapshotCut { cut, _pin: pin })
}

#[allow(clippy::too_many_arguments)]
async fn stream_snapshot_pages(
    tracked: TrackedRpcContext,
    ns: String,
    ks: String,
    dynamic_part: Option<Arc<MountedPartition>>,
    mut resume_after: Option<bytes::Bytes>,
    batch_size: usize,
    token_expires_at_s: Option<u64>,
    tx: mpsc::Sender<Result<v1::SnapshotBatch, Status>>,
) {
    let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
    let pinned = match capture_cut(&tracked, dynamic_part.as_ref(), &mut shutdown_rx).await {
        Ok(pinned) => pinned,
        Err(status) => {
            let _ = tx.try_send(Err(status));
            return;
        }
    };
    let cut = &pinned.cut;

    loop {
        if *shutdown_rx.borrow() || tx.is_closed() {
            return;
        }
        if !check_snapshot_active(
            &tracked,
            &ns,
            &ks,
            dynamic_part.as_ref(),
            token_expires_at_s,
            &tx,
        )
        .await
        {
            return;
        }
        let page_res = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => {
                let _ = tx.try_send(Err(Status::unavailable("server shutting down")));
                return;
            }
            res = cut.next_page(tracked.ctx.env.as_ref(), resume_after.clone(), batch_size) => res,
        };
        let page = match page_res {
            Ok(p) => p,
            Err(err) => {
                let _ = tx.try_send(Err(map_doc_error(&err)));
                return;
            }
        };
        let mut docs = Vec::with_capacity(page.documents.len());
        for doc in page.documents {
            match stored_doc_to_proto(doc) {
                Ok(proto) => docs.push(proto),
                Err(status) => {
                    let _ = tx.try_send(Err(status));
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
        if !send_snapshot_batch(&tx, batch, &mut shutdown_rx).await || done {
            return;
        }
        resume_after = next_resume;
    }
}

async fn check_snapshot_active(
    tracked: &TrackedRpcContext,
    ns: &str,
    ks: &str,
    dynamic_part: Option<&Arc<MountedPartition>>,
    token_expires_at_s: Option<u64>,
    tx: &mpsc::Sender<Result<v1::SnapshotBatch, Status>>,
) -> bool {
    if token_expires_at_s.is_some_and(|exp| tracked.ctx.now_unix_secs() > exp) {
        let _ = tx.try_send(Err(unauthenticated_status("bearer token expired")));
        return false;
    }
    if let Some(part) = dynamic_part
        && !tracked
            .ctx
            .partitions
            .is_same_mount(&part.partition_id, part)
            .await
    {
        let _ = tx.try_send(Err(Status::not_found("keyspace unmounted or purged")));
        return false;
    }
    if let Err(status) = ensure_active_keyspace_for(&tracked.ctx, ns, ks).await {
        let _ = tx.try_send(Err(status));
        return false;
    }
    true
}

async fn send_snapshot_batch(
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
