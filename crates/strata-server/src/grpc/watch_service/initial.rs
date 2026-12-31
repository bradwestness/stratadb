//! Gap-free initial snapshot emission for `StrataFeed::Watch` across full-tier, dynamic,
//! and stateless `oblog` partitions.

use std::sync::Arc;

use strata_keys::decode_tuple;
use strata_node::doc::StoredDocument;
use strata_node::query::watch::matches_initial_watch;
use strata_proto::v1;
use strata_substrate::{Env, LogPosition};
use tokio::sync::{mpsc, watch};
use tonic::Status;

use crate::grpc::data_service::oblog::map_oblog_error;
use crate::grpc::data_service::snapshot::{PinnedSnapshotCut, capture_cut};
use crate::grpc::partitions::MountedPartition;
use crate::grpc::{
    ServerContext, StatelessRuntime, TrackedRpcContext, map_doc_error, unauthenticated_status,
    wait_for_shutdown,
};

use super::{WatchConfig, send_watch_error, send_watch_item};

const WATCH_SNAPSHOT_BATCH_SIZE: usize = 256;

pub(super) async fn emit_initial_snapshot(
    tracked: &TrackedRpcContext,
    cfg: &WatchConfig,
    dynamic_part: Option<&Arc<MountedPartition>>,
    initial_cut: Option<PinnedSnapshotCut>,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::WatchItem, Status>>,
) -> Option<LogPosition> {
    let cut_pos = if let Some(cut) = initial_cut {
        emit_cut_for_partition(tracked, dynamic_part, cut, cfg, shutdown_rx, tx).await?
    } else if let Some(stateless) = dynamic_part.and_then(|p| p.as_stateless().cloned()) {
        emit_oblog_initial(tracked, &stateless, cfg, shutdown_rx, tx).await?
    } else if dynamic_part.is_none()
        && let Some(stateless) = tracked.ctx.stateless.read().await.clone()
    {
        emit_oblog_initial(tracked, &stateless, cfg, shutdown_rx, tx).await?
    } else {
        let cut = match capture_cut(tracked, dynamic_part, shutdown_rx).await {
            Ok(c) => c,
            Err(status) => {
                send_watch_error(tx, status, shutdown_rx).await;
                return None;
            }
        };
        emit_cut_for_partition(tracked, dynamic_part, cut, cfg, shutdown_rx, tx).await?
    };

    let done_item = v1::WatchItem {
        item: Some(v1::watch_item::Item::InitialSyncComplete(true)),
    };
    send_watch_item(tx, Ok(done_item), shutdown_rx)
        .await
        .then_some(cut_pos)
}

async fn emit_cut_for_partition(
    tracked: &TrackedRpcContext,
    dynamic_part: Option<&Arc<MountedPartition>>,
    cut: PinnedSnapshotCut,
    cfg: &WatchConfig,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::WatchItem, Status>>,
) -> Option<LogPosition> {
    if let Some((env, _, _)) = dynamic_part.and_then(|p| p.as_full()) {
        emit_store_initial_from_cut(&tracked.ctx, env.as_ref(), &cut, cfg, shutdown_rx, tx).await
    } else {
        emit_store_initial_from_cut(
            &tracked.ctx,
            tracked.ctx.env.as_ref(),
            &cut,
            cfg,
            shutdown_rx,
            tx,
        )
        .await
    }
}

async fn emit_store_initial_from_cut<E: Env>(
    ctx: &ServerContext,
    env: &E,
    pinned: &PinnedSnapshotCut,
    cfg: &WatchConfig,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::WatchItem, Status>>,
) -> Option<LogPosition> {
    let cut = &pinned.cut;
    let mut resume = None;
    loop {
        if check_watch_token_expired(ctx, cfg.token_expires_at_s, shutdown_rx, tx).await {
            return None;
        }
        let page_res = tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown_rx) => return None,
            res = cut.next_page(env, resume.clone(), WATCH_SNAPSHOT_BATCH_SIZE) => res,
        };
        let page = match page_res {
            Ok(p) => p,
            Err(err) => {
                send_watch_error(tx, map_doc_error(&err), shutdown_rx).await;
                return None;
            }
        };
        let snap_pos = page.snapshot_position.position;
        let snap_epoch = page.snapshot_position.epoch.0;
        for doc in page.documents {
            if check_watch_token_expired(ctx, cfg.token_expires_at_s, shutdown_rx, tx).await {
                return None;
            }
            if !emit_initial_doc(
                doc,
                &cfg.partition_id,
                snap_epoch,
                snap_pos.0,
                cfg,
                shutdown_rx,
                tx,
            )
            .await
            {
                return None;
            }
        }
        if page.done {
            return Some(snap_pos);
        }
        resume = page.resume_after;
    }
}

async fn emit_oblog_initial(
    tracked: &TrackedRpcContext,
    stateless: &StatelessRuntime,
    cfg: &WatchConfig,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::WatchItem, Status>>,
) -> Option<LogPosition> {
    let confirm_res = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => return None,
        res = stateless.epoch_checker.confirm(tracked.ctx.env.as_ref()) => res,
    };
    if let Err(err) = confirm_res {
        send_watch_error(tx, map_oblog_error(&err), shutdown_rx).await;
        return None;
    }
    let now_us = strata_substrate::Clock::wall(tracked.ctx.env.clock()).0;
    let snapshot = {
        let guard = stateless.owner.lock().await;
        if guard.is_stepped_down() {
            None
        } else {
            let merged = match guard
                .scan_range_docs_merged(tracked.ctx.env.as_ref(), &[], &[])
                .await
            {
                Ok(m) => m,
                Err(err) => {
                    drop(guard);
                    send_watch_error(tx, map_oblog_error(&err), shutdown_rx).await;
                    return None;
                }
            };
            let list: Vec<StoredDocument> = merged
                .iter()
                .filter(|(k, w)| {
                    !w.expiry.is_expired(now_us)
                        && decode_tuple(k).is_ok_and(|tuple| {
                            matches_initial_watch(
                                &cfg.pattern,
                                cfg.filter.as_ref(),
                                &tuple,
                                &w.json,
                            )
                        })
                })
                .map(|(k, w)| StoredDocument {
                    key: k.clone(),
                    json: w.json.clone(),
                    version: strata_node::doc::DocumentVersion {
                        epoch: w.epoch,
                        position: w.position,
                    },
                    updated_at_micros: w.updated_at_micros,
                    expiry: w.expiry,
                })
                .collect();
            Some((list, guard.head().epoch.0, guard.commit_index()))
        }
    };
    let Some((docs, epoch, cut_pos)) = snapshot else {
        send_watch_error(
            tx,
            Status::unavailable("oblog owner stepped down"),
            shutdown_rx,
        )
        .await;
        return None;
    };
    for doc in docs {
        if check_watch_token_expired(&tracked.ctx, cfg.token_expires_at_s, shutdown_rx, tx).await {
            return None;
        }
        if !emit_initial_doc(
            doc,
            &cfg.partition_id,
            epoch,
            cut_pos.0,
            cfg,
            shutdown_rx,
            tx,
        )
        .await
        {
            return None;
        }
    }
    Some(cut_pos)
}

async fn emit_initial_doc(
    doc: StoredDocument,
    partition_id: &str,
    epoch: u64,
    position: u64,
    cfg: &WatchConfig,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::WatchItem, Status>>,
) -> bool {
    let Ok(tuple) = decode_tuple(&doc.key) else {
        return true;
    };
    if !matches_initial_watch(&cfg.pattern, cfg.filter.as_ref(), &tuple, &doc.json) {
        return true;
    }
    let proto_key = crate::grpc::convert::encoded_bytes_to_tuple_key(&doc.key).ok();
    let event = v1::WatchEvent {
        transition: v1::WatchTransition::Entered as i32,
        cursor: Some(v1::FeedCursor {
            partition_id: partition_id.to_owned(),
            epoch,
            position,
        }),
        key: proto_key,
        encoded_key: doc.key,
        committed_at_micros: doc.updated_at_micros,
        old_json: None,
        new_json: Some(doc.json),
        version: Some(crate::grpc::convert::version_to_proto(doc.version)),
    };
    let item = v1::WatchItem {
        item: Some(v1::watch_item::Item::Event(event)),
    };
    send_watch_item(tx, Ok(item), shutdown_rx).await
}

async fn check_watch_token_expired(
    ctx: &ServerContext,
    token_expires_at_s: Option<u64>,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::WatchItem, Status>>,
) -> bool {
    if token_expires_at_s.is_some_and(|exp| ctx.now_unix_secs() > exp) {
        send_watch_error(
            tx,
            unauthenticated_status("bearer token expired"),
            shutdown_rx,
        )
        .await;
        return true;
    }
    false
}
