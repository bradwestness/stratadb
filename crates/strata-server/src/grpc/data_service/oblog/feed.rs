//! Live `StrataFeed::Subscribe` streaming over stateless [`strata_node::oblog::OblogOwner`] frames.

use std::time::Duration;

use strata_node::catalog::{CatalogError, FeedImagePolicy};
use strata_node::doc::{CommittedMutation, DeleteReason, DocLogRecord, DocumentVersion};
use strata_node::feed::{FeedChange, FeedChangeKind, FeedCursor, FeedItem, FeedStart};
use strata_node::oblog::CommittedOblogFrame;
use strata_node::repl::StleKind;
use strata_proto::v1;
use strata_substrate::{Clock, Env, LogPosition};
use tokio::sync::{mpsc, watch};
use tonic::Status;

use crate::grpc::data_service::routing_guard::ensure_active_keyspace_for;
use crate::grpc::feed_proto::feed_item_to_proto;
use crate::grpc::{
    ServerContext, StatelessRuntime, map_catalog_error, position_expired_status,
    unauthenticated_status, wait_for_shutdown,
};

const OBLOG_LIVENESS_POLL_INTERVAL: Duration = Duration::from_millis(200);
const OBLOG_CATALOG_CHECK_INTERVAL_NS: u64 = 1_000_000_000;

/// Configuration passed into [`run_oblog_subscribe_loop`].
pub(crate) struct OblogSubscribeConfig<'a> {
    pub(crate) namespace: &'a str,
    pub(crate) keyspace: &'a str,
    pub(crate) partition_id: &'a str,
    pub(crate) start: FeedStart,
    pub(crate) feed_images: FeedImagePolicy,
    pub(crate) token_expires_at_s: Option<u64>,
    pub(crate) emit_batch_boundary_heartbeat: bool,
}

/// Streams committed frames from a stateless `OblogOwner` into a `StrataFeed::Subscribe` channel,
/// enforcing AC-06 token expiry, keyspace drop termination, owner step-down, and bounded shutdown.
pub(crate) async fn run_oblog_subscribe_loop(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    cfg: OblogSubscribeConfig<'_>,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) {
    let mut last_catalog_check_ns = ctx.env.clock().now().0;
    if !check_oblog_stream_active(
        ctx,
        stateless,
        &cfg,
        &mut last_catalog_check_ns,
        shutdown_rx,
        tx,
    )
    .await
    {
        return;
    }
    let Some((initial_frames, mut live_rx, mut last_pos)) =
        init_oblog_subscribe(ctx, stateless, &cfg, shutdown_rx, tx).await
    else {
        return;
    };
    if !emit_oblog_frame_slice(ctx, &cfg, &initial_frames, &mut last_pos, shutdown_rx, tx).await {
        return;
    }
    loop {
        if *shutdown_rx.borrow() || tx.is_closed() {
            return;
        }
        if !check_oblog_stream_active(
            ctx,
            stateless,
            &cfg,
            &mut last_catalog_check_ns,
            shutdown_rx,
            tx,
        )
        .await
        {
            return;
        }
        tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown_rx) => return,
            () = tx.closed() => return,
            () = tokio::time::sleep(OBLOG_LIVENESS_POLL_INTERVAL) => {}
            recv_res = live_rx.recv() => {
                if !handle_oblog_broadcast(
                    ctx,
                    stateless,
                    &cfg,
                    recv_res,
                    &mut last_pos,
                    shutdown_rx,
                    tx,
                )
                .await
                {
                    return;
                }
            }
        }
    }
}

async fn check_oblog_stream_active(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    cfg: &OblogSubscribeConfig<'_>,
    last_catalog_check_ns: &mut u64,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) -> bool {
    if is_token_expired(ctx, cfg.token_expires_at_s) {
        let _ = send_item_or_shutdown(
            tx,
            Err(unauthenticated_status("bearer token expired")),
            shutdown_rx,
        )
        .await;
        return false;
    }
    if let Some(purge_after_ms) = ctx
        .partitions
        .cached_drop_state(cfg.namespace, cfg.keyspace)
        .await
    {
        let err = map_catalog_error(&CatalogError::KeyspaceDropped {
            namespace: cfg.namespace.to_owned(),
            keyspace: cfg.keyspace.to_owned(),
            purge_after_ms,
        });
        let _ = send_item_or_shutdown(tx, Err(err), shutdown_rx).await;
        return false;
    }
    if stateless.owner.lock().await.is_stepped_down() {
        let _ = send_item_or_shutdown(
            tx,
            Err(Status::unavailable("oblog owner stepped down")),
            shutdown_rx,
        )
        .await;
        return false;
    }
    let now_ns = ctx.env.clock().now().0;
    if now_ns.saturating_sub(*last_catalog_check_ns) >= OBLOG_CATALOG_CHECK_INTERVAL_NS {
        *last_catalog_check_ns = now_ns;
        if let Err(status) = ensure_active_keyspace_for(ctx, cfg.namespace, cfg.keyspace).await {
            let _ = send_item_or_shutdown(tx, Err(status), shutdown_rx).await;
            return false;
        }
    }
    true
}

fn is_token_expired(ctx: &ServerContext, expires_at_s: Option<u64>) -> bool {
    expires_at_s.is_some_and(|exp_s| ctx.now_unix_secs() > exp_s)
}

async fn send_item_or_shutdown(
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
    item: Result<v1::SubscribeItem, Status>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => false,
        res = tx.send(item) => res.is_ok(),
    }
}

async fn init_oblog_subscribe(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    cfg: &OblogSubscribeConfig<'_>,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) -> Option<(
    Vec<CommittedOblogFrame>,
    tokio::sync::broadcast::Receiver<CommittedOblogFrame>,
    LogPosition,
)> {
    let guard = stateless.owner.lock().await;
    if guard.is_stepped_down() {
        let _ = send_item_or_shutdown(
            tx,
            Err(Status::unavailable("oblog owner stepped down")),
            shutdown_rx,
        )
        .await;
        return None;
    }
    let after_pos = match cfg.start {
        FeedStart::Beginning => LogPosition(0),
        FeedStart::Latest => guard.commit_index(),
        FeedStart::AfterPosition(pos) => pos,
    };
    if let Some(hooks) = ctx.test_hooks()
        && let Some(&min_pos) = hooks.snapshot().expire_before.get(cfg.partition_id)
        && after_pos.0 < min_pos
    {
        let err = position_expired_status(
            min_pos,
            format!(
                "position {} expired before watermark {min_pos}",
                after_pos.0
            ),
        );
        let _ = send_item_or_shutdown(tx, Err(err), shutdown_rx).await;
        return None;
    }
    let next_from = LogPosition(after_pos.0.saturating_add(1));
    let frames = guard.committed_frames_from(next_from);
    let rx = guard.subscribe_committed();
    Some((frames, rx, after_pos))
}

async fn emit_oblog_frame_slice(
    ctx: &ServerContext,
    cfg: &OblogSubscribeConfig<'_>,
    frames: &[CommittedOblogFrame],
    last_pos: &mut LogPosition,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) -> bool {
    for frame in frames {
        if !emit_oblog_frame(ctx, cfg, frame, last_pos, shutdown_rx, tx).await {
            return false;
        }
    }
    true
}

async fn handle_oblog_broadcast(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    cfg: &OblogSubscribeConfig<'_>,
    res: Result<CommittedOblogFrame, tokio::sync::broadcast::error::RecvError>,
    last_pos: &mut LogPosition,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) -> bool {
    match res {
        Ok(frame) => emit_oblog_frame(ctx, cfg, &frame, last_pos, shutdown_rx, tx).await,
        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
            let catchup = {
                let guard = stateless.owner.lock().await;
                if guard.is_stepped_down() {
                    None
                } else {
                    Some(guard.committed_frames_from(LogPosition(last_pos.0.saturating_add(1))))
                }
            };
            let Some(catchup) = catchup else {
                let _ = send_item_or_shutdown(
                    tx,
                    Err(Status::unavailable("oblog owner stepped down")),
                    shutdown_rx,
                )
                .await;
                return false;
            };
            emit_oblog_frame_slice(ctx, cfg, &catchup, last_pos, shutdown_rx, tx).await
        }
        Err(tokio::sync::broadcast::error::RecvError::Closed) => false,
    }
}

async fn emit_oblog_frame(
    ctx: &ServerContext,
    cfg: &OblogSubscribeConfig<'_>,
    frame: &CommittedOblogFrame,
    last_pos: &mut LogPosition,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) -> bool {
    if frame.position <= *last_pos {
        return true;
    }
    *last_pos = frame.position;
    if frame.kind != StleKind::Write {
        return true;
    }
    let Ok(record) = DocLogRecord::decode(&frame.payload) else {
        return true;
    };
    let ver = DocumentVersion {
        epoch: frame.epoch,
        position: frame.position,
    };
    let cursor = FeedCursor {
        partition_id: cfg.partition_id.to_owned(),
        epoch: frame.epoch,
        position: frame.position,
    };
    let mut seq = 0_u32;
    let mut emitted_any = false;
    for m in record.mutations {
        if is_token_expired(ctx, cfg.token_expires_at_s) {
            let _ = send_item_or_shutdown(
                tx,
                Err(unauthenticated_status("bearer token expired")),
                shutdown_rx,
            )
            .await;
            return false;
        }
        let Some(item) = mutation_to_feed_item(
            m,
            cfg.feed_images,
            cursor.clone(),
            seq,
            record.updated_at_micros,
            ver,
        ) else {
            seq = seq.saturating_add(1);
            continue;
        };
        seq = seq.saturating_add(1);
        let proto = feed_item_to_proto(item);
        if !send_item_or_shutdown(tx, Ok(proto), shutdown_rx).await {
            return false;
        }
        emitted_any = true;
    }
    if cfg.emit_batch_boundary_heartbeat && emitted_any {
        let hb = feed_item_to_proto(FeedItem::Heartbeat(cursor));
        if !send_item_or_shutdown(tx, Ok(hb), shutdown_rx).await {
            return false;
        }
    }
    true
}

/// Decodes one committed stateless [`CommittedOblogFrame`] into ordered [`FeedChange`]s
/// with full `NewAndOld` before/after images (used by stateless `RestoreToPoint`).
pub(crate) fn decode_oblog_frame_changes(
    partition_id: &str,
    frame: &CommittedOblogFrame,
) -> Vec<FeedChange> {
    if frame.kind != StleKind::Write {
        return Vec::new();
    }
    let Ok(record) = DocLogRecord::decode(&frame.payload) else {
        return Vec::new();
    };
    let cursor = FeedCursor {
        partition_id: partition_id.to_owned(),
        epoch: frame.epoch,
        position: frame.position,
    };
    let ver = DocumentVersion {
        epoch: frame.epoch,
        position: frame.position,
    };
    let mut out = Vec::with_capacity(record.mutations.len());
    for (idx, m) in record.mutations.into_iter().enumerate() {
        let op_index = u32::try_from(idx).unwrap_or(u32::MAX);
        if let Some(FeedItem::Change(ch)) = mutation_to_feed_item(
            m,
            FeedImagePolicy::NewAndOld,
            cursor.clone(),
            op_index,
            record.updated_at_micros,
            ver,
        ) {
            out.push(ch);
        }
    }
    out
}

fn mutation_to_feed_item(
    m: CommittedMutation,
    feed_images: FeedImagePolicy,
    cursor: FeedCursor,
    op_index: u32,
    committed_at_micros: i64,
    ver: DocumentVersion,
) -> Option<FeedItem> {
    match m {
        CommittedMutation::Put {
            key,
            new_json,
            previous,
            expiry,
        } => {
            let previous_expiry = previous.as_ref().map_or_default(|p| p.expiry);
            let old_json = match feed_images {
                FeedImagePolicy::NewAndOld => previous.map(|p| p.json),
                FeedImagePolicy::New => None,
            };
            Some(FeedItem::Change(FeedChange {
                cursor,
                op_index,
                committed_at_micros,
                key,
                previous_expiry,
                kind: FeedChangeKind::Upsert {
                    new_json,
                    old_json,
                    version: ver,
                    expiry,
                },
            }))
        }
        CommittedMutation::Patch {
            key,
            new_json,
            previous,
            expiry,
        } => {
            let previous_expiry = previous.expiry;
            let old_json = match feed_images {
                FeedImagePolicy::NewAndOld => Some(previous.json),
                FeedImagePolicy::New => None,
            };
            Some(FeedItem::Change(FeedChange {
                cursor,
                op_index,
                committed_at_micros,
                key,
                previous_expiry,
                kind: FeedChangeKind::Upsert {
                    new_json,
                    old_json,
                    version: ver,
                    expiry,
                },
            }))
        }
        CommittedMutation::Delete {
            key,
            previous,
            reason,
        } => Some(FeedItem::Change(FeedChange {
            cursor,
            op_index,
            committed_at_micros,
            key,
            previous_expiry: previous.expiry,
            kind: FeedChangeKind::Delete {
                old_json: previous.json,
                version: ver,
                reason: if reason == DeleteReason::Expired {
                    DeleteReason::Expired
                } else {
                    reason
                },
            },
        })),
        CommittedMutation::NoopDelete { .. } => None,
    }
}
