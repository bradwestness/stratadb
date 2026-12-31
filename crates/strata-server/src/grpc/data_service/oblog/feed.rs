//! Live `StrataFeed::Subscribe` streaming over stateless [`strata_node::oblog::OblogOwner`] frames.

use std::time::Duration;

pub(crate) use super::feed_decode::decode_oblog_frame_changes;
use super::feed_decode::mutation_to_feed_item;

use strata_node::catalog::{CatalogError, FeedImagePolicy};
use strata_node::doc::{DocLogRecord, DocumentVersion};
use strata_node::feed::{FeedCursor, FeedItem, FeedStart, LineageEvent};
use strata_node::oblog::CommittedOblogFrame;
use strata_node::repl::{LogRecord, StleKind};
use strata_proto::v1;
use strata_substrate::{Clock, Env, Epoch, LogPosition};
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
const OBLOG_HEARTBEAT_INTERVAL_NS: u64 = 1_000_000_000;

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
    let mut last_activity_ns = last_catalog_check_ns;
    if !check_oblog_stream_active(
        ctx,
        stateless,
        &cfg,
        LogPosition(0),
        &mut last_catalog_check_ns,
        shutdown_rx,
        tx,
    )
    .await
    {
        return;
    }
    let Some((initial_frames, mut live_rx, mut last_pos, mut last_epoch)) =
        init_oblog_subscribe(ctx, stateless, &cfg, shutdown_rx, tx).await
    else {
        return;
    };
    if !emit_oblog_frame_slice(
        ctx,
        &cfg,
        &initial_frames,
        &mut last_pos,
        &mut last_epoch,
        shutdown_rx,
        tx,
    )
    .await
    {
        return;
    }
    if !initial_frames.is_empty() {
        last_activity_ns = ctx.env.clock().now().0;
    }
    loop {
        if *shutdown_rx.borrow() || tx.is_closed() {
            return;
        }
        if !check_oblog_stream_active(
            ctx,
            stateless,
            &cfg,
            last_pos,
            &mut last_catalog_check_ns,
            shutdown_rx,
            tx,
        )
        .await
        {
            return;
        }
        let now_ns = ctx.env.clock().now().0;
        if now_ns.saturating_sub(last_activity_ns) >= OBLOG_HEARTBEAT_INTERVAL_NS {
            last_activity_ns = now_ns;
            let hb = feed_item_to_proto(FeedItem::Heartbeat(FeedCursor {
                partition_id: cfg.partition_id.to_owned(),
                epoch: last_epoch,
                position: last_pos,
            }));
            if !send_item_or_shutdown(tx, Ok(hb), shutdown_rx).await {
                return;
            }
        }
        tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown_rx) => return,
            () = tx.closed() => return,
            () = tokio::time::sleep(OBLOG_LIVENESS_POLL_INTERVAL) => {}
            recv_res = live_rx.recv() => {
                last_activity_ns = ctx.env.clock().now().0;
                if !handle_oblog_broadcast(
                    ctx,
                    stateless,
                    &cfg,
                    recv_res,
                    &mut last_pos,
                    &mut last_epoch,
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

#[allow(clippy::too_many_arguments)]
async fn check_oblog_stream_active(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    cfg: &OblogSubscribeConfig<'_>,
    last_pos: LogPosition,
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
    {
        let guard = stateless.owner.lock().await;
        if guard.is_stepped_down() {
            let sealed_done = guard
                .find_split_seal()
                .is_some_and(|(seal_pos, _)| last_pos >= seal_pos);
            if sealed_done {
                return false;
            }
            if guard.find_split_seal().is_none() {
                drop(guard);
                let _ = send_item_or_shutdown(
                    tx,
                    Err(Status::unavailable("oblog owner stepped down")),
                    shutdown_rx,
                )
                .await;
                return false;
            }
        }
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
    Epoch,
)> {
    let guard = stateless.owner.lock().await;
    let epoch = guard.head().epoch;
    let split_seal = guard.find_split_seal();
    if guard.is_stepped_down() && split_seal.is_none() {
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
    if !matches!(cfg.start, FeedStart::Latest)
        && let Some(hooks) = ctx.test_hooks()
        && let Some(&min_pos) = hooks.snapshot().expire_before.get(cfg.partition_id)
        && after_pos.0.saturating_add(1) < min_pos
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
    if let Some((
        seal_pos,
        LogRecord::Seal {
            split_key,
            left_child_id,
            right_child_id,
        },
    )) = split_seal
        && after_pos >= seal_pos
    {
        drop(guard);
        let item = feed_item_to_proto(FeedItem::Lineage(LineageEvent {
            partition_id: cfg.partition_id.to_owned(),
            seal_position: seal_pos,
            split_key,
            child_partition_ids: vec![left_child_id, right_child_id],
        }));
        let _ = send_item_or_shutdown(tx, Ok(item), shutdown_rx).await;
        return None;
    }
    let next_from = LogPosition(after_pos.0.saturating_add(1));
    if let Some(earliest_retained) = check_oblog_trimmed_gap(&guard, next_from) {
        let err = position_expired_status(
            earliest_retained.0,
            format!(
                "position {} expired before retained stateless log watermark {}",
                after_pos.0, earliest_retained.0
            ),
        );
        let _ = send_item_or_shutdown(tx, Err(err), shutdown_rx).await;
        return None;
    }
    let frames = guard.committed_frames_from(next_from);
    let rx = guard.subscribe_committed();
    Some((frames, rx, after_pos, epoch))
}

fn check_oblog_trimmed_gap(
    guard: &strata_node::oblog::OblogOwner,
    next_from: LogPosition,
) -> Option<LogPosition> {
    if next_from > guard.commit_index() {
        return None;
    }
    match guard.committed_frames().first() {
        Some(first) if first.position > next_from => Some(first.position),
        None => Some(guard.commit_index()),
        _ => None,
    }
}

async fn emit_oblog_frame_slice(
    ctx: &ServerContext,
    cfg: &OblogSubscribeConfig<'_>,
    frames: &[CommittedOblogFrame],
    last_pos: &mut LogPosition,
    last_epoch: &mut Epoch,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) -> bool {
    for frame in frames {
        if !emit_oblog_frame(ctx, cfg, frame, last_pos, last_epoch, shutdown_rx, tx).await {
            return false;
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
async fn handle_oblog_broadcast(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    cfg: &OblogSubscribeConfig<'_>,
    res: Result<CommittedOblogFrame, tokio::sync::broadcast::error::RecvError>,
    last_pos: &mut LogPosition,
    last_epoch: &mut Epoch,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) -> bool {
    match res {
        Ok(frame) => {
            emit_oblog_frame(ctx, cfg, &frame, last_pos, last_epoch, shutdown_rx, tx).await
        }
        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
            let next_from = LogPosition(last_pos.0.saturating_add(1));
            let catchup = {
                let guard = stateless.owner.lock().await;
                if guard.is_stepped_down() && guard.find_split_seal().is_none() {
                    Err(Status::unavailable("oblog owner stepped down"))
                } else if let Some(earliest) = check_oblog_trimmed_gap(&guard, next_from) {
                    Err(position_expired_status(
                        earliest.0,
                        format!(
                            "position {} expired before retained stateless log watermark {}",
                            last_pos.0, earliest.0
                        ),
                    ))
                } else {
                    Ok(guard.committed_frames_from(next_from))
                }
            };
            let catchup = match catchup {
                Ok(frames) => frames,
                Err(status) => {
                    let _ = send_item_or_shutdown(tx, Err(status), shutdown_rx).await;
                    return false;
                }
            };
            emit_oblog_frame_slice(ctx, cfg, &catchup, last_pos, last_epoch, shutdown_rx, tx).await
        }
        Err(tokio::sync::broadcast::error::RecvError::Closed) => false,
    }
}

async fn emit_oblog_frame(
    ctx: &ServerContext,
    cfg: &OblogSubscribeConfig<'_>,
    frame: &CommittedOblogFrame,
    last_pos: &mut LogPosition,
    last_epoch: &mut Epoch,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) -> bool {
    if frame.position <= *last_pos {
        return true;
    }
    *last_pos = frame.position;
    *last_epoch = frame.epoch;
    if frame.kind == StleKind::Seal {
        if let Ok(LogRecord::Seal {
            split_key,
            left_child_id,
            right_child_id,
        }) = LogRecord::decode(&frame.payload)
        {
            let sealed = feed_item_to_proto(FeedItem::Lineage(LineageEvent {
                partition_id: cfg.partition_id.to_owned(),
                seal_position: frame.position,
                split_key,
                child_partition_ids: vec![left_child_id, right_child_id],
            }));
            let _ = send_item_or_shutdown(tx, Ok(sealed), shutdown_rx).await;
        }
        return false;
    }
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
