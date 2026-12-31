//! Active `StrataFeed::Consume` bidirectional session loop, credit-based batch delivery,
//! client `Ack`/`Nack`/`ExtendLease`/`Drain` handling, and `force_cancel`-bounded cleanup.

use std::sync::Arc;
use std::time::Duration;

use strata_node::feed::{LeasedRecord, NackOutcome};
use strata_proto::v1;
use strata_substrate::{Clock, Env, LogPosition};
use tokio::sync::{mpsc, watch};
use tokio_stream::StreamExt;
use tonic::Status;

use crate::grpc::data_service::routing_guard::ensure_active_keyspace_for;
use crate::grpc::{
    ServerContext, TrackedRpcContext, map_feed_error, unauthenticated_status, wait_for_shutdown,
};

use super::managed::{DispatcherKey, WorkerLeaseGuard};
use super::{MAX_DELIVERY_IDS_PER_RPC, leased_record_to_proto, truncate_reason};

const ACTIVE_POLL_INTERVAL: Duration = Duration::from_millis(25);
const IDLE_POLL_INTERVAL: Duration = Duration::from_millis(250);
const CONSUME_HEARTBEAT_INTERVAL_NS: u64 = 1_000_000_000;
const CATALOG_CHECK_INTERVAL_NS: u64 = 1_000_000_000;
const MAX_BATCH_RECORDS: usize = 256;
const MAX_BATCH_BYTES: usize = 2 * 1024 * 1024;

pub(super) struct ConsumeSession {
    pub(super) tracked: TrackedRpcContext,
    pub(super) key: DispatcherKey,
    pub(super) worker_guard: WorkerLeaseGuard,
    pub(super) session_worker_id: String,
    pub(super) credits: usize,
    pub(super) graceful_drain: bool,
    pub(super) token_expires_at_s: Option<u64>,
}

pub(super) async fn run_consume_session(
    mut session: ConsumeSession,
    mut inbound: tonic::Streaming<v1::ConsumeClientMsg>,
    tx: mpsc::Sender<Result<v1::ConsumeServerMsg, Status>>,
) {
    let mut shutdown_rx = session.tracked.ctx.subscribe_shutdown();
    let now_ns = session.tracked.ctx.env.clock().now().0;
    let mut last_emit_ns = now_ns;
    let mut last_catalog_check_ns = now_ns;
    let notify = Arc::clone(&session.worker_guard.managed().notify);

    loop {
        if *shutdown_rx.borrow() || session.tracked.ctx.is_draining() {
            session.graceful_drain = true;
            break;
        }
        if tx.is_closed() {
            break;
        }
        if !check_stream_health(&session, &tx, &mut shutdown_rx, &mut last_catalog_check_ns).await {
            break;
        }
        if !try_deliver_and_heartbeat(&mut session, &tx, &mut shutdown_rx, &mut last_emit_ns).await
        {
            if *shutdown_rx.borrow() || session.tracked.ctx.is_draining() {
                session.graceful_drain = true;
            }
            break;
        }

        let poll_wait = if session.credits > 0 {
            ACTIVE_POLL_INTERVAL
        } else {
            IDLE_POLL_INTERVAL
        };
        let notified = notify.notified();
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => {
                session.graceful_drain = true;
                break;
            }
            next_in = inbound.next() => {
                match next_in {
                    Some(Ok(msg)) => {
                        if !handle_client_msg(&mut session, msg, &tx, &mut shutdown_rx).await {
                            break;
                        }
                    }
                    Some(Err(_)) | None => break,
                }
            }
            () = notified => {}
            () = tokio::time::sleep(poll_wait) => {}
        }
    }

    cleanup_session(&session).await;
}

async fn check_stream_health(
    session: &ConsumeSession,
    tx: &mpsc::Sender<Result<v1::ConsumeServerMsg, Status>>,
    shutdown_rx: &mut watch::Receiver<bool>,
    last_catalog_check_ns: &mut u64,
) -> bool {
    let ctx = &session.tracked.ctx;
    if is_token_expired(ctx, session.token_expires_at_s) {
        let _ = send_consume_msg(
            tx,
            Err(unauthenticated_status("bearer token expired")),
            shutdown_rx,
        )
        .await;
        return false;
    }
    let now_ns = ctx.env.clock().now().0;
    if now_ns.saturating_sub(*last_catalog_check_ns) >= CATALOG_CHECK_INTERVAL_NS {
        *last_catalog_check_ns = now_ns;
        if let Err(st) =
            ensure_active_keyspace_for(ctx, &session.key.namespace, &session.key.keyspace).await
        {
            let _ = send_consume_msg(tx, Err(st), shutdown_rx).await;
            return false;
        }
    }
    true
}

async fn try_deliver_and_heartbeat(
    session: &mut ConsumeSession,
    tx: &mpsc::Sender<Result<v1::ConsumeServerMsg, Status>>,
    shutdown_rx: &mut watch::Receiver<bool>,
    last_emit_ns: &mut u64,
) -> bool {
    let ctx = &session.tracked.ctx;
    let managed = session.worker_guard.managed();
    let snap = match ctx
        .dispatchers
        .refresh_and_flush_dlq(ctx, &session.key, managed)
        .await
    {
        Ok(s) => s,
        Err(status) => {
            let _ = send_consume_msg(tx, Err(status), shutdown_rx).await;
            return false;
        }
    };

    if session.credits > 0 {
        let max_pull = session.credits.min(MAX_BATCH_RECORDS);
        let now = ctx.env.clock().now();
        let records = {
            let mut disp = managed.dispatcher.lock().await;
            disp.pull(&session.session_worker_id, max_pull, now)
        };
        if !records.is_empty() {
            return emit_pulled_batch(
                session,
                records,
                LogPosition(snap.tip_position),
                tx,
                shutdown_rx,
                last_emit_ns,
            )
            .await;
        }
    }

    let drained = {
        let disp = managed.dispatcher.lock().await;
        disp.drained_lineage().cloned()
    };
    if let Some(ev) = drained {
        let sealed = v1::ConsumeServerMsg {
            msg: Some(v1::consume_server_msg::Msg::Sealed(v1::PartitionSealed {
                partition_id: ev.partition_id,
                split_at_position: ev.seal_position.0,
                child_partition_ids: ev.child_partition_ids,
            })),
        };
        let _ = send_consume_msg(tx, Ok(sealed), shutdown_rx).await;
        return false;
    }

    let now_ns = ctx.env.clock().now().0;
    if now_ns.saturating_sub(*last_emit_ns) >= CONSUME_HEARTBEAT_INTERVAL_NS {
        *last_emit_ns = now_ns;
        let hb = v1::ConsumeServerMsg {
            msg: Some(v1::consume_server_msg::Msg::Heartbeat(v1::FeedCursor {
                partition_id: session.key.partition_id.clone(),
                epoch: managed.last_known_epoch(),
                position: snap.acked_floor,
            })),
        };
        return send_consume_msg(tx, Ok(hb), shutdown_rx).await;
    }
    true
}

async fn emit_pulled_batch(
    session: &mut ConsumeSession,
    records: Vec<LeasedRecord>,
    tip: LogPosition,
    tx: &mpsc::Sender<Result<v1::ConsumeServerMsg, Status>>,
    shutdown_rx: &mut watch::Receiver<bool>,
    last_emit_ns: &mut u64,
) -> bool {
    let ctx = &session.tracked.ctx;
    let managed = session.worker_guard.managed();
    let (emit, overflow_ids) = split_by_byte_budget(records);
    if !overflow_ids.is_empty() {
        let mut disp = managed.dispatcher.lock().await;
        let _ = disp.release_deliveries(&session.session_worker_id, &overflow_ids, false);
    }
    let delivery_ids: Vec<u64> = emit.iter().map(|r| r.delivery_id).collect();
    if let Err(st) = ctx
        .dispatchers
        .persist_and_record_metrics(ctx, &session.key, managed, tip)
        .await
    {
        let mut disp = managed.dispatcher.lock().await;
        let _ = disp.release_deliveries(&session.session_worker_id, &delivery_ids, false);
        ctx.dispatchers
            .update_metrics_mirror(&session.key, disp.metrics(tip));
        let _ = send_consume_msg(tx, Err(st), shutdown_rx).await;
        return false;
    }

    session.credits = session.credits.saturating_sub(emit.len());
    let proto_records: Vec<v1::LeasedChangeEvent> = emit
        .into_iter()
        .map(|r| leased_record_to_proto(ctx, r))
        .collect();
    *last_emit_ns = ctx.env.clock().now().0;
    let batch_msg = v1::ConsumeServerMsg {
        msg: Some(v1::consume_server_msg::Msg::Batch(v1::ConsumeBatch {
            records: proto_records,
        })),
    };
    send_consume_msg(tx, Ok(batch_msg), shutdown_rx).await
}

fn split_by_byte_budget(records: Vec<LeasedRecord>) -> (Vec<LeasedRecord>, Vec<u64>) {
    let mut emit = Vec::with_capacity(records.len());
    let mut overflow = Vec::new();
    let mut bytes = 0usize;
    for rec in records {
        let est = rec.change.key.len().saturating_add(match &rec.change.kind {
            strata_node::feed::FeedChangeKind::Upsert {
                old_json, new_json, ..
            } => new_json.len() + old_json.as_ref().map_or(0, bytes::Bytes::len),
            strata_node::feed::FeedChangeKind::Delete { old_json, .. } => old_json.len(),
        });
        if !emit.is_empty() && bytes.saturating_add(est) > MAX_BATCH_BYTES {
            overflow.push(rec.delivery_id);
        } else {
            bytes = bytes.saturating_add(est);
            emit.push(rec);
        }
    }
    (emit, overflow)
}

async fn handle_client_msg(
    session: &mut ConsumeSession,
    msg: v1::ConsumeClientMsg,
    tx: &mpsc::Sender<Result<v1::ConsumeServerMsg, Status>>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    let ctx = &session.tracked.ctx;
    let managed = session.worker_guard.managed();
    match msg.msg {
        Some(v1::consume_client_msg::Msg::PullCredits(p)) => {
            session.credits = session.credits.saturating_add(p.max_records as usize);
        }
        Some(v1::consume_client_msg::Msg::Ack(a)) => {
            if a.delivery_ids.len() > MAX_DELIVERY_IDS_PER_RPC {
                let _ = send_consume_msg(
                    tx,
                    Err(Status::invalid_argument(format!(
                        "delivery_ids count {} exceeds max {MAX_DELIVERY_IDS_PER_RPC}",
                        a.delivery_ids.len()
                    ))),
                    shutdown_rx,
                )
                .await;
                return false;
            }
            let res = {
                let mut disp = managed.dispatcher.lock().await;
                disp.ack(&session.session_worker_id, &a.delivery_ids)
            };
            if let Err(err) = res {
                let _ = send_consume_msg(tx, Err(map_feed_error(&err)), shutdown_rx).await;
                return false;
            }
            managed.notify.notify_waiters();
        }
        Some(v1::consume_client_msg::Msg::Nack(n)) => {
            let reason = truncate_reason(&n.reason);
            let outcome = {
                let mut disp = managed.dispatcher.lock().await;
                disp.nack(
                    &session.session_worker_id,
                    n.delivery_id,
                    reason,
                    n.terminal,
                )
            };
            if matches!(
                outcome,
                NackOutcome::Requeued { .. } | NackOutcome::PendingDeadLetter { .. }
            ) {
                managed.notify.notify_waiters();
            }
        }
        Some(v1::consume_client_msg::Msg::ExtendLease(ext)) => {
            if ext.delivery_ids.len() > MAX_DELIVERY_IDS_PER_RPC {
                let _ = send_consume_msg(
                    tx,
                    Err(Status::invalid_argument(format!(
                        "delivery_ids count {} exceeds max {MAX_DELIVERY_IDS_PER_RPC}",
                        ext.delivery_ids.len()
                    ))),
                    shutdown_rx,
                )
                .await;
                return false;
            }
            let now = ctx.env.clock().now();
            let mut disp = managed.dispatcher.lock().await;
            let _ = disp.reclaim_expired(now);
            let _ = disp.extend_lease(&session.session_worker_id, &ext.delivery_ids, now);
        }
        Some(v1::consume_client_msg::Msg::Drain(_)) => {
            session.graceful_drain = true;
            return false;
        }
        Some(v1::consume_client_msg::Msg::Init(_)) | None => {
            let _ = send_consume_msg(
                tx,
                Err(Status::invalid_argument(
                    "unexpected or empty ConsumeClientMsg after Init",
                )),
                shutdown_rx,
            )
            .await;
            return false;
        }
    }
    true
}

async fn cleanup_session(session: &ConsumeSession) {
    let ctx = &session.tracked.ctx;
    let managed = session.worker_guard.managed();
    let mut force_rx = ctx.subscribe_force_cancel();
    {
        let mut disp = managed.dispatcher.lock().await;
        let _ = disp.release_worker(&session.session_worker_id, !session.graceful_drain);
    }
    let finish_fut = async {
        let _ = ctx
            .dispatchers
            .flush_pending_dlq(ctx, &session.key, managed)
            .await;
        let mut disp = managed.dispatcher.lock().await;
        let _ = disp.persist(ctx.env.primary_store()).await;
        let tip = managed
            .last_known_tip()
            .max(LogPosition(disp.metrics(LogPosition(0)).loaded_through));
        let snap = disp.metrics(tip);
        ctx.dispatchers.update_metrics_mirror(&session.key, snap);
    };
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut force_rx) => {}
        () = finish_fut => {}
    }
    managed.notify.notify_waiters();
}

async fn send_consume_msg(
    tx: &mpsc::Sender<Result<v1::ConsumeServerMsg, Status>>,
    item: Result<v1::ConsumeServerMsg, Status>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => false,
        res = tx.send(item) => res.is_ok(),
    }
}

fn is_token_expired(ctx: &ServerContext, exp_s: Option<u64>) -> bool {
    exp_s.is_some_and(|exp| (ctx.env.clock().wall().0 / 1_000_000) > exp)
}
