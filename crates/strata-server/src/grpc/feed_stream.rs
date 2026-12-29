//! Live `Subscribe` streaming loop, heartbeats, and consumer activity reporting for `StrataFeed`.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use strata_node::catalog::{CatalogError, FeedImagePolicy, record_consumer_activity};
use strata_node::coord::{PartitionHead, load_head};
use strata_node::feed::{
    DEFAULT_FEED_HEARTBEAT, FeedItem, FeedReadRequest, FeedStart, read_feed_batch,
    resolve_start_position,
};
use strata_proto::v1;
use strata_substrate::{Clock, Env, Epoch, LogPosition};
use tokio::sync::{mpsc, watch};
use tonic::Status;

use super::data_service::routing_guard::ensure_active_keyspace_for;
use super::feed_proto::{
    ensure_partition_belongs_to_keyspace, feed_item_to_proto, send_not_owner_hint,
};
use super::partitions::MountedPartition;
use super::{
    ServerContext, TrackedRpcContext, map_catalog_error, map_feed_error, not_owner_status,
    position_expired_status, unauthenticated_status, wait_for_shutdown,
};

const DEFAULT_GENERATION: NonZeroU64 = NonZeroU64::MIN;
const IDLE_POLL_INTERVAL: Duration = Duration::from_millis(25);
const CONSUMER_ACTIVITY_INTERVAL_NS: u64 = 60 * 1_000_000_000;

pub(super) struct StreamConfig {
    pub(super) namespace: String,
    pub(super) keyspace: String,
    pub(super) partition_id: String,
    pub(super) consumer_group: Option<String>,
    pub(super) principal: String,
    pub(super) start: FeedStart,
    pub(super) max_batch_size: usize,
    pub(super) feed_images: FeedImagePolicy,
    pub(super) token_expires_at_s: Option<u64>,
    pub(super) emit_batch_boundary_heartbeat: bool,
}

struct SubscribeLoopState {
    dynamic_part: Option<Arc<MountedPartition>>,
    local_replica: Option<Arc<strata_node::repl::ReplicaState>>,
    head: Option<PartitionHead>,
    last_pos: LogPosition,
    last_epoch: Epoch,
    last_emit_ns: u64,
    last_check_ns: u64,
    last_activity_ns: u64,
    heartbeat_ns: u64,
}

pub(super) async fn run_subscribe_loop(
    tracked: TrackedRpcContext,
    cfg: StreamConfig,
    tx: mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) {
    let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
    if cfg.partition_id == tracked.ctx.partition_id
        && cfg.namespace == tracked.ctx.namespace
        && cfg.keyspace == tracked.ctx.keyspace
        && let Some(stateless) = tracked.ctx.stateless.read().await.clone()
    {
        super::data_service::oblog::feed::run_oblog_subscribe_loop(
            &tracked.ctx,
            &stateless,
            super::data_service::oblog::feed::OblogSubscribeConfig {
                namespace: &cfg.namespace,
                keyspace: &cfg.keyspace,
                partition_id: &cfg.partition_id,
                start: cfg.start,
                feed_images: cfg.feed_images,
                token_expires_at_s: cfg.token_expires_at_s,
                emit_batch_boundary_heartbeat: cfg.emit_batch_boundary_heartbeat,
            },
            &mut shutdown_rx,
            &tx,
        )
        .await;
        return;
    }
    let Some(mut st) = init_subscribe_state(&tracked.ctx, &cfg, &mut shutdown_rx, &tx).await else {
        return;
    };

    loop {
        if !step_subscribe_loop(&tracked.ctx, &cfg, &mut st, &mut shutdown_rx, &tx).await {
            return;
        }
    }
}

async fn step_subscribe_loop(
    ctx: &ServerContext,
    cfg: &StreamConfig,
    st: &mut SubscribeLoopState,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) -> bool {
    if *shutdown_rx.borrow() || tx.is_closed() {
        return false;
    }
    if is_token_expired(ctx, cfg.token_expires_at_s) {
        let _ = tx.try_send(Err(unauthenticated_status("bearer token expired")));
        return false;
    }
    if !check_stream_liveness(ctx, cfg, st, shutdown_rx, tx).await {
        return false;
    }
    let batch_res = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => return false,
        res = read_next_batch(ctx, cfg, st) => res,
    };
    let batch = match batch_res {
        Ok(batch) => batch,
        Err(err) => {
            let _ = tx.try_send(Err(map_feed_error(&err)));
            return false;
        }
    };

    let prev_pos = st.last_pos;
    st.last_pos = batch.last_position;
    if batch.last_epoch.0 > 0 {
        st.last_epoch = batch.last_epoch;
    }
    if !batch.items.is_empty() {
        return deliver_non_empty_batch(ctx, cfg, st, batch.items, batch.sealed, shutdown_rx, tx)
            .await;
    }
    if batch.sealed {
        return false;
    }
    if st.last_pos > prev_pos {
        return true;
    }
    if st.local_replica.is_none() {
        send_not_owner_hint(tx, st.head.as_ref());
        return false;
    }
    handle_idle_tick(ctx, cfg, st, shutdown_rx, tx).await
}

async fn deliver_non_empty_batch(
    ctx: &ServerContext,
    cfg: &StreamConfig,
    st: &mut SubscribeLoopState,
    items: Vec<FeedItem>,
    sealed: bool,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) -> bool {
    if !emit_items(ctx, cfg.token_expires_at_s, shutdown_rx, tx, items).await {
        return false;
    }
    if sealed {
        return false;
    }
    if cfg.emit_batch_boundary_heartbeat
        && !emit_boundary_heartbeat(
            tx,
            &cfg.partition_id,
            st.last_epoch,
            st.last_pos,
            shutdown_rx,
        )
        .await
    {
        return false;
    }
    let now_ns = ctx.env.clock().now().0;
    st.last_emit_ns = now_ns;
    maybe_record_activity(ctx, cfg, st, now_ns, shutdown_rx).await;
    true
}

async fn init_subscribe_state(
    ctx: &ServerContext,
    cfg: &StreamConfig,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) -> Option<SubscribeLoopState> {
    let dynamic_part = ctx.partitions.find_by_id(&cfg.partition_id).await;
    if let Some(ref part) = dynamic_part
        && (part.namespace != cfg.namespace || part.keyspace != cfg.keyspace)
    {
        let _ = tx.try_send(Err(not_owner_status(
            String::new(),
            Vec::new(),
            format!(
                "partition {:?} does not belong to {}/{}",
                cfg.partition_id, cfg.namespace, cfg.keyspace
            ),
        )));
        return None;
    }
    let local_replica = if let Some(ref part) = dynamic_part {
        Some(Arc::clone(&part.replica))
    } else if cfg.partition_id == ctx.partition_id
        && cfg.namespace == ctx.namespace
        && cfg.keyspace == ctx.keyspace
    {
        ctx.replica.clone()
    } else {
        None
    };

    let head = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => return None,
        res = load_head(ctx.env.primary_store(), &cfg.partition_id) => res.ok().map(|(h, _)| h),
    };
    if local_replica.is_none() {
        if head.is_none() {
            let msg = format!(
                "partition {:?} is not hosted on this node",
                cfg.partition_id
            );
            let _ = tx.try_send(Err(not_owner_status(String::new(), Vec::new(), msg)));
            return None;
        }
        let verified = tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown_rx) => return None,
            res = ensure_partition_belongs_to_keyspace(
                ctx,
                &cfg.namespace,
                &cfg.keyspace,
                &cfg.partition_id,
            ) => res,
        };
        if let Err(status) = verified {
            let _ = tx.try_send(Err(status));
            return None;
        }
    }

    let last_pos = resolve_start_position(local_replica.as_deref(), cfg.start).await;
    if let Err(status) = check_expire_before_hook(ctx, &cfg.partition_id, last_pos) {
        let _ = tx.try_send(Err(status));
        return None;
    }

    let now_ns = ctx.env.clock().now().0;
    Some(SubscribeLoopState {
        last_pos,
        last_epoch: head.as_ref().map_or(Epoch(0), |h| h.epoch),
        last_emit_ns: now_ns,
        last_check_ns: now_ns,
        last_activity_ns: 0,
        heartbeat_ns: u64::try_from(DEFAULT_FEED_HEARTBEAT.as_nanos()).unwrap_or(u64::MAX),
        dynamic_part,
        local_replica,
        head,
    })
}

fn check_expire_before_hook(
    ctx: &ServerContext,
    partition_id: &str,
    pos: LogPosition,
) -> Result<(), Status> {
    if let Some(hooks) = ctx.test_hooks()
        && let Some(&min_pos) = hooks.snapshot().expire_before.get(partition_id)
        && pos.0 < min_pos
    {
        return Err(position_expired_status(
            min_pos,
            format!("position {} expired before watermark {min_pos}", pos.0),
        ));
    }
    Ok(())
}

async fn check_stream_liveness(
    ctx: &ServerContext,
    cfg: &StreamConfig,
    st: &mut SubscribeLoopState,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) -> bool {
    if let Some(ref part) = st.dynamic_part
        && !ctx.partitions.is_same_mount(&cfg.partition_id, part).await
    {
        let _ = tx.try_send(Err(Status::not_found("keyspace unmounted or purged")));
        return false;
    }
    if let Some(purge_after_ms) = ctx
        .partitions
        .cached_drop_state(&cfg.namespace, &cfg.keyspace)
        .await
    {
        let _ = tx.try_send(Err(map_catalog_error(&CatalogError::KeyspaceDropped {
            namespace: cfg.namespace.clone(),
            keyspace: cfg.keyspace.clone(),
            purge_after_ms,
        })));
        return false;
    }
    let now_ns = ctx.env.clock().now().0;
    if now_ns.saturating_sub(st.last_check_ns) < st.heartbeat_ns {
        return true;
    }
    st.last_check_ns = now_ns;
    if let Err(status) = ensure_active_keyspace_for(ctx, &cfg.namespace, &cfg.keyspace).await {
        let _ = tx.try_send(Err(status));
        return false;
    }
    let refreshed = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => return false,
        res = load_head(ctx.env.primary_store(), &cfg.partition_id) => res,
    };
    if let Ok((fresh_head, _)) = refreshed {
        st.head = Some(fresh_head);
    }
    true
}

async fn read_next_batch(
    ctx: &ServerContext,
    cfg: &StreamConfig,
    st: &SubscribeLoopState,
) -> Result<strata_node::feed::FeedReadBatch, strata_node::feed::FeedError> {
    let req = FeedReadRequest {
        partition_id: &cfg.partition_id,
        after_position: st.last_pos,
        max_entries: cfg.max_batch_size,
        feed_images: cfg.feed_images,
    };
    if let Some(ref part) = st.dynamic_part {
        read_feed_batch(
            part.env.as_ref(),
            st.head.as_ref(),
            st.local_replica.as_deref(),
            &req,
        )
        .await
    } else {
        read_feed_batch(
            ctx.env.as_ref(),
            st.head.as_ref(),
            st.local_replica.as_deref(),
            &req,
        )
        .await
    }
}

async fn handle_idle_tick(
    ctx: &ServerContext,
    cfg: &StreamConfig,
    st: &mut SubscribeLoopState,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) -> bool {
    let now_ns = ctx.env.clock().now().0;
    if now_ns.saturating_sub(st.last_emit_ns) >= st.heartbeat_ns {
        maybe_record_activity(ctx, cfg, st, now_ns, shutdown_rx).await;
    }
    maybe_emit_heartbeat(
        tx,
        &cfg.partition_id,
        st.last_epoch,
        st.last_pos,
        now_ns,
        &mut st.last_emit_ns,
        st.heartbeat_ns,
        shutdown_rx,
    )
    .await
        && wait_idle_poll(shutdown_rx, tx).await
}

async fn maybe_record_activity(
    ctx: &ServerContext,
    cfg: &StreamConfig,
    st: &mut SubscribeLoopState,
    now_ns: u64,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    let Some(consumer) = cfg.consumer_group.as_deref() else {
        return;
    };
    if st.last_activity_ns != 0
        && now_ns.saturating_sub(st.last_activity_ns) < CONSUMER_ACTIVITY_INTERVAL_NS
    {
        return;
    }
    st.last_activity_ns = now_ns;
    let tip = match st.local_replica.as_deref() {
        Some(r) => r.commit_index().await.0,
        None => st.last_pos.0,
    };
    let lag = tip.saturating_sub(st.last_pos.0);
    let wall_ms = ctx.env.clock().wall().0 / 1_000;
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {}
        _ = record_consumer_activity(
            ctx.env.primary_store(),
            DEFAULT_GENERATION,
            &cfg.namespace,
            &cfg.keyspace,
            consumer,
            &cfg.principal,
            lag,
            0,
            wall_ms,
        ) => {}
    }
}

fn is_token_expired(ctx: &ServerContext, expires_at_s: Option<u64>) -> bool {
    expires_at_s.is_some_and(|exp_s| ctx.now_unix_secs() > exp_s)
}

async fn wait_idle_poll(
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) -> bool {
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => false,
        () = tx.closed() => false,
        () = tokio::time::sleep(IDLE_POLL_INTERVAL) => true,
    }
}

#[allow(clippy::too_many_arguments)]
async fn maybe_emit_heartbeat(
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
    partition_id: &str,
    last_epoch: Epoch,
    last_pos: LogPosition,
    now_ns: u64,
    last_emit_ns: &mut u64,
    heartbeat_ns: u64,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    if now_ns.saturating_sub(*last_emit_ns) < heartbeat_ns {
        return true;
    }
    if !emit_boundary_heartbeat(tx, partition_id, last_epoch, last_pos, shutdown_rx).await {
        return false;
    }
    *last_emit_ns = now_ns;
    true
}

async fn emit_boundary_heartbeat(
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
    partition_id: &str,
    last_epoch: Epoch,
    last_pos: LogPosition,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    let hb = v1::SubscribeItem {
        item: Some(v1::subscribe_item::Item::Heartbeat(v1::FeedCursor {
            partition_id: partition_id.to_owned(),
            epoch: last_epoch.0,
            position: last_pos.0,
        })),
    };
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => false,
        res = tx.send(Ok(hb)) => res.is_ok(),
    }
}

async fn emit_items(
    ctx: &ServerContext,
    token_expires_at_s: Option<u64>,
    shutdown_rx: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
    items: Vec<FeedItem>,
) -> bool {
    for item in items {
        if is_token_expired(ctx, token_expires_at_s) {
            let _ = tx.try_send(Err(unauthenticated_status("bearer token expired")));
            return false;
        }
        let sent = tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown_rx) => return false,
            res = tx.send(Ok(feed_item_to_proto(item))) => res.is_ok(),
        };
        if !sent {
            return false;
        }
    }
    true
}
