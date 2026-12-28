//! Live `strata.v1.StrataFeed` gRPC service backed by `strata_node::feed` (`I8`).

use std::num::NonZeroU64;
use std::pin::Pin;
use std::sync::Weak;
use std::time::Duration;

use strata_node::catalog::{FeedImagePolicy, load_keyspace_schema};
use strata_node::coord::{PartitionHead, load_head};
use strata_node::doc::DeleteReason;
use strata_node::feed::{
    DEFAULT_FEED_HEARTBEAT, FeedChange, FeedChangeKind, FeedCursor, FeedItem, FeedReadRequest,
    FeedStart, load_consumer_checkpoints, read_feed_batch, resolve_start_position,
    save_consumer_checkpoints,
};
use strata_proto::peer_codec::validate_identifier;
use strata_proto::v1;
use strata_proto::v1::strata_feed_server::StrataFeed;
use strata_proto::validate::{validate_checkpoint_request, validate_subscribe_request};
use strata_substrate::{Clock, Env, Epoch, LogPosition};
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use super::convert::{encoded_bytes_to_tuple_key, ensure_hosted_keyspace, version_to_proto};
use super::{
    ServerContext, TrackedRpcContext, map_feed_error, map_proto_error, not_owner_status,
    upgrade_active_ctx, wait_for_shutdown,
};

const DEFAULT_GENERATION: NonZeroU64 = NonZeroU64::MIN;
const STREAM_CHANNEL_CAPACITY: usize = 64;
const IDLE_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Concrete `strata.v1.StrataFeed` gRPC service mounted on `strata-server`.
pub struct StrataFeedService {
    ctx: Weak<ServerContext>,
}

impl StrataFeedService {
    /// Creates a new `StrataFeed` service backed by a weak reference to `ctx`.
    #[must_use]
    pub const fn new(ctx: Weak<ServerContext>) -> Self {
        Self { ctx }
    }
}

type SubscribeStream =
    Pin<Box<dyn Stream<Item = Result<v1::SubscribeItem, Status>> + Send + 'static>>;

#[tonic::async_trait]
impl StrataFeed for StrataFeedService {
    type SubscribeStream = SubscribeStream;

    async fn subscribe(
        &self,
        request: Request<v1::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let req = request.into_inner();
        validate_subscribe_request(&req).map_err(|e| map_proto_error(&e))?;
        ensure_hosted_keyspace(
            req.keyspace.as_ref(),
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
        )?;
        super::data_service::routing_guard::ensure_active_keyspace(&tracked.ctx).await?;
        let start = resolve_request_start(&tracked.ctx, &req).await?;
        let feed_images = resolve_feed_images(&tracked.ctx).await;

        let (tx, rx) = mpsc::channel(STREAM_CHANNEL_CAPACITY);
        let cfg = StreamConfig {
            partition_id: req.partition_id,
            start,
            max_batch_size: req.max_batch_size as usize,
            feed_images,
        };
        tokio::spawn(async move {
            run_subscribe_loop(tracked, cfg, tx).await;
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn checkpoint(
        &self,
        request: Request<v1::CheckpointRequest>,
    ) -> Result<Response<v1::CheckpointResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let req = request.into_inner();
        validate_checkpoint_request(&req).map_err(|e| map_proto_error(&e))?;
        ensure_hosted_keyspace(
            req.keyspace.as_ref(),
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
        )?;
        let cursors: Vec<FeedCursor> = req
            .cursors
            .into_iter()
            .map(|c| FeedCursor {
                partition_id: c.partition_id,
                epoch: Epoch(c.epoch),
                position: LogPosition(c.position),
            })
            .collect();
        let updated_count = save_consumer_checkpoints(
            tracked.ctx.env.primary_store(),
            DEFAULT_GENERATION,
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
            &req.consumer_group,
            &cursors,
        )
        .await
        .map_err(|e| map_feed_error(&e))?;
        Ok(Response::new(v1::CheckpointResponse { updated_count }))
    }

    async fn get_checkpoints(
        &self,
        request: Request<v1::GetCheckpointsRequest>,
    ) -> Result<Response<v1::GetCheckpointsResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let req = request.into_inner();
        ensure_hosted_keyspace(
            req.keyspace.as_ref(),
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
        )?;
        validate_identifier("consumer_group", &req.consumer_group)
            .map_err(|e| map_proto_error(&e))?;
        let cursors = load_consumer_checkpoints(
            tracked.ctx.env.primary_store(),
            DEFAULT_GENERATION,
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
            &req.consumer_group,
        )
        .await
        .map_err(|e| map_feed_error(&e))?
        .into_iter()
        .map(cursor_to_proto)
        .collect();
        Ok(Response::new(v1::GetCheckpointsResponse { cursors }))
    }
}

struct StreamConfig {
    partition_id: String,
    start: FeedStart,
    max_batch_size: usize,
    feed_images: FeedImagePolicy,
}

async fn resolve_request_start(
    ctx: &ServerContext,
    req: &v1::SubscribeRequest,
) -> Result<FeedStart, Status> {
    match req.start_from.as_ref() {
        Some(v1::subscribe_request::StartFrom::FromBeginning(true)) => Ok(FeedStart::Beginning),
        Some(v1::subscribe_request::StartFrom::FromLatest(true)) => Ok(FeedStart::Latest),
        Some(v1::subscribe_request::StartFrom::Cursor(cur)) => {
            Ok(FeedStart::AfterPosition(LogPosition(cur.position)))
        }
        Some(v1::subscribe_request::StartFrom::FromCheckpoint(true)) => {
            let cursors = load_consumer_checkpoints(
                ctx.env.primary_store(),
                DEFAULT_GENERATION,
                &ctx.namespace,
                &ctx.keyspace,
                &req.consumer_group,
            )
            .await
            .map_err(|e| map_feed_error(&e))?;
            let pos = cursors
                .into_iter()
                .find(|c| c.partition_id == req.partition_id)
                .map_or(LogPosition(0), |c| c.position);
            Ok(FeedStart::AfterPosition(pos))
        }
        _ => Err(Status::invalid_argument("invalid start_from selector")),
    }
}

async fn resolve_feed_images(ctx: &ServerContext) -> FeedImagePolicy {
    match load_keyspace_schema(
        ctx.env.primary_store(),
        DEFAULT_GENERATION,
        &ctx.namespace,
        &ctx.keyspace,
    )
    .await
    {
        Ok((schema, _)) => schema.feed_images,
        Err(_) => FeedImagePolicy::NewAndOld,
    }
}

async fn run_subscribe_loop(
    tracked: TrackedRpcContext,
    cfg: StreamConfig,
    tx: mpsc::Sender<Result<v1::SubscribeItem, Status>>,
) {
    let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
    let local_replica = (cfg.partition_id == tracked.ctx.partition_id)
        .then(|| tracked.ctx.replica.clone())
        .flatten();
    let head = load_head(tracked.ctx.env.primary_store(), &cfg.partition_id)
        .await
        .ok()
        .map(|(h, _)| h);

    if local_replica.is_none() && head.is_none() {
        let _ = tx
            .send(Err(not_owner_status(
                String::new(),
                Vec::new(),
                format!(
                    "partition {:?} is not hosted on this node",
                    cfg.partition_id
                ),
            )))
            .await;
        return;
    }

    let mut last_pos = resolve_start_position(local_replica.as_deref(), cfg.start).await;
    let mut last_epoch = head.as_ref().map_or(Epoch(0), |h| h.epoch);
    let mut last_emit_ns = tracked.ctx.env.clock().now().0;
    let heartbeat_ns = u64::try_from(DEFAULT_FEED_HEARTBEAT.as_nanos()).unwrap_or(u64::MAX);

    loop {
        if *shutdown_rx.borrow() || tx.is_closed() {
            return;
        }
        let batch = match read_feed_batch(
            tracked.ctx.env.as_ref(),
            head.as_ref(),
            local_replica.as_deref(),
            &FeedReadRequest {
                partition_id: &cfg.partition_id,
                after_position: last_pos,
                max_entries: cfg.max_batch_size,
                feed_images: cfg.feed_images,
            },
        )
        .await
        {
            Ok(batch) => batch,
            Err(err) => {
                let _ = tx.send(Err(map_feed_error(&err))).await;
                return;
            }
        };

        let prev_pos = last_pos;
        last_pos = batch.last_position;
        if batch.last_epoch.0 > 0 {
            last_epoch = batch.last_epoch;
        }

        if !batch.items.is_empty() {
            if !emit_items(&tx, batch.items).await {
                return;
            }
            last_emit_ns = tracked.ctx.env.clock().now().0;
            if batch.sealed {
                return;
            }
            continue;
        }
        if last_pos > prev_pos {
            continue;
        }

        if local_replica.is_none() {
            // Historical-only archive serving finished; redirect client to live owner/replicas.
            send_not_owner_hint(&tx, head.as_ref()).await;
            return;
        }

        let now_ns = tracked.ctx.env.clock().now().0;
        if !maybe_emit_heartbeat(
            &tx,
            &cfg.partition_id,
            last_epoch,
            last_pos,
            now_ns,
            &mut last_emit_ns,
            heartbeat_ns,
        )
        .await
        {
            return;
        }

        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => return,
            () = tx.closed() => return,
            () = tokio::time::sleep(IDLE_POLL_INTERVAL) => {}
        }
    }
}

async fn maybe_emit_heartbeat(
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
    partition_id: &str,
    last_epoch: Epoch,
    last_pos: LogPosition,
    now_ns: u64,
    last_emit_ns: &mut u64,
    heartbeat_ns: u64,
) -> bool {
    if now_ns.saturating_sub(*last_emit_ns) < heartbeat_ns {
        return true;
    }
    let hb = v1::SubscribeItem {
        item: Some(v1::subscribe_item::Item::Heartbeat(v1::FeedCursor {
            partition_id: partition_id.to_owned(),
            epoch: last_epoch.0,
            position: last_pos.0,
        })),
    };
    if tx.send(Ok(hb)).await.is_err() {
        return false;
    }
    *last_emit_ns = now_ns;
    true
}

async fn emit_items(
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
    items: Vec<FeedItem>,
) -> bool {
    for item in items {
        if tx.send(Ok(feed_item_to_proto(item))).await.is_err() {
            return false;
        }
    }
    true
}

async fn send_not_owner_hint(
    tx: &mpsc::Sender<Result<v1::SubscribeItem, Status>>,
    head: Option<&PartitionHead>,
) {
    let (owner, replicas) = match head {
        Some(h) => (h.owner.clone(), h.replicas.iter().cloned().collect()),
        None => (String::new(), Vec::new()),
    };
    let _ = tx
        .send(Err(not_owner_status(
            owner,
            replicas,
            "archived history exhausted; reconnect to partition owner/replica for live tailing",
        )))
        .await;
}

fn feed_item_to_proto(item: FeedItem) -> v1::SubscribeItem {
    let inner = match item {
        FeedItem::Change(change) => v1::subscribe_item::Item::Change(change_to_proto(change)),
        FeedItem::Lineage(ev) => v1::subscribe_item::Item::Sealed(v1::PartitionSealed {
            partition_id: ev.partition_id,
            split_at_position: ev.seal_position.0,
            child_partition_ids: ev.child_partition_ids,
        }),
        FeedItem::Heartbeat(cur) => v1::subscribe_item::Item::Heartbeat(cursor_to_proto(cur)),
    };
    v1::SubscribeItem { item: Some(inner) }
}

fn cursor_to_proto(cur: FeedCursor) -> v1::FeedCursor {
    v1::FeedCursor {
        partition_id: cur.partition_id,
        epoch: cur.epoch.0,
        position: cur.position.0,
    }
}

fn change_to_proto(change: FeedChange) -> v1::ChangeEvent {
    let tuple = encoded_bytes_to_tuple_key(&change.key).ok();
    let kind = match change.kind {
        FeedChangeKind::Upsert {
            old_json,
            new_json,
            version,
        } => v1::change_event::Kind::Upsert(v1::UpsertEvent {
            old_json,
            new_json,
            version: Some(version_to_proto(version)),
        }),
        FeedChangeKind::Delete {
            old_json,
            version,
            reason,
        } => v1::change_event::Kind::Delete(v1::DeleteEvent {
            old_json,
            version: Some(version_to_proto(version)),
            reason: delete_reason_to_proto(reason) as i32,
        }),
    };
    v1::ChangeEvent {
        cursor: Some(cursor_to_proto(change.cursor)),
        key: tuple,
        encoded_key: change.key,
        committed_at_micros: change.committed_at_micros,
        kind: Some(kind),
    }
}

const fn delete_reason_to_proto(reason: DeleteReason) -> v1::DeleteReason {
    match reason {
        DeleteReason::Write => v1::DeleteReason::Explicit,
        DeleteReason::Expired => v1::DeleteReason::Expired,
        DeleteReason::Evicted => v1::DeleteReason::Unspecified,
    }
}
