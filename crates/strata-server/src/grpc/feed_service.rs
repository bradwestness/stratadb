//! Live `strata.v1.StrataFeed` gRPC service backed by `strata_node::feed` (`I8`).

use std::pin::Pin;
use std::sync::Weak;

use strata_node::catalog::{FeedImagePolicy, load_keyspace_schema, load_latest_routing};
use strata_node::feed::{
    FeedCursor, FeedStart, load_consumer_checkpoints, save_consumer_checkpoints,
};
use strata_node::security::AccessLevel;
use strata_proto::peer_codec::validate_identifier;
use strata_proto::v1;
use strata_proto::v1::strata_feed_server::StrataFeed;
use strata_proto::validate::{validate_checkpoint_request, validate_subscribe_request};
use strata_substrate::{Env, Epoch, LogPosition};
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use super::admin_service::catalog_ops::routing_table_to_proto_partitions;
use super::auth::extract_grpc_peer_info;
use super::convert::ensure_hosted_keyspace;
use super::feed_proto::{cursor_to_proto, ensure_partition_belongs_to_keyspace};
use super::feed_stream::{StreamConfig, run_subscribe_loop};
use super::{
    ServerContext, map_feed_error, map_proto_error, moved_status, upgrade_active_ctx,
    wait_for_shutdown,
};

const STREAM_CHANNEL_CAPACITY: usize = 64;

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

    /// Opens a `Subscribe` stream that emits a closing `Heartbeat` after every complete
    /// committed batch so HTTP-JSON pull subscribers never split a multi-op `LogPosition`.
    pub(crate) async fn subscribe_with_boundaries(
        &self,
        request: Request<v1::SubscribeRequest>,
    ) -> Result<Response<SubscribeStream>, Status> {
        self.subscribe_inner(request, true).await
    }

    /// Opens a `Watch` stream that emits a closing `Heartbeat` after every complete
    /// committed batch so HTTP-JSON pull callers can collect cleanly without splitting batches.
    pub(crate) async fn watch_with_boundaries(
        &self,
        request: Request<v1::WatchRequest>,
    ) -> Result<Response<super::watch_service::WatchStream>, Status> {
        self.watch_inner(request, true).await
    }

    async fn watch_inner(
        &self,
        request: Request<v1::WatchRequest>,
        emit_batch_boundary_heartbeat: bool,
    ) -> Result<Response<super::watch_service::WatchStream>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let ns = request_namespace(req.keyspace.as_ref());
        let ks = req
            .keyspace
            .as_ref()
            .map(|k| k.keyspace.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(tracked.ctx.keyspace.as_str());
        let verified = tracked
            .ctx
            .authorize_grpc(&meta, &peer, ns, Some(ks), AccessLevel::Read)
            .await?;
        let principal = verified
            .as_ref()
            .map_or_else(|| "anonymous".to_owned(), |v| v.identity.sub.clone());
        let token_expires_at_s = verified.and_then(|v| v.effective_expires_at_s);
        super::watch_service::start_watch_stream(
            tracked,
            req,
            principal,
            token_expires_at_s,
            emit_batch_boundary_heartbeat,
        )
        .await
    }

    async fn subscribe_inner(
        &self,
        request: Request<v1::SubscribeRequest>,
        emit_batch_boundary_heartbeat: bool,
    ) -> Result<Response<SubscribeStream>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        validate_subscribe_request(&req).map_err(|e| map_proto_error(&e))?;
        let ns = request_namespace(req.keyspace.as_ref());
        let ks = req
            .keyspace
            .as_ref()
            .map(|k| k.keyspace.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(tracked.ctx.keyspace.as_str());
        let verified = tracked
            .ctx
            .authorize_grpc(&meta, &peer, ns, Some(ks), AccessLevel::Read)
            .await?;
        if !tracked.ctx.partitions.has_keyspace(ns, ks).await {
            ensure_hosted_keyspace_or_moved(&tracked.ctx, req.keyspace.as_ref(), ns, ks).await?;
        }
        ensure_partition_belongs_to_keyspace(&tracked.ctx, ns, ks, &req.partition_id).await?;
        super::data_service::routing_guard::ensure_active_keyspace_for(&tracked.ctx, ns, ks)
            .await?;
        let start = resolve_request_start(&tracked.ctx, ns, ks, &req).await?;
        let feed_images = resolve_feed_images(&tracked.ctx, ns, ks).await;

        let Ok(stream_permit) =
            std::sync::Arc::clone(&tracked.ctx.feed_streams).try_acquire_owned()
        else {
            return Err(Status::resource_exhausted(
                "maximum concurrent feed stream limit reached",
            ));
        };
        let (tx, rx) = mpsc::channel(STREAM_CHANNEL_CAPACITY);
        let principal = verified
            .as_ref()
            .map_or_else(|| "anonymous".to_owned(), |v| v.identity.sub.clone());
        let cfg = StreamConfig {
            namespace: ns.to_owned(),
            keyspace: ks.to_owned(),
            partition_id: req.partition_id,
            consumer_group: (!req.consumer_group.is_empty()).then_some(req.consumer_group),
            principal,
            start,
            max_batch_size: req.max_batch_size as usize,
            feed_images,
            token_expires_at_s: verified.and_then(|v| v.effective_expires_at_s),
            emit_batch_boundary_heartbeat,
        };
        tokio::spawn(async move {
            let _permit = stream_permit;
            run_subscribe_loop(tracked, cfg, tx).await;
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

pub(crate) type SubscribeStream =
    Pin<Box<dyn Stream<Item = Result<v1::SubscribeItem, Status>> + Send + 'static>>;

pub(super) fn request_namespace(ks: Option<&v1::KeyspaceRef>) -> &str {
    ks.map(|k| k.namespace.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(strata_proto::validate::DEFAULT_NAMESPACE)
}

#[tonic::async_trait]
impl StrataFeed for StrataFeedService {
    type SubscribeStream = SubscribeStream;
    type WatchStream = super::watch_service::WatchStream;
    type ConsumeStream = super::consume_service::ConsumeStream;

    async fn subscribe(
        &self,
        request: Request<v1::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        self.subscribe_inner(request, false).await
    }

    async fn watch(
        &self,
        request: Request<v1::WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        self.watch_inner(request, false).await
    }

    async fn consume(
        &self,
        request: Request<tonic::Streaming<v1::ConsumeClientMsg>>,
    ) -> Result<Response<Self::ConsumeStream>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        super::consume_service::handle_consume_stream(tracked, request).await
    }

    async fn checkpoint(
        &self,
        request: Request<v1::CheckpointRequest>,
    ) -> Result<Response<v1::CheckpointResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        validate_checkpoint_request(&req).map_err(|e| map_proto_error(&e))?;
        let ns = request_namespace(req.keyspace.as_ref());
        let ks = req
            .keyspace
            .as_ref()
            .map(|k| k.keyspace.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(tracked.ctx.keyspace.as_str());
        tracked
            .ctx
            .authorize_grpc(&meta, &peer, ns, Some(ks), AccessLevel::Read)
            .await?;
        if !tracked.ctx.partitions.has_keyspace(ns, ks).await {
            ensure_hosted_keyspace(
                req.keyspace.as_ref(),
                &tracked.ctx.namespace,
                &tracked.ctx.keyspace,
            )?;
        }
        super::data_service::routing_guard::ensure_active_keyspace_for(&tracked.ctx, ns, ks)
            .await?;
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
            tracked.ctx.generation(),
            ns,
            ks,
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
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let ns = request_namespace(req.keyspace.as_ref());
        let ks = req
            .keyspace
            .as_ref()
            .map(|k| k.keyspace.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(tracked.ctx.keyspace.as_str());
        tracked
            .ctx
            .authorize_grpc(&meta, &peer, ns, Some(ks), AccessLevel::Read)
            .await?;
        if !tracked.ctx.partitions.has_keyspace(ns, ks).await {
            ensure_hosted_keyspace(
                req.keyspace.as_ref(),
                &tracked.ctx.namespace,
                &tracked.ctx.keyspace,
            )?;
        }
        super::data_service::routing_guard::ensure_active_keyspace_for(&tracked.ctx, ns, ks)
            .await?;
        validate_identifier("consumer_group", &req.consumer_group)
            .map_err(|e| map_proto_error(&e))?;
        let cursors = load_consumer_checkpoints(
            tracked.ctx.env.primary_store(),
            tracked.ctx.generation(),
            ns,
            ks,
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

async fn resolve_request_start(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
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
                ctx.generation(),
                namespace,
                keyspace,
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

pub(crate) async fn ensure_hosted_keyspace_or_moved(
    ctx: &ServerContext,
    req_ks: Option<&v1::KeyspaceRef>,
    ns: &str,
    ks: &str,
) -> Result<(), Status> {
    if ns == ctx.namespace && ks == ctx.keyspace {
        return Ok(());
    }
    super::data_service::routing_guard::ensure_active_keyspace_for(ctx, ns, ks).await?;
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let loaded = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = load_latest_routing(ctx.env.primary_store(), ctx.generation(), ns, ks) => {
            res.ok().map(|(table, _)| table)
        }
    };
    if let Some(table) = loaded {
        let routes = routing_table_to_proto_partitions(ctx, &table).unwrap_or_default();
        return Err(moved_status(
            table.version.get(),
            routes,
            format!("keyspace {ns}/{ks} is not hosted on this node"),
        ));
    }
    ensure_hosted_keyspace(req_ks, &ctx.namespace, &ctx.keyspace)
}

async fn resolve_feed_images(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
) -> FeedImagePolicy {
    match load_keyspace_schema(
        ctx.env.primary_store(),
        ctx.generation(),
        namespace,
        keyspace,
    )
    .await
    {
        Ok((schema, _)) => schema.feed_images,
        Err(_) => FeedImagePolicy::NewAndOld,
    }
}
