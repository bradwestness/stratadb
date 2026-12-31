//! Live `strata.peer.v1.PeerReplication` gRPC service backed by [`ReplicaState`]
//! and the node's local [`strata_substrate::LogDevice`].

mod fetch;
mod follow;
mod head_changed;

use std::pin::Pin;
use std::sync::Weak;

use futures::Stream;
use strata_host::peer_bridge::{
    append_request_from_proto, append_response_to_proto, probe_request_from_proto,
    probe_response_to_proto, read_index_request_from_proto, read_index_response_to_proto,
};
use strata_node::repl::{HeartbeatOutcome, ReplicaState};
use strata_proto::peer::v1;
use strata_proto::peer::v1::peer_replication_server::PeerReplication;
use strata_proto::peer_codec::{
    log_point_from_proto, validate_fetch_log_request, validate_head_changed_request,
    validate_heartbeat_request, validate_heartbeat_response, validate_identifier,
};
use strata_substrate::{Clock, Env, Epoch, LogPosition};
use tokio::sync::{mpsc, watch};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use crate::env::ConfiguredLogDevice;
use crate::grpc::partitions::PeerReplicaHandle;

use self::fetch::{build_fetch_chunk, read_fetch_slice, stream_remaining_fetch_chunks};

use super::{
    ServerContext, TrackedRpcContext, map_proto_error, map_repl_error, upgrade_active_ctx,
};

const APPEND_STREAM_CHANNEL_CAPACITY: usize = 64;
const FETCH_STREAM_CHANNEL_CAPACITY: usize = 2;

/// `strata.peer.v1.PeerReplication` tonic service adapter.
pub struct PeerReplicationService {
    ctx: Weak<ServerContext>,
}

impl PeerReplicationService {
    /// Creates a new peer replication service bound weakly to `ctx`.
    #[must_use]
    pub const fn new(ctx: Weak<ServerContext>) -> Self {
        Self { ctx }
    }
}

async fn resolve_replica_handle(
    ctx: &ServerContext,
    partition_id: &str,
    not_found_on_missing: bool,
) -> Result<PeerReplicaHandle, Status> {
    ctx.partitions
        .resolve_peer_replica(ctx, partition_id)
        .await
        .map_err(|status| {
            if !not_found_on_missing && status.code() == tonic::Code::NotFound {
                Status::invalid_argument(status.message())
            } else {
                status
            }
        })
}

#[tonic::async_trait]
impl PeerReplication for PeerReplicationService {
    type AppendStreamStream =
        Pin<Box<dyn Stream<Item = Result<v1::AppendResponse, Status>> + Send + 'static>>;
    type FetchLogStream =
        Pin<Box<dyn Stream<Item = Result<v1::FetchLogChunk, Status>> + Send + 'static>>;
    type FollowStream = follow::FollowStream;

    async fn append(
        &self,
        request: Request<v1::AppendRequest>,
    ) -> Result<Response<v1::AppendResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        tracked.ctx.authorize_peer_grpc(&request).await?;
        let proto_req = request.into_inner();
        validate_identifier("partition_id", &proto_req.partition_id)
            .map_err(|e| map_proto_error(&e))?;
        let handle = resolve_replica_handle(&tracked.ctx, &proto_req.partition_id, false).await?;
        let resp = handle_single_append(handle.replica(), handle.log(), proto_req).await?;
        Ok(Response::new(resp))
    }

    async fn append_stream(
        &self,
        request: Request<Streaming<v1::AppendRequest>>,
    ) -> Result<Response<Self::AppendStreamStream>, Status> {
        // Validate peer auth, log availability, and shutdown state up front before spawning.
        let tracked = upgrade_active_ctx(&self.ctx)?;
        tracked.ctx.authorize_peer_grpc(&request).await?;
        if tracked.ctx.env.log_device().is_none() {
            return Err(Status::failed_precondition(
                "node has no local log device configured",
            ));
        }
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        if *shutdown_rx.borrow() {
            return Err(Status::unavailable("server shutting down"));
        }
        let inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(APPEND_STREAM_CHANNEL_CAPACITY);

        tokio::spawn(async move {
            run_append_stream(tracked, inbound, tx, &mut shutdown_rx).await;
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn probe(
        &self,
        request: Request<v1::ProbeRequest>,
    ) -> Result<Response<v1::ProbeResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        tracked.ctx.authorize_peer_grpc(&request).await?;
        let domain_req =
            probe_request_from_proto(request.into_inner()).map_err(|e| map_proto_error(&e))?;
        let handle = resolve_replica_handle(&tracked.ctx, &domain_req.partition_id, false).await?;
        let domain_resp = handle
            .replica()
            .handle_probe(handle.log(), &domain_req)
            .await
            .map_err(|e| map_repl_error(&e))?;
        let proto_resp = probe_response_to_proto(&domain_resp)
            .map_err(|e| Status::internal(format!("encode probe response: {e}")))?;
        Ok(Response::new(proto_resp))
    }

    async fn read_index(
        &self,
        request: Request<v1::ReadIndexRequest>,
    ) -> Result<Response<v1::ReadIndexResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        tracked.ctx.authorize_peer_grpc(&request).await?;
        let domain_req =
            read_index_request_from_proto(request.into_inner()).map_err(|e| map_proto_error(&e))?;
        let handle = resolve_replica_handle(&tracked.ctx, &domain_req.partition_id, false).await?;
        let domain_resp = handle
            .replica()
            .handle_read_index(handle.log(), &domain_req)
            .await
            .map_err(|e| map_repl_error(&e))?;
        let proto_resp = read_index_response_to_proto(&domain_resp)
            .map_err(|e| Status::internal(format!("encode read_index response: {e}")))?;
        Ok(Response::new(proto_resp))
    }

    async fn fetch_log(
        &self,
        request: Request<v1::FetchLogRequest>,
    ) -> Result<Response<Self::FetchLogStream>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        tracked.ctx.authorize_peer_grpc(&request).await?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        if *shutdown_rx.borrow() {
            return Err(Status::unavailable("server shutting down"));
        }
        let req = request.into_inner();
        validate_fetch_log_request(&req).map_err(|e| map_proto_error(&e))?;
        let fetch_all = req.mode == v1::FetchMode::All as i32;
        let max_total = usize::try_from(req.max_entries).unwrap_or(usize::MAX);
        let handle = resolve_replica_handle(&tracked.ctx, &req.partition_id, true).await?;
        let first_slice = read_fetch_slice(
            &handle,
            &req.partition_id,
            Epoch(req.min_epoch),
            LogPosition(req.from_position),
            max_total,
            fetch_all,
        )
        .await?;
        let first_chunk = build_fetch_chunk(&first_slice)?;
        let (tx, rx) = mpsc::channel(FETCH_STREAM_CHANNEL_CAPACITY);

        tokio::spawn(async move {
            stream_remaining_fetch_chunks(
                tracked,
                handle,
                req,
                fetch_all,
                first_chunk,
                max_total,
                tx,
                &mut shutdown_rx,
            )
            .await;
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn heartbeat(
        &self,
        request: Request<v1::HeartbeatRequest>,
    ) -> Result<Response<v1::HeartbeatResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        tracked.ctx.authorize_peer_grpc(&request).await?;
        let req = request.into_inner();
        validate_heartbeat_request(&req).map_err(|e| map_proto_error(&e))?;
        let handle = resolve_replica_handle(&tracked.ctx, &req.partition_id, false).await?;
        let commit_point = log_point_from_proto(req.commit_point, "commit_point")
            .map_err(|e| map_proto_error(&e))?;
        let outcome = handle
            .replica()
            .handle_heartbeat(
                handle.log(),
                &req.partition_id,
                Epoch(req.epoch),
                commit_point,
            )
            .await
            .map_err(|e| map_repl_error(&e))?;
        if matches!(outcome, HeartbeatOutcome::Ack { .. }) && req.wall_clock_us > 0 {
            tracked
                .ctx
                .record_external_wall(req.wall_clock_us, tracked.ctx.env.clock().now());
        }
        let local_wall_us = tracked.ctx.env.clock().wall().0;
        let result = match outcome {
            HeartbeatOutcome::Ack {
                promised_epoch,
                durable_position,
            } => v1::heartbeat_response::Result::Ack(v1::HeartbeatAck {
                promised_epoch: promised_epoch.0,
                durable_position: durable_position.0,
                wall_clock_us: local_wall_us,
            }),
            HeartbeatOutcome::Fenced { promised_epoch } => {
                v1::heartbeat_response::Result::Fenced(v1::PeerFenced {
                    promised_epoch: promised_epoch.0,
                })
            }
        };
        let resp = v1::HeartbeatResponse {
            result: Some(result),
        };
        validate_heartbeat_response(&resp)
            .map_err(|e| Status::internal(format!("encode heartbeat response: {e}")))?;
        Ok(Response::new(resp))
    }

    async fn head_changed(
        &self,
        request: Request<v1::HeadChangedRequest>,
    ) -> Result<Response<v1::HeadChangedResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        tracked.ctx.authorize_peer_grpc(&request).await?;
        let req = request.into_inner();
        validate_head_changed_request(&req).map_err(|e| map_proto_error(&e))?;
        head_changed::react_to_head_changed(&tracked.ctx, &req).await;
        Ok(Response::new(v1::HeadChangedResponse {}))
    }

    async fn follow(
        &self,
        request: Request<v1::FollowRequest>,
    ) -> Result<Response<Self::FollowStream>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        tracked.ctx.authorize_peer_grpc(&request).await?;
        follow::handle_follow(tracked, request.into_inner()).await
    }
}

async fn run_append_stream(
    tracked: TrackedRpcContext,
    mut inbound: Streaming<v1::AppendRequest>,
    tx: mpsc::Sender<Result<v1::AppendResponse, Status>>,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    loop {
        if *shutdown_rx.borrow() {
            let _ = tx.try_send(Err(Status::unavailable("server shutting down")));
            break;
        }
        let next_item = tokio::select! {
            biased;
            res = shutdown_rx.changed() => {
                if res.is_err() || *shutdown_rx.borrow() {
                    let _ = tx.try_send(Err(Status::unavailable("server shutting down")));
                    break;
                }
                continue;
            }
            () = tx.closed() => break,
            item = inbound.next() => item,
        };
        let Some(item) = next_item else {
            break;
        };
        let outcome = match item {
            Ok(proto_req) => {
                if let Err(err) = validate_identifier("partition_id", &proto_req.partition_id) {
                    Err(map_proto_error(&err))
                } else {
                    match resolve_replica_handle(&tracked.ctx, &proto_req.partition_id, false).await
                    {
                        Ok(handle) => {
                            handle_single_append(handle.replica(), handle.log(), proto_req).await
                        }
                        Err(status) => Err(status),
                    }
                }
            }
            Err(status) => Err(status),
        };
        let is_err = outcome.is_err();
        if !send_or_shutdown(&tx, shutdown_rx, outcome).await || is_err {
            break;
        }
    }
}

async fn send_or_shutdown<T>(
    tx: &mpsc::Sender<Result<T, Status>>,
    shutdown_rx: &mut watch::Receiver<bool>,
    item: Result<T, Status>,
) -> bool {
    match tx.try_send(item) {
        Ok(()) => true,
        Err(mpsc::error::TrySendError::Closed(_)) => false,
        Err(mpsc::error::TrySendError::Full(item)) => {
            if *shutdown_rx.borrow() {
                return false;
            }
            let send_fut = tx.send(item);
            tokio::pin!(send_fut);
            loop {
                tokio::select! {
                    biased;
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            return false;
                        }
                    }
                    res = &mut send_fut => return res.is_ok(),
                }
            }
        }
    }
}

async fn handle_single_append(
    replica: &ReplicaState,
    log: &ConfiguredLogDevice,
    proto_req: v1::AppendRequest,
) -> Result<v1::AppendResponse, Status> {
    let domain_req = append_request_from_proto(proto_req).map_err(|e| map_proto_error(&e))?;
    let domain_resp = replica
        .handle_append(log, &domain_req)
        .await
        .map_err(|e| map_repl_error(&e))?;
    append_response_to_proto(&domain_resp)
        .map_err(|e| Status::internal(format!("encode append response: {e}")))
}
