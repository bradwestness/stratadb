//! Live `StrataFeed::Consume` bidirectional gRPC entrypoint and shared competing-consumer
//! conversion & validation helpers backed by [`DispatcherRegistry`].

pub(crate) mod ingest;
pub(crate) mod managed;
pub(crate) mod registry;
mod session;

use std::pin::Pin;
use std::time::Duration;

use strata_node::feed::{DispatchMode, LeasedRecord};
use strata_node::security::AccessLevel;
use strata_proto::peer_codec::validate_identifier;
use strata_proto::v1;
use strata_substrate::{Clock, Env};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status};

use super::auth::extract_grpc_peer_info;
use super::data_service::routing_guard::ensure_active_keyspace_for;
use super::feed_proto::{change_to_proto, ensure_partition_belongs_to_keyspace};
use super::feed_service::{ensure_hosted_keyspace_or_moved, request_namespace};
use super::{ServerContext, TrackedRpcContext, map_proto_error, wait_for_shutdown};

pub(crate) use ingest::ensure_local_partition_owner;
pub(crate) use managed::{DispatcherKey, ManagedDispatcher, RequestedConsumeConfig};
pub(crate) use registry::{DEFAULT_DISPATCHER_IDLE_TIMEOUT, DispatcherRegistry};

use self::session::{ConsumeSession, run_consume_session};

const CONSUME_CHANNEL_CAPACITY: usize = 64;
const INIT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const MAX_DELIVERY_IDS_PER_RPC: usize = 1024;
pub(crate) const MAX_NACK_REASON_BYTES: usize = 4096;

/// Output stream type returned by `StrataFeed::Consume`.
pub(crate) type ConsumeStream =
    Pin<Box<dyn Stream<Item = Result<v1::ConsumeServerMsg, Status>> + Send + 'static>>;

/// Truncates a `Nack` error reason cleanly on a UTF-8 char boundary so oversized reasons can
/// never exceed `MAX_DOCUMENT_BYTES` when persisted to `{ks}.deadletter.{consumer}`.
#[must_use]
pub(crate) fn truncate_reason(reason: &str) -> &str {
    if reason.len() <= MAX_NACK_REASON_BYTES {
        return reason;
    }
    let mut end = MAX_NACK_REASON_BYTES;
    while end > 0 && !reason.is_char_boundary(end) {
        end -= 1;
    }
    &reason[..end]
}

/// Converts a wire [`v1::ConsumeMode`] integer into `Option<DispatchMode>`, rejecting unknown
/// enum values with `InvalidArgument`.
pub(crate) fn parse_proto_consume_mode(raw: i32) -> Result<Option<DispatchMode>, Status> {
    match v1::ConsumeMode::try_from(raw) {
        Ok(v1::ConsumeMode::Unspecified) => Ok(None),
        Ok(v1::ConsumeMode::KeySticky) => Ok(Some(DispatchMode::KeySticky)),
        Ok(v1::ConsumeMode::Unordered) => Ok(Some(DispatchMode::Unordered)),
        Err(_) => Err(Status::invalid_argument(format!(
            "unrecognized ConsumeMode value {raw}"
        ))),
    }
}

/// Converts a [`LeasedRecord`] into its protobuf [`v1::LeasedChangeEvent`].
#[must_use]
pub(crate) fn leased_record_to_proto(
    ctx: &ServerContext,
    rec: LeasedRecord,
) -> v1::LeasedChangeEvent {
    let now_mono = ctx.env.clock().now().0;
    let now_wall_ms = ctx.env.clock().wall().0 / 1_000;
    let rem_ms = rec.lease_expires_at.0.saturating_sub(now_mono) / 1_000_000;
    v1::LeasedChangeEvent {
        delivery_id: rec.delivery_id,
        op_index: rec.record_id.op_index,
        attempt: rec.attempt,
        lease_expires_at_ms: now_wall_ms.saturating_add(rem_ms),
        change: Some(change_to_proto(rec.change)),
    }
}

/// Entrypoint for `StrataFeed::Consume` bidirectional gRPC streaming.
pub(crate) async fn handle_consume_stream(
    tracked: TrackedRpcContext,
    request: Request<tonic::Streaming<v1::ConsumeClientMsg>>,
) -> Result<Response<ConsumeStream>, Status> {
    if tracked.ctx.is_draining() {
        return Err(Status::unavailable("node is draining"));
    }
    let peer = extract_grpc_peer_info(&request);
    let (meta, _, mut inbound) = request.into_parts();
    let init = read_consume_init(&tracked.ctx, &mut inbound).await?;
    let (key, req_cfg, worker_id) = validate_and_resolve_init(&tracked.ctx, &init)?;
    let token_expires_at_s =
        authorize_and_verify_owner(&tracked.ctx, &meta, &peer, init.keyspace.as_ref(), &key)
            .await?;

    let worker_guard = tracked
        .ctx
        .dispatchers
        .attach_stream_worker(&tracked.ctx, &key, req_cfg)
        .await?;
    let session_worker_id = format!("{worker_id}#{}", worker_guard.managed().next_session_seq());
    let _ = tracked
        .ctx
        .dispatchers
        .refresh_and_flush_dlq(&tracked.ctx, &key, worker_guard.managed())
        .await?;

    let (tx, rx) = mpsc::channel(CONSUME_CHANNEL_CAPACITY);
    let session = ConsumeSession {
        tracked,
        key,
        worker_guard,
        session_worker_id,
        credits: init.initial_credits as usize,
        graceful_drain: false,
        token_expires_at_s,
    };
    tokio::spawn(async move {
        run_consume_session(session, inbound, tx).await;
    });
    Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
}

async fn read_consume_init(
    ctx: &ServerContext,
    inbound: &mut tonic::Streaming<v1::ConsumeClientMsg>,
) -> Result<v1::ConsumeInit, Status> {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let first_msg = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = tokio::time::timeout(INIT_HANDSHAKE_TIMEOUT, inbound.next()) => {
            res.map_err(|_| Status::deadline_exceeded("Consume handshake timed out waiting for Init"))?
                .ok_or_else(|| Status::invalid_argument("Consume stream closed before Init"))??
        }
    };
    match first_msg.msg {
        Some(v1::consume_client_msg::Msg::Init(init)) => Ok(init),
        _ => Err(Status::invalid_argument(
            "first Consume message must be ConsumeInit",
        )),
    }
}

async fn authorize_and_verify_owner(
    ctx: &ServerContext,
    meta: &tonic::metadata::MetadataMap,
    peer: &super::auth::GrpcPeerInfo,
    req_ks: Option<&v1::KeyspaceRef>,
    key: &DispatcherKey,
) -> Result<Option<u64>, Status> {
    let verified = ctx
        .authorize_grpc(
            meta,
            peer,
            &key.namespace,
            Some(&key.keyspace),
            AccessLevel::Read,
        )
        .await?;
    if !ctx
        .partitions
        .has_keyspace(&key.namespace, &key.keyspace)
        .await
    {
        ensure_hosted_keyspace_or_moved(ctx, req_ks, &key.namespace, &key.keyspace).await?;
    }
    ensure_partition_belongs_to_keyspace(ctx, &key.namespace, &key.keyspace, &key.partition_id)
        .await?;
    ensure_active_keyspace_for(ctx, &key.namespace, &key.keyspace).await?;
    let _owner_meta = ensure_local_partition_owner(ctx, key).await?;
    Ok(verified.and_then(|v| v.effective_expires_at_s))
}

fn validate_and_resolve_init(
    ctx: &ServerContext,
    init: &v1::ConsumeInit,
) -> Result<(DispatcherKey, RequestedConsumeConfig, String), Status> {
    let ns = request_namespace(init.keyspace.as_ref());
    let ks = init
        .keyspace
        .as_ref()
        .map(|k| k.keyspace.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(ctx.keyspace.as_str());
    validate_identifier("namespace", ns).map_err(|e| map_proto_error(&e))?;
    validate_identifier("keyspace", ks).map_err(|e| map_proto_error(&e))?;
    validate_identifier("consumer_group", &init.consumer_group).map_err(|e| map_proto_error(&e))?;
    validate_identifier("partition_id", &init.partition_id).map_err(|e| map_proto_error(&e))?;
    validate_identifier("worker_id", &init.worker_id).map_err(|e| map_proto_error(&e))?;
    let req_cfg = RequestedConsumeConfig {
        mode: parse_proto_consume_mode(init.mode)?,
        visibility_timeout_ms: init.visibility_timeout_ms,
        max_delivery_attempts: init.max_delivery_attempts,
    };
    req_cfg.validate()?;
    let key = DispatcherKey {
        namespace: ns.to_owned(),
        keyspace: ks.to_owned(),
        consumer_group: init.consumer_group.clone(),
        partition_id: init.partition_id.clone(),
    };
    Ok((key, req_cfg, init.worker_id.clone()))
}
