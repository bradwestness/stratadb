//! Live `tonic` gRPC router construction with message-size, concurrency, keepalive, and TLS bounds.

use std::sync::Arc;
use std::time::Duration;

use strata_proto::peer::v1::peer_replication_server::PeerReplicationServer;
use strata_proto::peer_codec::MAX_PEER_MESSAGE_BYTES;
use strata_proto::v1::strata_admin_server::StrataAdminServer;
use strata_proto::v1::strata_data_server::StrataDataServer;
use strata_proto::v1::strata_feed_server::StrataFeedServer;
use tonic::transport::server::Router;

use super::admin_service::StrataAdminService;
use super::data_service::StrataDataService;
use super::feed_service::StrataFeedService;
use super::peer_service::PeerReplicationService;
use super::{
    MAX_ADMIN_MESSAGE_BYTES, MAX_CONCURRENT_STREAMS_PER_CONNECTION, MAX_DATA_MESSAGE_BYTES,
    ServerContext,
};

const CONCURRENCY_LIMIT_PER_CONNECTION: usize = 256;
const HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);
const HTTP2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);
const TCP_KEEPALIVE: Duration = Duration::from_secs(60);

/// Builds a `tonic` gRPC [`Router`] with `PeerReplication`, `StrataData`, and `StrataAdmin`
/// wired with strict message-size, stream-concurrency, and keepalive bounds.
pub fn build_grpc_router(ctx: &Arc<ServerContext>) -> Router {
    build_grpc_router_with_tls(ctx, None).expect("plaintext tonic server builder is infallible")
}

/// Builds a `tonic` gRPC [`Router`] with optional server TLS / mTLS configuration.
pub fn build_grpc_router_with_tls(
    ctx: &Arc<ServerContext>,
    tls: Option<tonic::transport::ServerTlsConfig>,
) -> Result<Router, tonic::transport::Error> {
    let peer_svc = PeerReplicationServer::new(PeerReplicationService::new(Arc::downgrade(ctx)))
        .max_decoding_message_size(MAX_PEER_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_PEER_MESSAGE_BYTES);
    let data_svc = StrataDataServer::new(StrataDataService::new(Arc::downgrade(ctx)))
        .max_decoding_message_size(MAX_DATA_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_DATA_MESSAGE_BYTES);
    let admin_svc = StrataAdminServer::new(StrataAdminService::new(Arc::downgrade(ctx)))
        .max_decoding_message_size(MAX_ADMIN_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_ADMIN_MESSAGE_BYTES);
    let feed_svc = StrataFeedServer::new(StrataFeedService::new(Arc::downgrade(ctx)))
        .max_decoding_message_size(MAX_DATA_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_DATA_MESSAGE_BYTES);

    let mut builder = tonic::transport::Server::builder()
        .tcp_nodelay(true)
        .tcp_keepalive(Some(TCP_KEEPALIVE))
        .http2_keepalive_interval(Some(HTTP2_KEEPALIVE_INTERVAL))
        .http2_keepalive_timeout(Some(HTTP2_KEEPALIVE_TIMEOUT))
        .max_concurrent_streams(MAX_CONCURRENT_STREAMS_PER_CONNECTION)
        .concurrency_limit_per_connection(CONCURRENCY_LIMIT_PER_CONNECTION);
    if let Some(tls_cfg) = tls {
        builder = builder.tls_config(tls_cfg)?;
    }
    Ok(builder
        .add_service(peer_svc)
        .add_service(data_svc)
        .add_service(admin_svc)
        .add_service(feed_svc))
}
