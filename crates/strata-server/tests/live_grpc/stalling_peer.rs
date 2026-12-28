use std::pin::Pin;
use std::sync::Arc;

use futures::Stream;
use strata_proto::peer::v1 as peer_v1;
use strata_proto::peer::v1::peer_replication_server::PeerReplication;
use tokio::sync::Notify;
use tonic::{Request, Response, Status, Streaming};

pub(super) struct StallingPeerService {
    pub(super) read_index_entered: Arc<Notify>,
    pub(super) append_entered: Arc<Notify>,
    pub(super) release: Arc<Notify>,
}

#[tonic::async_trait]
impl PeerReplication for StallingPeerService {
    type AppendStreamStream =
        Pin<Box<dyn Stream<Item = Result<peer_v1::AppendResponse, Status>> + Send + 'static>>;
    type FetchLogStream =
        Pin<Box<dyn Stream<Item = Result<peer_v1::FetchLogChunk, Status>> + Send + 'static>>;
    type FollowStream =
        Pin<Box<dyn Stream<Item = Result<peer_v1::FollowFrame, Status>> + Send + 'static>>;

    async fn append(
        &self,
        _request: Request<peer_v1::AppendRequest>,
    ) -> Result<Response<peer_v1::AppendResponse>, Status> {
        self.append_entered.notify_waiters();
        self.release.notified().await;
        Err(Status::unavailable("mock peer released"))
    }

    async fn append_stream(
        &self,
        _request: Request<Streaming<peer_v1::AppendRequest>>,
    ) -> Result<Response<Self::AppendStreamStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn probe(
        &self,
        _request: Request<peer_v1::ProbeRequest>,
    ) -> Result<Response<peer_v1::ProbeResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn read_index(
        &self,
        _request: Request<peer_v1::ReadIndexRequest>,
    ) -> Result<Response<peer_v1::ReadIndexResponse>, Status> {
        self.read_index_entered.notify_waiters();
        self.release.notified().await;
        Err(Status::unavailable("mock peer released"))
    }

    async fn fetch_log(
        &self,
        _request: Request<peer_v1::FetchLogRequest>,
    ) -> Result<Response<Self::FetchLogStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn heartbeat(
        &self,
        _request: Request<peer_v1::HeartbeatRequest>,
    ) -> Result<Response<peer_v1::HeartbeatResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn head_changed(
        &self,
        _request: Request<peer_v1::HeadChangedRequest>,
    ) -> Result<Response<peer_v1::HeadChangedResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn follow(
        &self,
        _request: Request<peer_v1::FollowRequest>,
    ) -> Result<Response<Self::FollowStream>, Status> {
        Err(Status::unimplemented("unused"))
    }
}
