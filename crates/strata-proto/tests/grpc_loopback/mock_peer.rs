use std::pin::Pin;

use bytes::Bytes;
use futures::Stream;
use strata_proto::peer::v1 as peer_v1;
use strata_proto::peer::v1::peer_replication_server::PeerReplication;
use strata_proto::peer_codec::{
    validate_append_request, validate_fetch_log_request, validate_follow_request,
    validate_heartbeat_request, validate_probe_request,
};
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status, Streaming};

#[derive(Default)]
pub(super) struct MockPeerService;

pub(super) fn async_stream_responses<F, T>(
    fut: F,
) -> Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>
where
    F: std::future::Future<Output = Result<Vec<Result<T, Status>>, Status>> + Send + 'static,
    T: Send + 'static,
{
    let s = futures::StreamExt::flat_map(futures::stream::once(fut), |res| match res {
        Ok(items) => futures::stream::iter(items),
        Err(err) => futures::stream::iter(vec![Err(err)]),
    });
    Box::pin(s)
}

#[tonic::async_trait]
impl PeerReplication for MockPeerService {
    type AppendStreamStream =
        Pin<Box<dyn Stream<Item = Result<peer_v1::AppendResponse, Status>> + Send>>;
    type FetchLogStream =
        Pin<Box<dyn Stream<Item = Result<peer_v1::FetchLogChunk, Status>> + Send>>;
    type FollowStream = Pin<Box<dyn Stream<Item = Result<peer_v1::FollowFrame, Status>> + Send>>;

    async fn append(
        &self,
        request: Request<peer_v1::AppendRequest>,
    ) -> Result<Response<peer_v1::AppendResponse>, Status> {
        let req = request.into_inner();
        validate_append_request(&req).map_err(|e| Status::invalid_argument(e.to_string()))?;
        let durable = req
            .entries
            .last()
            .map_or(req.prev.map_or(0, |p| p.position), |e| e.position);
        Ok(Response::new(peer_v1::AppendResponse {
            result: Some(peer_v1::append_response::Result::Accepted(
                peer_v1::AppendAccepted {
                    promised_epoch: req.epoch,
                    durable_position: durable,
                },
            )),
        }))
    }

    async fn append_stream(
        &self,
        request: Request<Streaming<peer_v1::AppendRequest>>,
    ) -> Result<Response<Self::AppendStreamStream>, Status> {
        let mut inbound = request.into_inner();
        let outbound = async_stream_responses(async move {
            let mut responses = Vec::new();
            while let Some(item) = inbound.next().await {
                let req = item?;
                validate_append_request(&req)
                    .map_err(|e| Status::invalid_argument(e.to_string()))?;
                let durable = req
                    .entries
                    .last()
                    .map_or(req.prev.map_or(0, |p| p.position), |e| e.position);
                responses.push(Ok(peer_v1::AppendResponse {
                    result: Some(peer_v1::append_response::Result::Accepted(
                        peer_v1::AppendAccepted {
                            promised_epoch: req.epoch,
                            durable_position: durable,
                        },
                    )),
                }));
            }
            Ok::<_, Status>(responses)
        });
        Ok(Response::new(outbound))
    }

    async fn probe(
        &self,
        request: Request<peer_v1::ProbeRequest>,
    ) -> Result<Response<peer_v1::ProbeResponse>, Status> {
        let req = request.into_inner();
        validate_probe_request(&req).map_err(|e| Status::invalid_argument(e.to_string()))?;
        Ok(Response::new(peer_v1::ProbeResponse {
            result: Some(peer_v1::probe_response::Result::Ok(peer_v1::ProbeOk {
                promised_epoch: req.epoch,
                last_point: Some(peer_v1::LogPoint {
                    position: 1,
                    epoch: req.epoch,
                }),
                commit_index: 1,
                min_witness_point: Some(peer_v1::LogPoint {
                    position: 0,
                    epoch: 0,
                }),
                entries: vec![],
            })),
        }))
    }

    async fn read_index(
        &self,
        request: Request<peer_v1::ReadIndexRequest>,
    ) -> Result<Response<peer_v1::ReadIndexResponse>, Status> {
        let req = request.into_inner();
        Ok(Response::new(peer_v1::ReadIndexResponse {
            result: Some(peer_v1::read_index_response::Result::Confirmed(
                peer_v1::ReadIndexConfirmed {
                    promised_epoch: req.epoch,
                },
            )),
        }))
    }

    async fn fetch_log(
        &self,
        request: Request<peer_v1::FetchLogRequest>,
    ) -> Result<Response<Self::FetchLogStream>, Status> {
        let req = request.into_inner();
        validate_fetch_log_request(&req).map_err(|e| Status::invalid_argument(e.to_string()))?;
        let chunk = peer_v1::FetchLogChunk {
            epoch: req.min_epoch.max(1),
            commit_index: req.from_position,
            entries: vec![peer_v1::LogEntry {
                position: req.from_position,
                epoch: req.min_epoch.max(1),
                payload: Bytes::from_static(b"\x02entry"),
                stle_frame: Bytes::new(),
            }],
            reached_tip: true,
        };
        Ok(Response::new(Box::pin(tokio_stream::iter(vec![Ok(chunk)]))))
    }

    async fn heartbeat(
        &self,
        request: Request<peer_v1::HeartbeatRequest>,
    ) -> Result<Response<peer_v1::HeartbeatResponse>, Status> {
        let req = request.into_inner();
        validate_heartbeat_request(&req).map_err(|e| Status::invalid_argument(e.to_string()))?;
        let durable_position = req.commit_point.map_or(0, |pt| pt.position);
        Ok(Response::new(peer_v1::HeartbeatResponse {
            result: Some(peer_v1::heartbeat_response::Result::Ack(
                peer_v1::HeartbeatAck {
                    promised_epoch: req.epoch,
                    durable_position,
                    wall_clock_us: req.wall_clock_us,
                },
            )),
        }))
    }

    async fn head_changed(
        &self,
        _request: Request<peer_v1::HeadChangedRequest>,
    ) -> Result<Response<peer_v1::HeadChangedResponse>, Status> {
        Ok(Response::new(peer_v1::HeadChangedResponse {}))
    }

    async fn follow(
        &self,
        request: Request<peer_v1::FollowRequest>,
    ) -> Result<Response<Self::FollowStream>, Status> {
        let req = request.into_inner();
        validate_follow_request(&req).map_err(|e| Status::invalid_argument(e.to_string()))?;
        Ok(Response::new(Box::pin(tokio_stream::empty())))
    }
}
