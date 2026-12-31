//! Forwarding `StrataFeed` service for [`super::GrpcFaultProxy`].

use strata_proto::v1;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_proto::v1::strata_feed_server::StrataFeed;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use super::{GrpcProxyInner, copy_strata_metadata, forward_req, forward_resp};

pub(super) struct ProxyFeed(pub(super) GrpcProxyInner);

fn spawn_stream_forwarder<T: Send + 'static>(
    mut stream: Streaming<T>,
) -> ReceiverStream<Result<T, Status>> {
    let (tx, rx) = mpsc::channel(32);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                () = tx.closed() => break,
                res = stream.message() => match res.transpose() {
                    Some(item) => {
                        if tx.send(item).await.is_err() {
                            break;
                        }
                    }
                    None => break,
                }
            }
        }
    });
    ReceiverStream::new(rx)
}

#[tonic::async_trait]
impl StrataFeed for ProxyFeed {
    type SubscribeStream = ReceiverStream<Result<v1::SubscribeItem, Status>>;
    type WatchStream = ReceiverStream<Result<v1::WatchItem, Status>>;
    type ConsumeStream = ReceiverStream<Result<v1::ConsumeServerMsg, Status>>;

    async fn subscribe(
        &self,
        request: Request<v1::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let _ = self.0.before_rpc("/strata.v1.StrataFeed/Subscribe").await?;
        let mut client = StrataFeedClient::new(self.0.channel.clone());
        let resp = client.subscribe(forward_req(request)).await?;
        let (meta, stream, _ext) = resp.into_parts();
        let mut out = Response::new(spawn_stream_forwarder(stream));
        *out.metadata_mut() = meta;
        Ok(out)
    }

    async fn checkpoint(
        &self,
        request: Request<v1::CheckpointRequest>,
    ) -> Result<Response<v1::CheckpointResponse>, Status> {
        let _ = self
            .0
            .before_rpc("/strata.v1.StrataFeed/Checkpoint")
            .await?;
        let mut client = StrataFeedClient::new(self.0.channel.clone());
        let resp = client.checkpoint(forward_req(request)).await?;
        Ok(forward_resp(resp))
    }

    async fn get_checkpoints(
        &self,
        request: Request<v1::GetCheckpointsRequest>,
    ) -> Result<Response<v1::GetCheckpointsResponse>, Status> {
        let _ = self
            .0
            .before_rpc("/strata.v1.StrataFeed/GetCheckpoints")
            .await?;
        let mut client = StrataFeedClient::new(self.0.channel.clone());
        let resp = client.get_checkpoints(forward_req(request)).await?;
        Ok(forward_resp(resp))
    }

    async fn watch(
        &self,
        request: Request<v1::WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let _ = self.0.before_rpc("/strata.v1.StrataFeed/Watch").await?;
        let mut client = StrataFeedClient::new(self.0.channel.clone());
        let resp = client.watch(forward_req(request)).await?;
        let (meta, stream, _ext) = resp.into_parts();
        let mut out = Response::new(spawn_stream_forwarder(stream));
        *out.metadata_mut() = meta;
        Ok(out)
    }

    async fn consume(
        &self,
        request: Request<Streaming<v1::ConsumeClientMsg>>,
    ) -> Result<Response<Self::ConsumeStream>, Status> {
        let _ = self.0.before_rpc("/strata.v1.StrataFeed/Consume").await?;
        let (meta, _ext, mut inbound) = request.into_parts();
        let (in_tx, in_rx) = mpsc::channel(32);
        let inbound_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    () = in_tx.closed() => break,
                    res = inbound.message() => match res {
                        Ok(Some(msg)) => {
                            if in_tx.send(msg).await.is_err() {
                                break;
                            }
                        }
                        _ => break,
                    }
                }
            }
        });
        let mut fwd = Request::new(ReceiverStream::new(in_rx));
        copy_strata_metadata(&meta, fwd.metadata_mut());
        let mut client = StrataFeedClient::new(self.0.channel.clone());
        let resp = match client.consume(fwd).await {
            Ok(r) => r,
            Err(status) => {
                inbound_task.abort();
                return Err(status);
            }
        };
        let (resp_meta, outbound, _ext) = resp.into_parts();
        let mut out = Response::new(spawn_stream_forwarder(outbound));
        *out.metadata_mut() = resp_meta;
        Ok(out)
    }
}
