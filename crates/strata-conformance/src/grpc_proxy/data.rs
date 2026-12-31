//! Forwarding `StrataData` service for [`super::GrpcFaultProxy`].

use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_data_server::StrataData;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use super::{GrpcProxyInner, forward_req, forward_resp};

pub(super) struct ProxyData(pub(super) GrpcProxyInner);

macro_rules! impl_proxy_data {
    ($(($fn_name:ident, $path:literal, $req:ty, $resp:ty)),* $(,)?) => {
        #[tonic::async_trait]
        impl StrataData for ProxyData {
            type GetManyStream = ReceiverStream<Result<v1::GetManyItem, Status>>;
            type SnapshotStream = ReceiverStream<Result<v1::SnapshotBatch, Status>>;

            async fn get_many(
                &self,
                request: Request<v1::GetManyRequest>,
            ) -> Result<Response<Self::GetManyStream>, Status> {
                let _ = self.0.before_rpc("/strata.v1.StrataData/GetMany").await?;
                let mut client = StrataDataClient::new(self.0.channel.clone());
                let resp = client.get_many(forward_req(request)).await?;
                let (meta, mut stream, _ext) = resp.into_parts();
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
                let mut out = Response::new(ReceiverStream::new(rx));
                *out.metadata_mut() = meta;
                Ok(out)
            }

            async fn explain(
                &self,
                request: Request<v1::ExplainRequest>,
            ) -> Result<Response<v1::ExplainResponse>, Status> {
                let rewrite_field = self.0.before_rpc("/strata.v1.StrataData/Explain").await?;
                let mut client = StrataDataClient::new(self.0.channel.clone());
                let resp = client.explain(forward_req(request)).await?;
                let (meta, mut body, _ext) = resp.into_parts();
                if rewrite_field.as_deref() == Some("mode") {
                    body.mode = v1::ScanPlanMode::Unspecified as i32;
                }
                let mut out = Response::new(body);
                *out.metadata_mut() = meta;
                Ok(out)
            }

            async fn snapshot(
                &self,
                request: Request<v1::SnapshotRequest>,
            ) -> Result<Response<Self::SnapshotStream>, Status> {
                let _ = self.0.before_rpc("/strata.v1.StrataData/Snapshot").await?;
                let mut client = StrataDataClient::new(self.0.channel.clone());
                let resp = client.snapshot(forward_req(request)).await?;
                let (meta, mut stream, _ext) = resp.into_parts();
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
                let mut out = Response::new(ReceiverStream::new(rx));
                *out.metadata_mut() = meta;
                Ok(out)
            }

            $(
                async fn $fn_name(&self, request: Request<$req>) -> Result<Response<$resp>, Status> {
                    let _ = self.0.before_rpc($path).await?;
                    let mut client = StrataDataClient::new(self.0.channel.clone());
                    let resp = client.$fn_name(forward_req(request)).await?;
                    Ok(forward_resp(resp))
                }
            )*
        }
    };
}

impl_proxy_data!(
    (
        get,
        "/strata.v1.StrataData/Get",
        v1::GetRequest,
        v1::GetResponse
    ),
    (
        put,
        "/strata.v1.StrataData/Put",
        v1::PutRequest,
        v1::PutResponse
    ),
    (
        patch,
        "/strata.v1.StrataData/Patch",
        v1::PatchRequest,
        v1::PatchResponse
    ),
    (
        delete,
        "/strata.v1.StrataData/Delete",
        v1::DeleteRequest,
        v1::DeleteResponse
    ),
    (
        delete_range,
        "/strata.v1.StrataData/DeleteRange",
        v1::DeleteRangeRequest,
        v1::DeleteRangeResponse
    ),
    (
        batch,
        "/strata.v1.StrataData/Batch",
        v1::BatchRequest,
        v1::BatchResponse
    ),
    (
        scan,
        "/strata.v1.StrataData/Scan",
        v1::ScanRequest,
        v1::ScanResponse
    ),
    (
        history,
        "/strata.v1.StrataData/History",
        v1::HistoryRequest,
        v1::HistoryResponse
    ),
    (
        aggregate,
        "/strata.v1.StrataData/Aggregate",
        v1::AggregateRequest,
        v1::AggregateResponse
    ),
);
