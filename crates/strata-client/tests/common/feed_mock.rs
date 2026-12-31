//! Shared mock gRPC node for `feed_lifecycle` regression tests.
#![allow(dead_code, unused_imports)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use strata_node::feed::SnapshotHandoffBuilder;
use strata_proto::v1;
use strata_proto::v1::strata_admin_server::StrataAdmin;
use strata_proto::v1::strata_data_server::StrataData;
use strata_proto::v1::strata_feed_server::StrataFeed;
use strata_substrate::LogPosition;
use stratadb_client::{
    AccessToken, ClientConfig, ClientError, FeedItemEvent, FeedStartMode, FnTokenProvider,
    KeyElement, KeyspaceRef, OnPositionExpired, StrataClient,
};
use tokio::sync::{Mutex, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use super::{
    BoxStream, encoded_str, make_change, make_sealed, not_owner_status, position_expired_status,
    route, spawn_counting_server,
};

type SubHandler = Arc<
    dyn Fn(
            v1::SubscribeRequest,
            Option<String>,
        ) -> Result<Vec<Result<v1::SubscribeItem, Status>>, Status>
        + Send
        + Sync,
>;

#[derive(Clone)]
pub struct FeedMockNode {
    pub routing: Arc<Mutex<Vec<v1::PartitionRoute>>>,
    pub hosted_partitions: Arc<Mutex<BTreeMap<String, bool>>>,
    /// When `true` for a partition, the stream stays open forever after emitting queued items.
    pub keep_open: Arc<Mutex<BTreeMap<String, bool>>>,
    pub handler: SubHandler,
    pub seen_requests: Arc<Mutex<Vec<v1::SubscribeRequest>>>,
}

impl FeedMockNode {
    pub fn new(handler: SubHandler) -> Self {
        Self {
            routing: Arc::new(Mutex::new(Vec::new())),
            hosted_partitions: Arc::new(Mutex::new(BTreeMap::new())),
            keep_open: Arc::new(Mutex::new(BTreeMap::new())),
            handler,
            seen_requests: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

#[tonic::async_trait]
impl StrataAdmin for FeedMockNode {
    async fn get_routing(
        &self,
        _: Request<v1::GetRoutingRequest>,
    ) -> Result<Response<v1::GetRoutingResponse>, Status> {
        Ok(Response::new(v1::GetRoutingResponse {
            routing_version: 1,
            unchanged: false,
            partitions: self.routing.lock().await.clone(),
        }))
    }
    async fn health(
        &self,
        _: Request<v1::HealthRequest>,
    ) -> Result<Response<v1::HealthResponse>, Status> {
        Ok(Response::new(v1::HealthResponse {
            node_id: "feed-mock".to_owned(),
            zone: "z1".to_owned(),
            ready: true,
            version: "test".to_owned(),
        }))
    }
    async fn create_keyspace(
        &self,
        _: Request<v1::CreateKeyspaceRequest>,
    ) -> Result<Response<v1::CreateKeyspaceResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn describe_keyspace(
        &self,
        _: Request<v1::DescribeKeyspaceRequest>,
    ) -> Result<Response<v1::DescribeKeyspaceResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn list_keyspaces(
        &self,
        _: Request<v1::ListKeyspacesRequest>,
    ) -> Result<Response<v1::ListKeyspacesResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn apply_schema(
        &self,
        _: Request<v1::ApplySchemaRequest>,
    ) -> Result<Response<v1::ApplySchemaResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn drop_keyspace(
        &self,
        _: Request<v1::DropKeyspaceRequest>,
    ) -> Result<Response<v1::DropKeyspaceResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn undrop_keyspace(
        &self,
        _: Request<v1::UndropKeyspaceRequest>,
    ) -> Result<Response<v1::UndropKeyspaceResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn get_index_advice(
        &self,
        _: Request<v1::GetIndexAdviceRequest>,
    ) -> Result<Response<v1::GetIndexAdviceResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn split_partition(
        &self,
        _: Request<v1::SplitPartitionRequest>,
    ) -> Result<Response<v1::SplitPartitionResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn ensure_consumer(
        &self,
        _: Request<v1::EnsureConsumerRequest>,
    ) -> Result<Response<v1::EnsureConsumerResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn list_consumers(
        &self,
        _: Request<v1::ListConsumersRequest>,
    ) -> Result<Response<v1::ListConsumersResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn drop_consumer(
        &self,
        _: Request<v1::DropConsumerRequest>,
    ) -> Result<Response<v1::DropConsumerResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn drain_node(
        &self,
        _: Request<v1::DrainNodeRequest>,
    ) -> Result<Response<v1::DrainNodeResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn scrub(
        &self,
        _: Request<v1::ScrubRequest>,
    ) -> Result<Response<v1::ScrubResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn restore_to_point(
        &self,
        _: Request<v1::RestoreToPointRequest>,
    ) -> Result<Response<v1::RestoreToPointResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn restore_cluster(
        &self,
        _: Request<v1::RestoreClusterRequest>,
    ) -> Result<Response<v1::RestoreClusterResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn unsafe_recover(
        &self,
        _: Request<v1::UnsafeRecoverRequest>,
    ) -> Result<Response<v1::UnsafeRecoverResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn set_upgrade_gate(
        &self,
        _: Request<v1::SetUpgradeGateRequest>,
    ) -> Result<Response<v1::SetUpgradeGateResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn get_upgrade_gate(
        &self,
        _: Request<v1::GetUpgradeGateRequest>,
    ) -> Result<Response<v1::GetUpgradeGateResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn get_dr_status(
        &self,
        _: Request<v1::GetDrStatusRequest>,
    ) -> Result<Response<v1::GetDrStatusResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn freeze_region(
        &self,
        _: Request<v1::FreezeRegionRequest>,
    ) -> Result<Response<v1::FreezeRegionResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn promote_region(
        &self,
        _: Request<v1::PromoteRegionRequest>,
    ) -> Result<Response<v1::PromoteRegionResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
}

#[tonic::async_trait]
impl StrataData for FeedMockNode {
    type GetManyStream = BoxStream<v1::GetManyItem>;
    type SnapshotStream = BoxStream<v1::SnapshotBatch>;
    async fn get(&self, _: Request<v1::GetRequest>) -> Result<Response<v1::GetResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn put(&self, _: Request<v1::PutRequest>) -> Result<Response<v1::PutResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn patch(
        &self,
        _: Request<v1::PatchRequest>,
    ) -> Result<Response<v1::PatchResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn delete(
        &self,
        _: Request<v1::DeleteRequest>,
    ) -> Result<Response<v1::DeleteResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn delete_range(
        &self,
        _: Request<v1::DeleteRangeRequest>,
    ) -> Result<Response<v1::DeleteRangeResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn batch(
        &self,
        _: Request<v1::BatchRequest>,
    ) -> Result<Response<v1::BatchResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn get_many(
        &self,
        _: Request<v1::GetManyRequest>,
    ) -> Result<Response<Self::GetManyStream>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn scan(
        &self,
        _: Request<v1::ScanRequest>,
    ) -> Result<Response<v1::ScanResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn explain(
        &self,
        _: Request<v1::ExplainRequest>,
    ) -> Result<Response<v1::ExplainResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn snapshot(
        &self,
        _: Request<v1::SnapshotRequest>,
    ) -> Result<Response<Self::SnapshotStream>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn history(
        &self,
        _: Request<v1::HistoryRequest>,
    ) -> Result<Response<v1::HistoryResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn aggregate(
        &self,
        _: Request<v1::AggregateRequest>,
    ) -> Result<Response<v1::AggregateResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
}

#[tonic::async_trait]
impl StrataFeed for FeedMockNode {
    type SubscribeStream = BoxStream<v1::SubscribeItem>;
    type WatchStream = BoxStream<v1::WatchItem>;
    type ConsumeStream = BoxStream<v1::ConsumeServerMsg>;

    async fn consume(
        &self,
        _: Request<tonic::Streaming<v1::ConsumeClientMsg>>,
    ) -> Result<Response<Self::ConsumeStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn watch(
        &self,
        _: Request<v1::WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn subscribe(
        &self,
        req: Request<v1::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let auth = req
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let body = req.into_inner();
        self.seen_requests.lock().await.push(body.clone());
        let hosted = self.hosted_partitions.lock().await;
        if !hosted.is_empty() && !hosted.contains_key(&body.partition_id) {
            return Err(not_owner_status(""));
        }
        drop(hosted);
        let pid = body.partition_id.clone();
        let items = (self.handler)(body, auth)?;
        let stay_open = self
            .keep_open
            .lock()
            .await
            .get(&pid)
            .copied()
            .unwrap_or(false);
        let (tx, rx) = mpsc::channel(32);
        tokio::spawn(async move {
            for item in items {
                if tx.send(item).await.is_err() {
                    return;
                }
            }
            if stay_open {
                tx.closed().await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn checkpoint(
        &self,
        _: Request<v1::CheckpointRequest>,
    ) -> Result<Response<v1::CheckpointResponse>, Status> {
        Ok(Response::new(v1::CheckpointResponse { updated_count: 1 }))
    }

    async fn get_checkpoints(
        &self,
        _: Request<v1::GetCheckpointsRequest>,
    ) -> Result<Response<v1::GetCheckpointsResponse>, Status> {
        Ok(Response::new(v1::GetCheckpointsResponse::default()))
    }
}
