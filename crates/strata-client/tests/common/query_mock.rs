//! Shared mock gRPC node for `pool_retry_query` regression tests.
#![allow(dead_code, unused_imports)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use strata_proto::v1;
use strata_proto::v1::strata_admin_server::StrataAdmin;
use strata_proto::v1::strata_data_server::StrataData;
use strata_proto::v1::strata_feed_server::StrataFeed;
use strata_proto::validate::MAX_GET_MANY_KEYS;
use stratadb_client::{
    ClientConfig, ClientError, KeyElement, KeyPattern, KeyspaceRef, PutOptions, ScanOptions,
    StrataClient,
};
use tokio::sync::Mutex;
use tonic::{Request, Response, Status};

use super::{BoxStream, make_doc, moved_status, route, spawn_counting_server};

pub type HostedMap = Arc<Mutex<BTreeMap<String, (Bytes, Bytes, Vec<(Bytes, v1::Document)>)>>>;
pub type SplitTrigger = Arc<Mutex<Option<(u64, Vec<v1::PartitionRoute>)>>>;

#[derive(Clone, Default)]
pub struct NodeBehavior {
    pub node_name: String,
    pub unavailable: Arc<AtomicBool>,
    pub hang_first_put: Arc<AtomicBool>,
    pub hang_all: Arc<AtomicBool>,
    pub put_calls: Arc<AtomicU32>,
    pub scan_calls: Arc<AtomicU32>,
    pub max_get_many_batch: Arc<AtomicUsize>,
    pub routing_version: Arc<AtomicU32>,
    pub routing: Arc<Mutex<Vec<v1::PartitionRoute>>>,
    /// Partitions hosted on this node: pid -> (`start_key`, `end_key`, docs).
    pub hosted: HostedMap,
    /// If set, the first scan page on this node triggers a split on the second page.
    pub split_on_page_two: SplitTrigger,
}

impl NodeBehavior {
    pub fn new(name: &str) -> Self {
        Self {
            node_name: name.to_owned(),
            routing_version: Arc::new(AtomicU32::new(1)),
            ..Self::default()
        }
    }
}

#[tonic::async_trait]
impl StrataAdmin for NodeBehavior {
    async fn get_routing(
        &self,
        _: Request<v1::GetRoutingRequest>,
    ) -> Result<Response<v1::GetRoutingResponse>, Status> {
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(Status::unavailable("seed unavailable"));
        }
        let parts = self.routing.lock().await.clone();
        Ok(Response::new(v1::GetRoutingResponse {
            routing_version: u64::from(self.routing_version.load(Ordering::SeqCst)),
            unchanged: false,
            partitions: parts,
        }))
    }

    async fn health(
        &self,
        _: Request<v1::HealthRequest>,
    ) -> Result<Response<v1::HealthResponse>, Status> {
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(Status::unavailable("unhealthy"));
        }
        Ok(Response::new(v1::HealthResponse {
            node_id: self.node_name.clone(),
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
impl StrataData for NodeBehavior {
    type GetManyStream = BoxStream<v1::GetManyItem>;
    type SnapshotStream = BoxStream<v1::SnapshotBatch>;

    async fn get(&self, _: Request<v1::GetRequest>) -> Result<Response<v1::GetResponse>, Status> {
        if self.hang_all.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(Status::unavailable("unavailable"));
        }
        Ok(Response::new(v1::GetResponse {
            document: Some(make_doc(
                "k",
                &format!(r#"{{"node":"{}"}}"#, self.node_name),
                1,
            )),
            read_position: 1,
        }))
    }

    async fn put(&self, _: Request<v1::PutRequest>) -> Result<Response<v1::PutResponse>, Status> {
        let n = self.put_calls.fetch_add(1, Ordering::SeqCst);
        if self.hang_all.load(Ordering::SeqCst)
            || (n == 0 && self.hang_first_put.load(Ordering::SeqCst))
        {
            std::future::pending::<()>().await;
        }
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(Status::unavailable("unavailable"));
        }
        Ok(Response::new(v1::PutResponse {
            version: Some(v1::DocumentVersion {
                epoch: 1,
                position: u64::from(n) + 1,
            }),
            ..v1::PutResponse::default()
        }))
    }

    async fn delete_range(
        &self,
        _: Request<v1::DeleteRangeRequest>,
    ) -> Result<Response<v1::DeleteRangeResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn get_many(
        &self,
        req: Request<v1::GetManyRequest>,
    ) -> Result<Response<Self::GetManyStream>, Status> {
        let keys = req.into_inner().keys;
        self.max_get_many_batch
            .fetch_max(keys.len(), Ordering::SeqCst);
        if keys.len() > MAX_GET_MANY_KEYS {
            return Err(Status::invalid_argument("exceeds MAX_GET_MANY_KEYS"));
        }
        let hosted = self.hosted.lock().await;
        let mut target_pid: Option<&str> = None;
        let mut items = Vec::with_capacity(keys.len());
        for (idx, tk) in keys.iter().enumerate() {
            let Some(v1::key_value::Value::StringValue(s)) =
                tk.components.first().and_then(|c| c.value.as_ref())
            else {
                return Err(Status::invalid_argument("expected string key"));
            };
            let enc = strata_keys::encode_tuple(&[KeyElement::str(s)]).expect("enc");
            let matched = hosted.iter().find(|(_, (lo, hi, _))| {
                enc.as_ref() >= lo.as_ref() && (hi.is_empty() || enc.as_ref() < hi.as_ref())
            });
            let Some((pid, (_, _, docs))) = matched else {
                let routes = self.routing.lock().await.clone();
                let ver = u64::from(self.routing_version.load(Ordering::SeqCst));
                return Err(moved_status(ver, routes));
            };
            if let Some(prev_pid) = target_pid
                && prev_pid != pid.as_str()
            {
                let routes = self.routing.lock().await.clone();
                let ver = u64::from(self.routing_version.load(Ordering::SeqCst));
                return Err(moved_status(ver, routes));
            }
            target_pid = Some(pid.as_str());
            let doc = docs.iter().find(|(k, _)| k == &enc).map(|(_, d)| d.clone());
            items.push(v1::GetManyItem {
                request_index: u32::try_from(idx).unwrap_or(0),
                document: doc,
                read_position: None,
                filter_error: false,
            });
        }
        let s: Self::GetManyStream = Box::pin(futures::stream::iter(items.into_iter().map(Ok)));
        Ok(Response::new(s))
    }

    async fn scan(
        &self,
        req: Request<v1::ScanRequest>,
    ) -> Result<Response<v1::ScanResponse>, Status> {
        self.scan_calls.fetch_add(1, Ordering::SeqCst);
        let req = req.into_inner();
        if !req.page_token.is_empty()
            && let Some((ver, routes)) = self.split_on_page_two.lock().await.take()
        {
            *self.routing.lock().await = routes.clone();
            self.routing_version
                .store(u32::try_from(ver).unwrap_or(2), Ordering::SeqCst);
            return Err(moved_status(ver, routes));
        }
        let hosted = self.hosted.lock().await;
        let mut all_docs: Vec<(Bytes, v1::Document)> = hosted
            .values()
            .flat_map(|(_, _, docs)| docs.iter().cloned())
            .collect();
        all_docs.sort_by(|a, b| a.0.cmp(&b.0));
        if req.reverse {
            all_docs.reverse();
        }
        let filtered: Vec<v1::Document> = all_docs
            .into_iter()
            .filter(|(k, _)| {
                if req.page_token.is_empty() {
                    true
                } else if req.reverse {
                    k.as_ref() < req.page_token.as_ref()
                } else {
                    k.as_ref() > req.page_token.as_ref()
                }
            })
            .map(|(_, d)| d)
            .collect();
        let page_cap = if req.limit > 0 {
            req.limit as usize
        } else if self.split_on_page_two.lock().await.is_some() {
            1
        } else {
            filtered.len()
        };
        let has_more = filtered.len() > page_cap;
        let docs: Vec<v1::Document> = filtered.into_iter().take(page_cap).collect();
        let next_page_token = if has_more {
            docs.last().map_or_default(|d| d.encoded_key.clone())
        } else {
            Bytes::new()
        };
        Ok(Response::new(v1::ScanResponse {
            documents: docs,
            next_page_token,
            metrics: None,
        }))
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
    async fn batch(
        &self,
        _: Request<v1::BatchRequest>,
    ) -> Result<Response<v1::BatchResponse>, Status> {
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
impl StrataFeed for NodeBehavior {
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
        _: Request<v1::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn checkpoint(
        &self,
        _: Request<v1::CheckpointRequest>,
    ) -> Result<Response<v1::CheckpointResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn get_checkpoints(
        &self,
        _: Request<v1::GetCheckpointsRequest>,
    ) -> Result<Response<v1::GetCheckpointsResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
}
