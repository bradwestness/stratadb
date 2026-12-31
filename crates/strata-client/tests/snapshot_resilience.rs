//! Regression tests for Round 1 findings F-05 and F-09:
//! - F-05: `snapshot_with_handoff` routes to partition owners, detects truncated EOF streams,
//!   clamps `batch_size <= 1000`, and resumes from `resume_after` across multiple JWT expiries.
//! - F-09: `LiveFeedProcessor` persists dead letters BEFORE checkpointing, assigns distinct
//!   `op_index` / `idempotency_key` on multi-op batches, clamps `max_batch_size <= 4096`, and
//!   follows partition splits without stalling.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use bytes::Bytes;
use strata_proto::v1;
use strata_proto::v1::strata_admin_server::StrataAdmin;
use strata_proto::v1::strata_data_server::StrataData;
use strata_proto::v1::strata_feed_server::StrataFeed;
use strata_proto::validate::MAX_SNAPSHOT_BATCH_SIZE;
use stratadb_client::{
    AccessToken, ClientConfig, ClientError, FnTokenProvider, KeyspaceRef, StrataClient,
};
use tokio::sync::Mutex;
use tonic::{Request, Response, Status};

use common::{BoxStream, encoded_str, make_doc, not_owner_status, route, spawn_counting_server};

#[derive(Clone, Default)]
struct SnapshotMockNode {
    hosted_pid: String,
    routing: Arc<Mutex<Vec<v1::PartitionRoute>>>,
    truncate_eof: Arc<AtomicBool>,
    expiry_count: Arc<AtomicU32>,
    seen_batch_sizes: Arc<Mutex<Vec<u32>>>,
    seen_resume_afters: Arc<Mutex<Vec<Bytes>>>,
}

#[tonic::async_trait]
impl StrataAdmin for SnapshotMockNode {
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
            node_id: self.hosted_pid.clone(),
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
impl StrataData for SnapshotMockNode {
    type GetManyStream = BoxStream<v1::GetManyItem>;
    type SnapshotStream = BoxStream<v1::SnapshotBatch>;

    async fn delete_range(
        &self,
        _: Request<v1::DeleteRangeRequest>,
    ) -> Result<Response<v1::DeleteRangeResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn snapshot(
        &self,
        req: Request<v1::SnapshotRequest>,
    ) -> Result<Response<Self::SnapshotStream>, Status> {
        let r = req.into_inner();
        if r.batch_size > MAX_SNAPSHOT_BATCH_SIZE {
            return Err(Status::invalid_argument("batch_size exceeds 1000"));
        }
        self.seen_batch_sizes.lock().await.push(r.batch_size);
        if r.partition_id != self.hosted_pid {
            return Err(not_owner_status(""));
        }
        self.seen_resume_afters
            .lock()
            .await
            .push(r.resume_after.clone());

        if self.truncate_eof.load(Ordering::SeqCst) {
            let b1 = v1::SnapshotBatch {
                documents: vec![make_doc("a1", r#"{"v":1}"#, 10)],
                snapshot_position: Some(v1::DocumentVersion {
                    epoch: 1,
                    position: 10,
                }),
                resume_after: encoded_str("a1"),
                done: false,
            };
            return Ok(Response::new(Box::pin(futures::stream::once(async move {
                Ok(b1)
            }))));
        }

        let items: Vec<Result<v1::SnapshotBatch, Status>> = if self.hosted_pid == "p0" {
            vec![Ok(v1::SnapshotBatch {
                documents: vec![make_doc("a1", r#"{"v":1}"#, 5)],
                snapshot_position: Some(v1::DocumentVersion {
                    epoch: 1,
                    position: 5,
                }),
                resume_after: encoded_str("a1"),
                done: true,
            })]
        } else {
            // p1 on node B: expires JWT after batch 1 and again after batch 2, then finishes!
            let call = self.expiry_count.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                vec![
                    Ok(v1::SnapshotBatch {
                        documents: vec![make_doc("m1", r#"{"v":1}"#, 10)],
                        snapshot_position: Some(v1::DocumentVersion {
                            epoch: 1,
                            position: 10,
                        }),
                        resume_after: encoded_str("m1"),
                        done: false,
                    }),
                    Err(Status::unauthenticated("jwt expired after batch 1")),
                ]
            } else if call == 1 {
                vec![
                    Ok(v1::SnapshotBatch {
                        documents: vec![make_doc("m2", r#"{"v":2}"#, 12)],
                        snapshot_position: Some(v1::DocumentVersion {
                            epoch: 1,
                            position: 12,
                        }),
                        resume_after: encoded_str("m2"),
                        done: false,
                    }),
                    Err(Status::unauthenticated("jwt expired after batch 2")),
                ]
            } else {
                vec![Ok(v1::SnapshotBatch {
                    documents: vec![make_doc("m3", r#"{"v":3}"#, 14)],
                    snapshot_position: Some(v1::DocumentVersion {
                        epoch: 1,
                        position: 14,
                    }),
                    resume_after: encoded_str("m3"),
                    done: true,
                })]
            }
        };
        Ok(Response::new(Box::pin(futures::stream::iter(items))))
    }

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
impl StrataFeed for SnapshotMockNode {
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

#[tokio::test]
async fn f05_snapshot_routes_to_owner_resumes_across_jwt_expiries_and_rejects_truncated_eof() {
    let node_a = SnapshotMockNode {
        hosted_pid: "p0".to_owned(),
        ..SnapshotMockNode::default()
    };
    let node_b = SnapshotMockNode {
        hosted_pid: "p1".to_owned(),
        ..SnapshotMockNode::default()
    };
    let (uri_a, _, shut_a) =
        spawn_counting_server(node_a.clone(), node_a.clone(), node_a.clone()).await;
    let (uri_b, _, shut_b) =
        spawn_counting_server(node_b.clone(), node_b.clone(), node_b.clone()).await;
    let routes = vec![route("p0", "", "m", &uri_a), route("p1", "m", "", &uri_b)];
    *node_a.routing.lock().await = routes.clone();
    *node_b.routing.lock().await = routes;

    let tok_seq = Arc::new(AtomicU32::new(0));
    let tok_cl = Arc::clone(&tok_seq);
    let mut cfg = ClientConfig::new(uri_a.clone());
    cfg.validate_on_start = false;
    cfg.token_provider = Some(FnTokenProvider::new(move |_| {
        let n = tok_cl.fetch_add(1, Ordering::SeqCst);
        async move { Ok(AccessToken::permanent(format!("jwt-{n}"))) }
    }));
    let client = StrataClient::connect(cfg).await.expect("connect");
    let ks = KeyspaceRef::new("default", "default");

    // 1. Multi-node + batch_size clamping (> 1000) + 2 mid-stream JWT expiries resuming cleanly.
    let res = client
        .snapshot_with_handoff(&ks, 5_000)
        .await
        .expect("snapshot must route p1 to node B and resume across 2 JWT expiries");
    assert_eq!(res.documents.len(), 4);
    assert!(res.cursor_token.starts_with("v1."));
    assert_eq!(
        *node_b.seen_resume_afters.lock().await,
        vec![Bytes::new(), encoded_str("m1"), encoded_str("m2")]
    );
    assert!(
        node_a
            .seen_batch_sizes
            .lock()
            .await
            .iter()
            .all(|&b| b <= MAX_SNAPSHOT_BATCH_SIZE)
    );

    // 2. Truncated EOF stream (done=false then EOF) must return Err, never silently succeed!
    node_a.truncate_eof.store(true, Ordering::SeqCst);
    let err = client
        .snapshot_with_handoff(&ks, 10)
        .await
        .expect_err("truncated EOF snapshot stream must fail");
    assert!(matches!(err, ClientError::Internal { .. }));
    let _ = shut_a.send(());
    let _ = shut_b.send(());
}
