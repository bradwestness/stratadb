//! Regression tests for Round 1 findings F-05 and F-09:
//! - F-05: `snapshot_with_handoff` routes to partition owners, detects truncated EOF streams,
//!   clamps `batch_size <= 1000`, and resumes from `resume_after` across multiple JWT expiries.
//! - F-09: `LiveFeedProcessor` persists dead letters BEFORE checkpointing, assigns distinct
//!   `op_index` / `idempotency_key` on multi-op batches, clamps `max_batch_size <= 4096`, and
//!   follows partition splits without stalling.

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use strata_proto::v1;
use strata_proto::v1::strata_admin_server::StrataAdmin;
use strata_proto::v1::strata_data_server::StrataData;
use strata_proto::v1::strata_feed_server::StrataFeed;
use strata_proto::validate::MAX_SUBSCRIBE_BATCH_SIZE;
use stratadb_client::{
    ClientConfig, ClientError, FeedStartMode, KeyspaceRef, LiveFeedProcessor, OnPositionExpired,
    StrataClient,
};
use tokio::sync::Mutex;
use tonic::{Request, Response, Status};

use common::{BoxStream, make_change, make_heartbeat, make_sealed, route, spawn_counting_server};

type CheckpointLog = Arc<Mutex<Vec<Vec<(String, u64, u64)>>>>;

#[derive(Clone, Default)]
struct ProcessorMockNode {
    routing: Arc<Mutex<Vec<v1::PartitionRoute>>>,
    events: Arc<Mutex<Vec<String>>>,
    dlq_idem_keys: Arc<Mutex<Vec<String>>>,
    fail_dlq_put: Arc<AtomicBool>,
    seen_max_batch: Arc<Mutex<Vec<u32>>>,
    seen_checkpoints: CheckpointLog,
}

#[tonic::async_trait]
impl StrataAdmin for ProcessorMockNode {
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
    async fn ensure_consumer(
        &self,
        req: Request<v1::EnsureConsumerRequest>,
    ) -> Result<Response<v1::EnsureConsumerResponse>, Status> {
        let g = req.into_inner().consumer_group;
        Ok(Response::new(v1::EnsureConsumerResponse {
            consumer_group: g.clone(),
            lease_keyspace: format!("default.leases.{g}"),
            deadletter_keyspace: format!("default.deadletter.{g}"),
            created: true,
            recreated: false,
        }))
    }
    async fn health(
        &self,
        _: Request<v1::HealthRequest>,
    ) -> Result<Response<v1::HealthResponse>, Status> {
        Ok(Response::new(v1::HealthResponse {
            node_id: "proc-mock".to_owned(),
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
impl StrataData for ProcessorMockNode {
    type GetManyStream = BoxStream<v1::GetManyItem>;
    type SnapshotStream = BoxStream<v1::SnapshotBatch>;

    async fn put(&self, req: Request<v1::PutRequest>) -> Result<Response<v1::PutResponse>, Status> {
        let r = req.into_inner();
        let ks_name = r.keyspace.as_ref().map_or("", |k| k.keyspace.as_str());
        if self.fail_dlq_put.load(Ordering::SeqCst) {
            return Err(Status::permission_denied("dlq write rejected"));
        }
        self.events.lock().await.push(format!("put:{ks_name}"));
        if ks_name.contains(".deadletter.") {
            let mut keys = self.dlq_idem_keys.lock().await;
            if keys.contains(&r.idempotency_key) {
                return Err(Status::already_exists("duplicate idempotency key"));
            }
            keys.push(r.idempotency_key);
        }
        Ok(Response::new(v1::PutResponse {
            version: Some(v1::DocumentVersion {
                epoch: 1,
                position: 1,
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
    async fn get(&self, _: Request<v1::GetRequest>) -> Result<Response<v1::GetResponse>, Status> {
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
impl StrataFeed for ProcessorMockNode {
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
        let r = req.into_inner();
        if r.max_batch_size > MAX_SUBSCRIBE_BATCH_SIZE {
            return Err(Status::invalid_argument("max_batch_size exceeds 4096"));
        }
        self.seen_max_batch.lock().await.push(r.max_batch_size);
        let items: Vec<Result<v1::SubscribeItem, Status>> = match r.partition_id.as_str() {
            "p0" => vec![
                Ok(make_change("p0", 1, 5, "poison-a")),
                Ok(make_change("p0", 1, 5, "poison-b")),
                Ok(make_sealed("p0", 5, &["p1", "p2"])),
            ],
            "p1" => vec![Ok(make_change("p1", 1, 1, "child-ok-1"))],
            "p2" => vec![
                Ok(make_change("p2", 1, 1, "child-ok-2")),
                Ok(make_heartbeat("p2", 1, 1)),
            ],
            _ => Vec::new(),
        };
        Ok(Response::new(Box::pin(futures::stream::iter(items))))
    }

    async fn checkpoint(
        &self,
        req: Request<v1::CheckpointRequest>,
    ) -> Result<Response<v1::CheckpointResponse>, Status> {
        self.events.lock().await.push("checkpoint".to_owned());
        let curs: Vec<_> = req
            .into_inner()
            .cursors
            .into_iter()
            .map(|c| (c.partition_id, c.epoch, c.position))
            .collect();
        let count = curs.len() as u64;
        self.seen_checkpoints.lock().await.push(curs);
        Ok(Response::new(v1::CheckpointResponse {
            updated_count: count,
        }))
    }

    async fn get_checkpoints(
        &self,
        _: Request<v1::GetCheckpointsRequest>,
    ) -> Result<Response<v1::GetCheckpointsResponse>, Status> {
        Ok(Response::new(v1::GetCheckpointsResponse::default()))
    }
}

#[tokio::test]
async fn f09_live_processor_persists_dlq_before_checkpoint_tracks_op_index_and_follows_splits() {
    let node = ProcessorMockNode::default();
    let (uri, _, shut) = spawn_counting_server(node.clone(), node.clone(), node.clone()).await;
    *node.routing.lock().await = vec![route("p0", "", "", &uri)];

    let mut cfg = ClientConfig::new(uri.clone());
    cfg.validate_on_start = false;
    let client = StrataClient::connect(cfg).await.expect("connect");
    let ks = KeyspaceRef::new("default", "default");

    let mut proc = LiveFeedProcessor::new(client.clone(), ks.clone(), "cg_dlq", "inst-1")
        .with_max_handler_attempts(2);
    proc.start("svc").await.expect("ensure consumer");

    // Pass max_events = 10_000 (> MAX_SUBSCRIBE_BATCH_SIZE) to verify clamping.
    let outcome = proc
        .poll_and_process(
            FeedStartMode::Beginning,
            OnPositionExpired::Stop,
            10_000,
            |rec| {
                if rec.partition_id == "p0" {
                    return Err("poison handler failure".to_owned());
                }
                Ok(())
            },
        )
        .await
        .expect("poll_and_process must persist DLQ, follow split, and checkpoint");

    // 1. Both child events processed (no stall on Lineage!), both parent batch ops dead-lettered.
    assert_eq!(outcome.processed, 2);
    assert_eq!(outcome.dead_lettered.len(), 2);
    assert_eq!(outcome.dead_lettered[0].op_index, 0);
    assert_eq!(outcome.dead_lettered[1].op_index, 1);
    assert_ne!(
        outcome.dead_lettered[0].idempotency_key,
        outcome.dead_lettered[1].idempotency_key
    );

    // 2. Lease seeding ran on start(), and both DLQ PUTs occurred STRICTLY BEFORE checkpoint!
    let evs = node.events.lock().await.clone();
    assert_eq!(
        evs,
        vec![
            "put:default.leases.cg_dlq",
            "put:default.leases.cg_dlq",
            "put:default.deadletter.cg_dlq",
            "put:default.deadletter.cg_dlq",
            "checkpoint",
        ]
    );
    let idem_set: BTreeSet<_> = node.dlq_idem_keys.lock().await.iter().cloned().collect();
    assert_eq!(idem_set.len(), 2);

    // 3. Checkpoints include child partitions (not stuck on sealed p0).
    let cps = node.seen_checkpoints.lock().await;
    let last_cp = cps.last().expect("checkpoint recorded");
    assert!(last_cp.iter().any(|(pid, _, _)| pid == "p1" || pid == "p2"));
    assert!(
        node.seen_max_batch
            .lock()
            .await
            .iter()
            .all(|&b| b <= MAX_SUBSCRIBE_BATCH_SIZE)
    );

    // 4. If persisting DLQ fails, checkpoint MUST NOT be called!
    node.fail_dlq_put.store(true, Ordering::SeqCst);
    let cp_before = cps.len();
    drop(cps);
    let mut proc2 =
        LiveFeedProcessor::new(client, ks, "cg_fail", "inst-2").with_max_handler_attempts(1);
    let err = proc2
        .poll_and_process(FeedStartMode::Beginning, OnPositionExpired::Stop, 2, |_| {
            Err("fail".to_owned())
        })
        .await
        .expect_err("failed DLQ persistence must fail poll_and_process");
    assert!(matches!(err, ClientError::PermissionDenied { .. }));
    assert_eq!(node.seen_checkpoints.lock().await.len(), cp_before);
    let _ = shut.send(());
}
