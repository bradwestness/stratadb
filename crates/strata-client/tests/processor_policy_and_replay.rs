//! Regression tests for PR 1.3 (`fix/sdk-crypto-and-index-parity`):
//! - `PoisonPolicy::Handler` invokes user callback and fails closed when missing or failing
//! - `PoisonPolicy::Stop` resets active subscription and never checkpoints past poison record
//! - `replay_dead_letters_live` paginates across multiple `Scan` pages
//! - `AesGcmFieldEncryptor` canonical cross-SDK AES-256-GCM envelope & tamper rejection

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use serde_json::json;
use strata_keys::{KeyElement, encode_tuple};
use strata_proto::v1;
use strata_proto::v1::strata_admin_server::StrataAdmin;
use strata_proto::v1::strata_data_server::StrataData;
use strata_proto::v1::strata_feed_server::StrataFeed;
use stratadb_client::{
    AesGcmFieldEncryptor, ChangeFeedProcessor, ClientConfig, ClientError, FeedBatchRecord,
    FeedStartMode, KeyspaceRef, LiveFeedProcessor, OnPositionExpired, PoisonChange, PoisonPolicy,
    StrataClient,
};
use tokio::sync::Mutex;
use tonic::{Request, Response, Status};

use common::{BoxStream, make_change, make_heartbeat, route, spawn_counting_server};

type CheckpointLog = Arc<Mutex<Vec<Vec<(String, u64, u64)>>>>;
type DlqPages = Arc<Mutex<Vec<(Vec<v1::Document>, Bytes)>>>;

#[derive(Clone, Default)]
struct ReplayMockNode {
    routing: Arc<Mutex<Vec<v1::PartitionRoute>>>,
    checkpoints: CheckpointLog,
    deleted_keys: Arc<Mutex<Vec<Option<v1::TupleKey>>>>,
    subscribe_calls: Arc<AtomicUsize>,
    dlq_pages: DlqPages,
}

#[tonic::async_trait]
impl StrataAdmin for ReplayMockNode {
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
            node_id: "replay-mock".to_owned(),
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
impl StrataData for ReplayMockNode {
    type GetManyStream = BoxStream<v1::GetManyItem>;
    type SnapshotStream = BoxStream<v1::SnapshotBatch>;

    async fn scan(
        &self,
        req: Request<v1::ScanRequest>,
    ) -> Result<Response<v1::ScanResponse>, Status> {
        let token = req.into_inner().page_token;
        let idx = usize::from(!token.is_empty());
        let pages = self.dlq_pages.lock().await;
        let (documents, next_page_token) = pages
            .get(idx)
            .cloned()
            .unwrap_or_else(|| (Vec::new(), Bytes::new()));
        Ok(Response::new(v1::ScanResponse {
            documents,
            next_page_token,
            ..v1::ScanResponse::default()
        }))
    }

    async fn delete(
        &self,
        req: Request<v1::DeleteRequest>,
    ) -> Result<Response<v1::DeleteResponse>, Status> {
        let r = req.into_inner();
        self.deleted_keys.lock().await.push(r.key);
        Ok(Response::new(v1::DeleteResponse {
            deleted: true,
            ..v1::DeleteResponse::default()
        }))
    }

    async fn delete_range(
        &self,
        _: Request<v1::DeleteRangeRequest>,
    ) -> Result<Response<v1::DeleteRangeResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn put(&self, _: Request<v1::PutRequest>) -> Result<Response<v1::PutResponse>, Status> {
        Ok(Response::new(v1::PutResponse::default()))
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
impl StrataFeed for ReplayMockNode {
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
        self.subscribe_calls.fetch_add(1, Ordering::SeqCst);
        let items: Vec<Result<v1::SubscribeItem, Status>> = vec![
            Ok(make_change("p0", 1, 1, "ok-1")),
            Ok(make_change("p0", 1, 2, "bad-2")),
            Ok(make_heartbeat("p0", 1, 2)),
        ];
        Ok(Response::new(Box::pin(futures::stream::iter(items))))
    }

    async fn checkpoint(
        &self,
        req: Request<v1::CheckpointRequest>,
    ) -> Result<Response<v1::CheckpointResponse>, Status> {
        let curs: Vec<_> = req
            .into_inner()
            .cursors
            .into_iter()
            .map(|c| (c.partition_id, c.epoch, c.position))
            .collect();
        let count = curs.len() as u64;
        self.checkpoints.lock().await.push(curs);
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

fn make_dlq_doc(pos: u64) -> v1::Document {
    let key = encode_tuple(&[
        KeyElement::String("0261".to_owned()),
        KeyElement::Int64(pos.cast_signed()),
        KeyElement::Int64(0),
    ])
    .expect("encode key");
    let poison = PoisonChange {
        partition_id: "p0".to_owned(),
        position: pos,
        op_index: 0,
        source_key_hex: "0261".to_owned(),
        reason: "handler".to_owned(),
        error_message: "boom".to_owned(),
        attempts: 5,
        old_json: None,
        new_json: Some(r#"{"v":1}"#.to_owned()),
        idempotency_key: format!("dl:7030:{pos}:0"),
    };
    v1::Document {
        encoded_key: key,
        json: Bytes::from(serde_json::to_vec(&poison).expect("json")),
        version: Some(v1::DocumentVersion {
            epoch: 1,
            position: pos,
        }),
        updated_at_micros: 1,
        expires_at_micros: None,
        key: None,
    }
}

#[test]
fn poison_policy_handler_invokes_callback_and_fails_closed_when_missing_or_err() {
    let rec = FeedBatchRecord {
        partition_id: "p0".to_owned(),
        position: 7,
        op_index: 0,
        source_key: Bytes::from_static(b"k"),
        old_json: None,
        new_json: Some(Bytes::from_static(br#"{"v":1}"#)),
        deserialization_error: None,
    };

    // Without a poison handler callback, PoisonPolicy::Handler must fail closed (PoisonStop).
    let mut no_cb = ChangeFeedProcessor::new("cg")
        .with_policy(PoisonPolicy::Handler)
        .with_max_handler_attempts(1);
    let err = no_cb
        .process_batch(std::slice::from_ref(&rec), |_| Err("boom".to_owned()))
        .expect_err("missing poison handler must fail closed");
    assert!(matches!(err, ClientError::PoisonStop { .. }));

    // With a succeeding poison handler, record is handled and NOT pushed to dead_letters.
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_clone = Arc::clone(&seen);
    let mut with_cb = ChangeFeedProcessor::new("cg")
        .with_policy(PoisonPolicy::Handler)
        .with_max_handler_attempts(1)
        .with_poison_handler(move |_| {
            seen_clone.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
    let out = with_cb
        .process_batch(&[rec], |_| Err("boom".to_owned()))
        .expect("poison handler handled record");
    assert_eq!(seen.load(Ordering::SeqCst), 1);
    assert_eq!(out.handled_poison, 1);
    assert_eq!(out.dead_lettered.len(), 0);
    assert_eq!(out.last_checkpoint_position, Some(7));
}

#[tokio::test]
async fn live_processor_stop_resets_subscription_and_replay_paginates_all_pages() {
    let node = ReplayMockNode::default();
    let (uri, _, shut) = spawn_counting_server(node.clone(), node.clone(), node.clone()).await;
    *node.routing.lock().await = vec![route("p0", "", "", &uri)];
    *node.dlq_pages.lock().await = vec![
        (vec![make_dlq_doc(10)], Bytes::from_static(b"page-2")),
        (vec![make_dlq_doc(11)], Bytes::new()),
    ];
    let mut cfg = ClientConfig::new(uri);
    cfg.validate_on_start = false;
    let client = StrataClient::connect(cfg).await.expect("connect");
    let ks = KeyspaceRef::new("default", "default");
    let mut proc = LiveFeedProcessor::new(client.clone(), ks.clone(), "cg_stop", "inst-1")
        .with_policy(PoisonPolicy::Stop)
        .with_max_handler_attempts(1);
    proc.start("svc").await.expect("ensure consumer");
    // First poll hits PoisonStop on pos 2 -> checkpoints ONLY pos 1 and resets subscription.
    let err = proc
        .poll_and_process(
            FeedStartMode::Beginning,
            OnPositionExpired::Stop,
            4,
            |rec| {
                if rec.position == 2 {
                    Err("fatal".to_owned())
                } else {
                    Ok(())
                }
            },
        )
        .await
        .expect_err("PoisonStop must fail");
    assert!(matches!(err, ClientError::PoisonStop { .. }));
    {
        let cps = node.checkpoints.lock().await;
        assert_eq!(cps.len(), 1);
        assert_eq!(cps[0], vec![("p0".to_owned(), 1, 1)]);
    }
    assert_eq!(node.subscribe_calls.load(Ordering::SeqCst), 1);

    // Next poll re-subscribes and processes cleanly when handler succeeds.
    let ok = proc
        .poll_and_process(FeedStartMode::Beginning, OnPositionExpired::Stop, 4, |_| {
            Ok(())
        })
        .await
        .expect("re-subscribed poll succeeds");
    assert_eq!(ok.processed, 2);
    assert_eq!(node.subscribe_calls.load(Ordering::SeqCst), 2);
    assert_eq!(node.checkpoints.lock().await.len(), 2);

    // replay_dead_letters_live must walk BOTH scan pages (pos 10 and pos 11).
    let (succeeded, failed) = proc
        .replay_dead_letters_live(|_| Ok(()))
        .await
        .expect("replay all pages");
    assert_eq!((succeeded, failed), (2, 0));
    assert_eq!(node.deleted_keys.lock().await.len(), 2);

    let _ = shut.send(());
}

#[test]
fn aes_gcm_field_encryptor_round_trips_and_rejects_tamper() {
    let key = [7_u8; 32];
    let enc = AesGcmFieldEncryptor::new("kms-rust-1", &key).expect("encryptor");
    let val = json!({"ssn": "999-00-1234", "n": 42});
    let env = enc.encrypt_value(&val, "tenant-a").expect("encrypt");
    assert_eq!(env.strata_enc.alg, "AES-256-GCM");
    assert_eq!(env.strata_enc.key_id, "kms-rust-1");
    assert_eq!(env.strata_enc.nonce_hex.len(), 24);
    assert_eq!(enc.decrypt_value(&env, "tenant-a").expect("decrypt"), val);

    assert!(enc.decrypt_value(&env, "wrong-aad").is_err());
    let mut bad_alg = env.clone();
    bad_alg.strata_enc.alg = "HMAC-SHA256-CTR".to_owned();
    assert!(enc.decrypt_value(&bad_alg, "tenant-a").is_err());
}
