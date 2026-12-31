//! End-to-end Rust SDK (`StrataClient`) tests for `get_as_of`, `history`, `aggregate`, and `watch`.

#[path = "../common/mod.rs"]
mod common;
mod multi_node;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use common::{BoxStream, make_doc, moved_status, not_owner_status, route};
use serde_json::Value;
use strata_proto::v1;
use strata_proto::v1::strata_data_server::{StrataData, StrataDataServer};
use strata_proto::v1::strata_feed_server::{StrataFeed, StrataFeedServer};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use stratadb_client::{
    AggregateOp, AggregateOptions, AggregateScalar, AggregateSpec, ClientConfig, HistoryOptions,
    KeyElement, KeyPattern, KeyspaceRef, PutOptions, ReadMode, StrataClient, WatchItemEvent,
    WatchOptions, WatchTransitionKind,
};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::{Request, Response, Status};

#[tokio::test]
async fn rust_sdk_supports_get_as_of_history_aggregate_and_watch() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("sdk-qext".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let client = StrataClient::connect(ClientConfig::new(node.endpoint_uri()))
        .await
        .expect("connect");
    let ks = KeyspaceRef::new("default", "default");
    let k1 = vec![KeyElement::str("electronics"), KeyElement::str("s1")];
    let k2 = vec![KeyElement::str("electronics"), KeyElement::str("s2")];

    client
        .put(
            &ks,
            &k1,
            Bytes::from_static(br#"{"brand":"acoustix","price":100,"stock":3}"#),
            PutOptions::default(),
        )
        .await
        .expect("put k1 v1");
    tokio::time::sleep(Duration::from_millis(5)).await;
    client
        .put(
            &ks,
            &k1,
            Bytes::from_static(br#"{"brand":"acoustix","price":150,"stock":2}"#),
            PutOptions::default(),
        )
        .await
        .expect("put k1 v2");
    client
        .put(
            &ks,
            &k2,
            Bytes::from_static(br#"{"brand":"acoustix","price":250,"stock":10}"#),
            PutOptions::default(),
        )
        .await
        .expect("put k2");

    assert_history_and_as_of(&client, &ks, &k1).await;
    assert_aggregate(&client, &ks).await;
    assert_live_watch(&client, &ks, &k2).await;

    node.shutdown().await.expect("shutdown");
}

async fn assert_history_and_as_of(client: &StrataClient, ks: &KeyspaceRef, k1: &[KeyElement]) {
    let hist = client
        .history(ks, k1, HistoryOptions::default())
        .await
        .expect("history");
    assert_eq!(hist.entries.len(), 2);
    let t1 = hist.entries[0].committed_at_micros;
    let doc_t1 = client
        .get_as_of(ks, k1, t1, Some(ReadMode::Linearizable))
        .await
        .expect("get_as_of")
        .expect("doc at t1");
    let parsed: Value = serde_json::from_slice(&doc_t1.json).expect("json");
    assert_eq!(parsed["price"], 100);
}

async fn assert_aggregate(client: &StrataClient, ks: &KeyspaceRef) {
    let pat = KeyPattern::new().eq(KeyElement::str("electronics")).any();
    let agg = client
        .aggregate(
            ks,
            &pat,
            AggregateOptions {
                filter_cel: None,
                group_by: vec!["doc.brand".to_owned()],
                metrics: vec![
                    AggregateSpec {
                        alias: "count".to_owned(),
                        op: AggregateOp::Count,
                        field_path: String::new(),
                    },
                    AggregateSpec {
                        alias: "avg_price".to_owned(),
                        op: AggregateOp::Avg,
                        field_path: "/price".to_owned(),
                    },
                ],
                consistency: Some(ReadMode::Linearizable),
                include_metrics: true,
            },
        )
        .await
        .expect("aggregate");
    assert_eq!(agg.total_matched_docs, 2);
    assert_eq!(agg.buckets.len(), 1);
    assert_eq!(agg.buckets[0].values["count"], AggregateScalar::Int(2));
    assert_eq!(
        agg.buckets[0].values["avg_price"],
        AggregateScalar::Float(200.0)
    );
}

async fn assert_live_watch(client: &StrataClient, ks: &KeyspaceRef, k2: &[KeyElement]) {
    let pat = KeyPattern::new().eq(KeyElement::str("electronics")).any();
    let mut watch = client
        .watch(
            ks,
            &pat,
            WatchOptions {
                filter_cel: Some("doc.stock <= 5".to_owned()),
                partition_id: "p0".to_owned(),
                include_initial: true,
                max_batch_size: 64,
            },
        )
        .await
        .expect("watch");
    let first = tokio::time::timeout(Duration::from_secs(3), watch.next_item())
        .await
        .expect("timeout")
        .expect("ok")
        .expect("some");
    match first {
        WatchItemEvent::Event(ev) => assert_eq!(ev.transition, WatchTransitionKind::Entered),
        other => panic!("expected Entered, got {other:?}"),
    }
    let sync = tokio::time::timeout(Duration::from_secs(3), watch.next_item())
        .await
        .expect("timeout")
        .expect("ok")
        .expect("some");
    assert_eq!(sync, WatchItemEvent::InitialSyncComplete);

    client
        .put(
            ks,
            k2,
            Bytes::from_static(br#"{"brand":"acoustix","price":250,"stock":1}"#),
            PutOptions::default(),
        )
        .await
        .expect("put k2 enter");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let item = tokio::time::timeout(rem, watch.next_item())
            .await
            .expect("live watch timeout")
            .expect("ok")
            .expect("open");
        if let WatchItemEvent::Event(ev) = item {
            assert_eq!(ev.transition, WatchTransitionKind::Entered);
            break;
        }
    }
}

struct RedirectQueryMock {
    redirect_to: Option<String>,
    use_not_owner_for_watch: bool,
    hits: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl StrataData for RedirectQueryMock {
    type GetManyStream = BoxStream<v1::GetManyItem>;
    type SnapshotStream = BoxStream<v1::SnapshotBatch>;

    async fn get(
        &self,
        _req: Request<v1::GetRequest>,
    ) -> Result<Response<v1::GetResponse>, Status> {
        self.hits.fetch_add(1, Ordering::SeqCst);
        if let Some(target) = &self.redirect_to {
            return Err(moved_status(2, vec![route("p1", "", "", target)]));
        }
        Ok(Response::new(v1::GetResponse {
            document: Some(make_doc("orders", r#"{"v":42}"#, 7)),
            read_position: 7,
        }))
    }
    async fn put(&self, _: Request<v1::PutRequest>) -> Result<Response<v1::PutResponse>, Status> {
        Err(Status::unimplemented("put"))
    }
    async fn patch(
        &self,
        _: Request<v1::PatchRequest>,
    ) -> Result<Response<v1::PatchResponse>, Status> {
        Err(Status::unimplemented("patch"))
    }
    async fn delete(
        &self,
        _: Request<v1::DeleteRequest>,
    ) -> Result<Response<v1::DeleteResponse>, Status> {
        Err(Status::unimplemented("delete"))
    }
    async fn delete_range(
        &self,
        _: Request<v1::DeleteRangeRequest>,
    ) -> Result<Response<v1::DeleteRangeResponse>, Status> {
        Err(Status::unimplemented("delete_range"))
    }
    async fn batch(
        &self,
        _: Request<v1::BatchRequest>,
    ) -> Result<Response<v1::BatchResponse>, Status> {
        Err(Status::unimplemented("batch"))
    }
    async fn scan(
        &self,
        _: Request<v1::ScanRequest>,
    ) -> Result<Response<v1::ScanResponse>, Status> {
        Err(Status::unimplemented("scan"))
    }
    async fn get_many(
        &self,
        _: Request<v1::GetManyRequest>,
    ) -> Result<Response<Self::GetManyStream>, Status> {
        Err(Status::unimplemented("get_many"))
    }
    async fn explain(
        &self,
        _: Request<v1::ExplainRequest>,
    ) -> Result<Response<v1::ExplainResponse>, Status> {
        Err(Status::unimplemented("explain"))
    }
    async fn snapshot(
        &self,
        _: Request<v1::SnapshotRequest>,
    ) -> Result<Response<Self::SnapshotStream>, Status> {
        Err(Status::unimplemented("snapshot"))
    }
    async fn history(
        &self,
        _req: Request<v1::HistoryRequest>,
    ) -> Result<Response<v1::HistoryResponse>, Status> {
        self.hits.fetch_add(1, Ordering::SeqCst);
        if let Some(target) = &self.redirect_to {
            return Err(moved_status(2, vec![route("p1", "", "", target)]));
        }
        Ok(Response::new(v1::HistoryResponse {
            entries: vec![v1::HistoryEntry {
                version: Some(v1::DocumentVersion {
                    epoch: 1,
                    position: 7,
                }),
                committed_at_micros: 5_000,
                deleted: false,
                json: Some(Bytes::from_static(br#"{"v":42}"#)),
                expires_at_micros: None,
                delete_reason: 0,
            }],
            read_position: 7,
        }))
    }
    async fn aggregate(
        &self,
        _req: Request<v1::AggregateRequest>,
    ) -> Result<Response<v1::AggregateResponse>, Status> {
        self.hits.fetch_add(1, Ordering::SeqCst);
        if let Some(target) = &self.redirect_to {
            return Err(moved_status(2, vec![route("p1", "", "", target)]));
        }
        let mut values = HashMap::new();
        values.insert(
            "n".to_owned(),
            v1::AggregateValue {
                value: Some(v1::aggregate_value::Value::IntValue(3)),
                sample_count: 3,
            },
        );
        Ok(Response::new(v1::AggregateResponse {
            buckets: vec![v1::AggregateBucket {
                group_values: vec!["all".to_owned()],
                values,
                matched_docs: 3,
            }],
            total_matched_docs: 3,
            filter_errors: 0,
            metrics: None,
        }))
    }
}

#[tonic::async_trait]
impl StrataFeed for RedirectQueryMock {
    type SubscribeStream = BoxStream<v1::SubscribeItem>;
    type WatchStream = BoxStream<v1::WatchItem>;
    type ConsumeStream = BoxStream<v1::ConsumeServerMsg>;

    async fn consume(
        &self,
        _: Request<tonic::Streaming<v1::ConsumeClientMsg>>,
    ) -> Result<Response<Self::ConsumeStream>, Status> {
        Err(Status::unimplemented("consume"))
    }

    async fn subscribe(
        &self,
        _: Request<v1::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        Err(Status::unimplemented("subscribe"))
    }
    async fn checkpoint(
        &self,
        _: Request<v1::CheckpointRequest>,
    ) -> Result<Response<v1::CheckpointResponse>, Status> {
        Err(Status::unimplemented("checkpoint"))
    }
    async fn get_checkpoints(
        &self,
        _: Request<v1::GetCheckpointsRequest>,
    ) -> Result<Response<v1::GetCheckpointsResponse>, Status> {
        Err(Status::unimplemented("get_checkpoints"))
    }
    async fn watch(
        &self,
        _req: Request<v1::WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        self.hits.fetch_add(1, Ordering::SeqCst);
        if let Some(target) = &self.redirect_to {
            if self.use_not_owner_for_watch {
                return Err(not_owner_status(target));
            }
            return Err(moved_status(2, vec![route("p1", "", "", target)]));
        }
        let items: Vec<Result<v1::WatchItem, Status>> = vec![Ok(v1::WatchItem {
            item: Some(v1::watch_item::Item::InitialSyncComplete(true)),
        })];
        Ok(Response::new(Box::pin(tokio_stream::iter(items))))
    }
}

async fn spawn_redirect_mock(
    redirect_to: Option<String>,
    use_not_owner_for_watch: bool,
) -> (String, Arc<AtomicUsize>, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let hits = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = oneshot::channel::<()>();
    let data_svc = RedirectQueryMock {
        redirect_to: redirect_to.clone(),
        use_not_owner_for_watch,
        hits: Arc::clone(&hits),
    };
    let feed_svc = RedirectQueryMock {
        redirect_to,
        use_not_owner_for_watch,
        hits: Arc::clone(&hits),
    };
    tokio::spawn(async move {
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let _ = tonic::transport::Server::builder()
            .add_service(StrataDataServer::new(data_svc))
            .add_service(StrataFeedServer::new(feed_svc))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = rx.await;
            })
            .await;
    });
    (format!("http://{addr}"), hits, tx)
}

#[tokio::test]
async fn rust_sdk_routes_get_as_of_history_aggregate_and_watch_across_moved_redirects() {
    let (owner_ep, owner_hits, stop_owner) = spawn_redirect_mock(None, false).await;
    let (seed_ep, seed_hits, stop_seed) = spawn_redirect_mock(Some(owner_ep.clone()), false).await;

    let mut cfg = ClientConfig::new(seed_ep);
    cfg.validate_on_start = false;
    cfg.max_attempts = 4;
    let client = StrataClient::connect(cfg).await.expect("connect");
    let ks = KeyspaceRef::new("default", "default");
    let key = vec![KeyElement::str("orders")];
    let pat = KeyPattern::new().eq(KeyElement::str("orders"));

    // 1. get_as_of follows MOVED from seed to owner and caches routing.
    let doc = client
        .get_as_of(&ks, &key, 5_000, Some(ReadMode::Linearizable))
        .await
        .expect("get_as_of redirected")
        .expect("doc");
    assert_eq!(doc.version.position, 7);
    assert_eq!(seed_hits.load(Ordering::SeqCst), 1);
    assert_eq!(owner_hits.load(Ordering::SeqCst), 1);

    // 2. history, aggregate, and watch now route directly to owner via cached routing.
    let hist = client
        .history(&ks, &key, HistoryOptions::default())
        .await
        .expect("history routed");
    assert_eq!(hist.entries.len(), 1);

    let agg = client
        .aggregate(
            &ks,
            &pat,
            AggregateOptions {
                metrics: vec![AggregateSpec {
                    alias: "n".to_owned(),
                    op: AggregateOp::Count,
                    field_path: String::new(),
                }],
                ..AggregateOptions::default()
            },
        )
        .await
        .expect("aggregate routed");
    assert_eq!(agg.total_matched_docs, 3);

    let mut stream = client
        .watch(
            &ks,
            &pat,
            WatchOptions {
                partition_id: "p1".to_owned(),
                include_initial: true,
                ..WatchOptions::default()
            },
        )
        .await
        .expect("watch routed");
    assert_eq!(
        stream.next_item().await.expect("watch item"),
        Some(WatchItemEvent::InitialSyncComplete)
    );
    // Seed was only touched once (on the very first get_as_of before routing was cached).
    assert_eq!(seed_hits.load(Ordering::SeqCst), 1);
    assert_eq!(owner_hits.load(Ordering::SeqCst), 4);

    // 3. Cold client calling watch directly follows NOT_OWNER redirect to owner_ep.
    let (not_owner_ep, no_hits, stop_no) = spawn_redirect_mock(Some(owner_ep), true).await;
    let mut cfg2 = ClientConfig::new(not_owner_ep);
    cfg2.validate_on_start = false;
    let client2 = StrataClient::connect(cfg2).await.expect("connect2");
    let mut stream2 = client2
        .watch(
            &ks,
            &pat,
            WatchOptions {
                partition_id: "p1".to_owned(),
                include_initial: true,
                ..WatchOptions::default()
            },
        )
        .await
        .expect("watch followed NOT_OWNER");
    assert_eq!(
        stream2.next_item().await.expect("watch2 item"),
        Some(WatchItemEvent::InitialSyncComplete)
    );
    assert_eq!(no_hits.load(Ordering::SeqCst), 1);
    assert_eq!(owner_hits.load(Ordering::SeqCst), 5);

    let _ = stop_no.send(());
    let _ = stop_seed.send(());
    let _ = stop_owner.send(());
}
