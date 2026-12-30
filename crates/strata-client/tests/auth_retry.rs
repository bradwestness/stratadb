//! Regression tests for `StrataClient` auth retry, `max_attempts = 1`, short-TTL refresh reuse,
//! admin/query `UNAUTHENTICATED` retries, and fail-closed bearer token validation.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use futures::Stream;
use strata_proto::v1;
use strata_proto::v1::strata_admin_server::{StrataAdmin, StrataAdminServer};
use strata_proto::v1::strata_data_server::{StrataData, StrataDataServer};
use strata_proto::v1::strata_feed_server::{StrataFeed, StrataFeedServer};
use stratadb_client::{
    AccessToken, ClientConfig, ClientError, FnTokenProvider, KeyElement, KeyPattern, KeyspaceRef,
    PutOptions, StrataClient,
};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::{Request, Response, Status};

#[derive(Clone)]
struct MockAuthState {
    expected_token: Arc<str>,
    requests: Arc<AtomicU32>,
    stream_item_unauth: Arc<AtomicBool>,
}

impl MockAuthState {
    fn check_auth<T>(&self, req: &Request<T>) -> Result<(), Status> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        let expected = format!("Bearer {}", self.expected_token);
        let actual = req
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok());
        if actual == Some(expected.as_str()) {
            Ok(())
        } else {
            Err(Status::unauthenticated("token expired or invalid"))
        }
    }
}

#[tonic::async_trait]
impl StrataAdmin for MockAuthState {
    async fn get_routing(
        &self,
        req: Request<v1::GetRoutingRequest>,
    ) -> Result<Response<v1::GetRoutingResponse>, Status> {
        self.check_auth(&req)?;
        Ok(Response::new(v1::GetRoutingResponse {
            routing_version: 7,
            ..v1::GetRoutingResponse::default()
        }))
    }

    async fn describe_keyspace(
        &self,
        req: Request<v1::DescribeKeyspaceRequest>,
    ) -> Result<Response<v1::DescribeKeyspaceResponse>, Status> {
        self.check_auth(&req)?;
        Ok(Response::new(v1::DescribeKeyspaceResponse {
            spec: Some(v1::KeyspaceSpec {
                indexes: vec![v1::IndexSpec {
                    name: "idx_status".to_owned(),
                    state: v1::IndexState::Active as i32,
                    ..v1::IndexSpec::default()
                }],
                ..v1::KeyspaceSpec::default()
            }),
            ..v1::DescribeKeyspaceResponse::default()
        }))
    }

    async fn ensure_consumer(
        &self,
        req: Request<v1::EnsureConsumerRequest>,
    ) -> Result<Response<v1::EnsureConsumerResponse>, Status> {
        self.check_auth(&req)?;
        Ok(Response::new(v1::EnsureConsumerResponse {
            consumer_group: "cg-1".to_owned(),
            lease_keyspace: "leases".to_owned(),
            deadletter_keyspace: "dlq".to_owned(),
            created: true,
            recreated: false,
        }))
    }

    async fn health(
        &self,
        req: Request<v1::HealthRequest>,
    ) -> Result<Response<v1::HealthResponse>, Status> {
        self.check_auth(&req)?;
        Ok(Response::new(v1::HealthResponse {
            node_id: "auth-mock".to_owned(),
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
}

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

#[tonic::async_trait]
impl StrataData for MockAuthState {
    type GetManyStream = BoxStream<v1::GetManyItem>;
    type SnapshotStream = BoxStream<v1::SnapshotBatch>;

    async fn get(&self, req: Request<v1::GetRequest>) -> Result<Response<v1::GetResponse>, Status> {
        self.check_auth(&req)?;
        Ok(Response::new(v1::GetResponse::default()))
    }

    async fn put(&self, req: Request<v1::PutRequest>) -> Result<Response<v1::PutResponse>, Status> {
        self.check_auth(&req)?;
        Ok(Response::new(v1::PutResponse {
            version: Some(v1::DocumentVersion {
                epoch: 1,
                position: 5,
            }),
            ..v1::PutResponse::default()
        }))
    }

    async fn get_many(
        &self,
        req: Request<v1::GetManyRequest>,
    ) -> Result<Response<Self::GetManyStream>, Status> {
        let auth_res = self.check_auth(&req);
        if self.stream_item_unauth.load(Ordering::SeqCst) {
            if let Err(status) = auth_res {
                let s: Self::GetManyStream =
                    Box::pin(futures::stream::once(async move { Err(status) }));
                return Ok(Response::new(s));
            }
        } else {
            auth_res?;
        }
        let item = v1::GetManyItem {
            request_index: 0,
            ..v1::GetManyItem::default()
        };
        let s: Self::GetManyStream = Box::pin(futures::stream::once(async move { Ok(item) }));
        Ok(Response::new(s))
    }

    async fn explain(
        &self,
        req: Request<v1::ExplainRequest>,
    ) -> Result<Response<v1::ExplainResponse>, Status> {
        self.check_auth(&req)?;
        Ok(Response::new(v1::ExplainResponse {
            mode: v1::ScanPlanMode::Exact as i32,
            routing_version: 3,
            pruned_partition_ids: vec!["p0".to_owned()],
            ..v1::ExplainResponse::default()
        }))
    }

    async fn snapshot(
        &self,
        _: Request<v1::SnapshotRequest>,
    ) -> Result<Response<Self::SnapshotStream>, Status> {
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
    async fn scan(
        &self,
        _: Request<v1::ScanRequest>,
    ) -> Result<Response<v1::ScanResponse>, Status> {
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
impl StrataFeed for MockAuthState {
    type SubscribeStream = BoxStream<v1::SubscribeItem>;
    type WatchStream = BoxStream<v1::WatchItem>;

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
        req: Request<v1::GetCheckpointsRequest>,
    ) -> Result<Response<v1::GetCheckpointsResponse>, Status> {
        self.check_auth(&req)?;
        Ok(Response::new(v1::GetCheckpointsResponse::default()))
    }
}

async fn start_mock_server(
    expected_token: &str,
    stream_item_unauth: bool,
) -> (String, Arc<AtomicU32>, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let requests = Arc::new(AtomicU32::new(0));
    let state = MockAuthState {
        expected_token: Arc::from(expected_token),
        requests: Arc::clone(&requests),
        stream_item_unauth: Arc::new(AtomicBool::new(stream_item_unauth)),
    };
    let incoming = futures::stream::unfold(listener, |l| async move {
        let res = l.accept().await.map(|(s, _)| s);
        Some((res, l))
    });
    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(StrataAdminServer::new(state.clone()))
            .add_service(StrataDataServer::new(state.clone()))
            .add_service(StrataFeedServer::new(state))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = rx.await;
            })
            .await;
    });
    (format!("http://{addr}"), requests, tx)
}

#[tokio::test]
async fn put_reuses_short_ttl_refreshed_token_and_works_with_max_attempts_one() {
    let (uri, _reqs, shutdown) = start_mock_server("fresh-short", false).await;
    let calls = Arc::new(AtomicU32::new(0));
    let calls_cl = Arc::clone(&calls);

    let mut cfg = ClientConfig::new(uri.clone());
    cfg.validate_on_start = false;
    cfg.max_attempts = 1;
    cfg.token_refresh_ahead = Duration::from_secs(60);
    cfg.token_provider = Some(FnTokenProvider::new(move |force_refresh: bool| {
        calls_cl.fetch_add(1, Ordering::SeqCst);
        async move {
            if force_refresh {
                Ok(AccessToken::with_expiry(
                    "fresh-short",
                    SystemTime::now() + Duration::from_secs(10),
                ))
            } else {
                Ok(AccessToken::with_expiry(
                    "stale-tok",
                    SystemTime::now() + Duration::from_secs(3600),
                ))
            }
        }
    }));

    let client = StrataClient::connect(cfg).await.expect("connect");
    let ks = KeyspaceRef::new("default", "default");
    let key = [KeyElement::str("k1")];
    let put = client
        .put(&ks, &key, Bytes::from_static(b"{}"), PutOptions::default())
        .await
        .expect("put succeeds after forced refresh");
    assert_eq!(put.attempts, 2);
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    // If forced refresh still returns a rejected token, max_attempts=1 must return Unauthenticated.
    let mut bad_cfg = ClientConfig::new(uri);
    bad_cfg.validate_on_start = false;
    bad_cfg.max_attempts = 1;
    bad_cfg.token_provider = Some(FnTokenProvider::new(|force_refresh: bool| async move {
        Ok(AccessToken::permanent(if force_refresh {
            "still-wrong"
        } else {
            "wrong"
        }))
    }));
    let bad_client = StrataClient::connect(bad_cfg).await.expect("connect bad");
    let err = bad_client
        .put(&ks, &key, Bytes::from_static(b"{}"), PutOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(err, ClientError::Unauthenticated { .. }));
    let _ = shutdown.send(());
}

async fn stale_then_fresh_client(uri: &str, validate_on_start: bool) -> StrataClient {
    let mut cfg = ClientConfig::new(uri.to_owned());
    cfg.validate_on_start = validate_on_start;
    cfg.pre_registered_keyspaces = vec!["default".to_owned()];
    cfg.token_provider = Some(FnTokenProvider::new(|force: bool| async move {
        Ok(AccessToken::permanent(if force {
            "fresh-admin"
        } else {
            "stale-admin"
        }))
    }));
    StrataClient::connect(cfg).await.expect("connect")
}

#[tokio::test]
async fn admin_and_query_rpcs_retry_once_on_unauthenticated_and_reject_invalid_tokens() {
    let (uri, reqs, shutdown) = start_mock_server("fresh-admin", false).await;
    let ks = KeyspaceRef::new("default", "default");
    let key = vec![KeyElement::str("a")];
    let pat = KeyPattern::new().eq(KeyElement::str("a"));

    // 1. Invalid CR/LF static token fails closed before any RPC reaches the server.
    let mut bad_static = ClientConfig::new(uri.clone());
    bad_static.validate_on_start = false;
    bad_static.bearer_token = Some("bad-token\n".to_owned());
    let bad_client = StrataClient::connect(bad_static).await.expect("connect");
    assert!(matches!(
        bad_client.health().await,
        Err(ClientError::Unauthenticated { .. })
    ));
    assert_eq!(reqs.load(Ordering::SeqCst), 0);

    // 2. Connect with validate_on_start + all 8 admin/query RPCs refresh on UNAUTHENTICATED.
    let _ = stale_then_fresh_client(&uri, true).await;
    let c = stale_then_fresh_client(&uri, false).await;
    assert_eq!(c.health().await.unwrap().node_id, "auth-mock");
    let c = stale_then_fresh_client(&uri, false).await;
    assert_eq!(
        c.refresh_routing(&ks, None).await.unwrap().routing_version,
        7
    );
    stale_then_fresh_client(&uri, false)
        .await
        .describe_keyspace_exists(&ks)
        .await
        .unwrap();
    stale_then_fresh_client(&uri, false)
        .await
        .check_index_queryable(&ks, "idx_status", false)
        .await
        .unwrap();
    stale_then_fresh_client(&uri, false)
        .await
        .ensure_consumer(&ks, "cg-1", "svc")
        .await
        .unwrap();
    let c = stale_then_fresh_client(&uri, false).await;
    assert_eq!(c.get_checkpoints(&ks, "cg-1").await.unwrap().len(), 0);
    let c = stale_then_fresh_client(&uri, false).await;
    assert_eq!(
        c.get_many(&ks, std::slice::from_ref(&key), None, None)
            .await
            .unwrap()
            .len(),
        1
    );
    let c = stale_then_fresh_client(&uri, false).await;
    assert_eq!(
        c.explain(&ks, &pat, None, false)
            .await
            .unwrap()
            .routing_version,
        3
    );
    let _ = shutdown.send(());

    // 3. GetMany stream-item UNAUTHENTICATED before any item also refreshes and succeeds.
    let (stream_uri, _sreqs, stream_shutdown) = start_mock_server("fresh-admin", true).await;
    let sc = stale_then_fresh_client(&stream_uri, false).await;
    assert_eq!(sc.get_many(&ks, &[key], None, None).await.unwrap().len(), 1);
    let _ = stream_shutdown.send(());
}
