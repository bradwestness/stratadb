//! PR C (`v1.0` proto freeze & Rust `stratadb-client` API freeze) regression tests:
//! - `CreateKeyspaceResponse.schema_version` and `DescribeKeyspaceResponse.schema_version`
//!   (`StrataClient::describe_keyspace_full`)
//! - `DeleteRange` bytes-cursor continuation (`delete_range_from_cursor`, `next_start_key_tuple`,
//!   and mutual-exclusion rejection when both `start_key` and `start_key_encoded` are set)
//! - Typed `ClientDeleteReason` on `HistoryEntry.delete_reason` and `FeedChangeEvent.delete_reason`
//! - `StrataClient::batch` client-side `ttl_seconds == Some(0)` rejection
//! - Fail-closed `achieved_durability` verification when `WriteDurability::Archived` is requested
//!   against a legacy server returning `DURABILITY_UNSPECIFIED` / `DURABILITY_REPLICATED`.

use bytes::Bytes;
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_data_server::{StrataData, StrataDataServer};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use stratadb_client::{
    BatchMutation, ClientConfig, ClientDeleteReason, ClientError, ClientFeedImageMode,
    ClientKeyLevelKind, ClientTierProfile, DeleteOptions, FeedItemEvent, FeedStartMode,
    HistoryOptions, KeyElement, KeyLevelSpec, KeyspaceRef, KeyspaceSpec, OnPositionExpired,
    PutOptions, StrataClient, WriteDurability,
};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};

#[tokio::test]
async fn live_proto_v1_freeze_schema_version_delete_range_cursor_and_delete_reason() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("prc-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let client = StrataClient::connect(ClientConfig::new(node.endpoint_uri()))
        .await
        .expect("connect");

    let ks = KeyspaceRef::new("default", "orders");
    let spec = KeyspaceSpec {
        keyspace: ks.clone(),
        tier_profile: ClientTierProfile::Full,
        key_levels: vec![KeyLevelSpec {
            name: "id".to_owned(),
            level_type: ClientKeyLevelKind::String,
        }],
        group_depth: 1,
        feed_images: ClientFeedImageMode::NewAndOld,
        default_ttl_seconds: None,
        indexes: Vec::new(),
        max_group_bytes: None,
    };
    let _ = client
        .create_keyspace(&spec, true)
        .await
        .expect("create ks");

    let full = client
        .describe_keyspace_full(&ks)
        .await
        .expect("describe_keyspace_full");
    assert!(
        full.schema_version >= 1,
        "expected schema_version >= 1, got {}",
        full.schema_version
    );
    assert!(full.routing_version >= 1);

    // Batch client-side TTL validation rejects ttl_seconds = 0 before sending RPC.
    let bad_batch = client
        .batch(
            &ks,
            &[BatchMutation::Put {
                key: vec![KeyElement::str("bad")],
                json: Bytes::from_static(br#"{"v":1}"#),
                options: PutOptions {
                    ttl_seconds: Some(0),
                    ..PutOptions::default()
                },
            }],
            None,
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(bad_batch, ClientError::InvalidRequest { .. }));

    verify_delete_reason_in_history_and_feed(&client, &ks).await;
    verify_delete_range_cursor_and_conflict(&client, &ks, &node.endpoint_uri()).await;

    node.shutdown().await.expect("shutdown");
}

async fn verify_delete_reason_in_history_and_feed(client: &StrataClient, ks: &KeyspaceRef) {
    let target = vec![KeyElement::str("hist-1")];
    let _ = client
        .put(
            ks,
            &target,
            Bytes::from_static(br#"{"v":1}"#),
            PutOptions::default(),
        )
        .await
        .expect("put hist-1");
    let _ = client
        .delete(ks, &target, DeleteOptions::default())
        .await
        .expect("delete hist-1");

    let hist = client
        .history(ks, &target, HistoryOptions::default())
        .await
        .expect("history");
    let tomb = hist
        .entries
        .iter()
        .find(|e| e.deleted)
        .expect("tombstone entry");
    assert_eq!(tomb.delete_reason, Some(ClientDeleteReason::Explicit));

    let mut sub = client
        .subscribe(
            ks,
            "cg_reason",
            FeedStartMode::Beginning,
            OnPositionExpired::Stop,
            32,
        )
        .await
        .expect("subscribe");
    let mut saw_delete_reason = false;
    for _ in 0..8 {
        match tokio::time::timeout(std::time::Duration::from_secs(2), sub.next_event()).await {
            Ok(Ok(Some(FeedItemEvent::Change(ev)))) if ev.is_delete => {
                assert_eq!(ev.delete_reason, Some(ClientDeleteReason::Explicit));
                saw_delete_reason = true;
                break;
            }
            Ok(Ok(Some(_))) => {}
            _ => break,
        }
    }
    assert!(
        saw_delete_reason,
        "expected delete event with delete_reason"
    );
}

async fn verify_delete_range_cursor_and_conflict(
    client: &StrataClient,
    ks: &KeyspaceRef,
    endpoint_uri: &str,
) {
    for i in 0..5 {
        let _ = client
            .put(
                ks,
                &[KeyElement::str(format!("r-{i}"))],
                Bytes::from_static(br#"{"ok":true}"#),
                PutOptions::default(),
            )
            .await
            .expect("put range key");
    }
    let page1 = client
        .delete_range(
            ks,
            Some(&[KeyElement::str("r-0")]),
            Some(&[KeyElement::str("r-9")]),
            2,
            None,
        )
        .await
        .expect("delete_range page 1");
    assert_eq!(page1.deleted_count, 2);
    assert!(page1.has_more);
    assert!(!page1.next_start_key.is_empty());
    assert!(page1.next_start_key_tuple.is_some());

    let page2 = client
        .delete_range_from_cursor(
            ks,
            page1.next_start_key,
            Some(&[KeyElement::str("r-9")]),
            10,
            None,
        )
        .await
        .expect("delete_range page 2");
    assert_eq!(page2.deleted_count, 3);
    assert!(!page2.has_more);

    let mut raw_data = StrataDataClient::connect(endpoint_uri.to_owned())
        .await
        .expect("raw data");
    let conflict = raw_data
        .delete_range(v1::DeleteRangeRequest {
            keyspace: Some(v1::KeyspaceRef {
                namespace: "default".to_owned(),
                keyspace: "orders".to_owned(),
            }),
            start_key: Some(v1::TupleKey {
                components: vec![v1::KeyValue {
                    value: Some(v1::key_value::Value::StringValue("a".to_owned())),
                }],
            }),
            start_key_encoded: Some(Bytes::from_static(b"\x02a\x00")),
            end_key: None,
            max_deletes: 10,
            durability: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(conflict.code(), tonic::Code::InvalidArgument);
}

#[derive(Clone, Default)]
struct LegacyUnconfirmedDataService;

#[tonic::async_trait]
impl StrataData for LegacyUnconfirmedDataService {
    type GetManyStream = tokio_stream::Empty<Result<v1::GetManyItem, Status>>;
    type SnapshotStream = tokio_stream::Empty<Result<v1::SnapshotBatch, Status>>;

    async fn get(&self, _: Request<v1::GetRequest>) -> Result<Response<v1::GetResponse>, Status> {
        Ok(Response::new(v1::GetResponse::default()))
    }
    async fn get_many(
        &self,
        _: Request<v1::GetManyRequest>,
    ) -> Result<Response<Self::GetManyStream>, Status> {
        Ok(Response::new(tokio_stream::empty()))
    }
    async fn put(&self, _: Request<v1::PutRequest>) -> Result<Response<v1::PutResponse>, Status> {
        // Legacy server omits achieved_durability (defaults to 0 = Unspecified).
        Ok(Response::new(v1::PutResponse {
            version: Some(v1::DocumentVersion {
                epoch: 1,
                position: 1,
            }),
            previous: None,
            deduplicated: false,
            achieved_durability: v1::Durability::Unspecified as i32,
        }))
    }
    async fn patch(
        &self,
        _: Request<v1::PatchRequest>,
    ) -> Result<Response<v1::PatchResponse>, Status> {
        Ok(Response::new(v1::PatchResponse {
            version: Some(v1::DocumentVersion {
                epoch: 1,
                position: 2,
            }),
            document: None,
            deduplicated: false,
            achieved_durability: v1::Durability::Replicated as i32,
        }))
    }
    async fn delete(
        &self,
        _: Request<v1::DeleteRequest>,
    ) -> Result<Response<v1::DeleteResponse>, Status> {
        Ok(Response::new(v1::DeleteResponse {
            deleted: true,
            version: Some(v1::DocumentVersion {
                epoch: 1,
                position: 3,
            }),
            previous: None,
            deduplicated: false,
            achieved_durability: v1::Durability::Replicated as i32,
        }))
    }
    async fn delete_range(
        &self,
        _: Request<v1::DeleteRangeRequest>,
    ) -> Result<Response<v1::DeleteRangeResponse>, Status> {
        Ok(Response::new(v1::DeleteRangeResponse {
            deleted_count: 1,
            has_more: false,
            next_start_key: Bytes::new(),
            next_start_key_tuple: None,
            committed_versions: Vec::new(),
            achieved_durability: v1::Durability::Replicated as i32,
        }))
    }
    async fn batch(
        &self,
        _: Request<v1::BatchRequest>,
    ) -> Result<Response<v1::BatchResponse>, Status> {
        Ok(Response::new(v1::BatchResponse {
            version: Some(v1::DocumentVersion {
                epoch: 1,
                position: 4,
            }),
            results: Vec::new(),
            deduplicated: false,
            achieved_durability: v1::Durability::Replicated as i32,
        }))
    }
    async fn scan(
        &self,
        _: Request<v1::ScanRequest>,
    ) -> Result<Response<v1::ScanResponse>, Status> {
        Ok(Response::new(v1::ScanResponse::default()))
    }
    async fn explain(
        &self,
        _: Request<v1::ExplainRequest>,
    ) -> Result<Response<v1::ExplainResponse>, Status> {
        Ok(Response::new(v1::ExplainResponse::default()))
    }
    async fn snapshot(
        &self,
        _: Request<v1::SnapshotRequest>,
    ) -> Result<Response<Self::SnapshotStream>, Status> {
        Ok(Response::new(tokio_stream::empty()))
    }
    async fn history(
        &self,
        _: Request<v1::HistoryRequest>,
    ) -> Result<Response<v1::HistoryResponse>, Status> {
        Ok(Response::new(v1::HistoryResponse::default()))
    }
    async fn aggregate(
        &self,
        _: Request<v1::AggregateRequest>,
    ) -> Result<Response<v1::AggregateResponse>, Status> {
        Ok(Response::new(v1::AggregateResponse::default()))
    }
}

#[tokio::test]
async fn rust_client_fails_closed_when_archived_durability_unconfirmed() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(StrataDataServer::new(LegacyUnconfirmedDataService))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });

    let client = StrataClient::connect(ClientConfig::new(format!("http://{addr}")))
        .await
        .expect("connect");
    let ks = KeyspaceRef::new("default", "default");
    let err = client
        .put(
            &ks,
            &[KeyElement::str("k1")],
            Bytes::from_static(br#"{"a":1}"#),
            PutOptions {
                durability: Some(WriteDurability::Archived),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            ClientError::DurabilityUnconfirmed {
                outcome_unknown: true,
                ..
            }
        ) && err.outcome_unknown(),
        "expected DurabilityUnconfirmed(outcome_unknown=true), got {err:?}"
    );
    let del_err = client
        .delete(
            &ks,
            &[KeyElement::str("k1")],
            DeleteOptions {
                durability: Some(WriteDurability::Archived),
                ..DeleteOptions::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            del_err,
            ClientError::DurabilityUnconfirmed {
                outcome_unknown: true,
                ..
            }
        ),
        "expected DurabilityUnconfirmed on delete, got {del_err:?}"
    );
    let dr_err = client
        .delete_range(
            &ks,
            Some(&[KeyElement::str("a")]),
            Some(&[KeyElement::str("z")]),
            10,
            Some(WriteDurability::Archived),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            dr_err,
            ClientError::DurabilityUnconfirmed {
                outcome_unknown: true,
                ..
            }
        ),
        "expected DurabilityUnconfirmed on delete_range, got {dr_err:?}"
    );

    server.abort();
}
