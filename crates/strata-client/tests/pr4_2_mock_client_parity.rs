//! Mock-server tests for PR 4.2 Rust `StrataClient` parity:
//! - Unsorted route sorting in `routing_from_proto`
//! - `FeedStartMode::Beginning` fetching routing version 1
//! - Mid-snapshot `MOVED`/split child resume in `snapshot_with_handoff`
//! - Multi-page `index_scan` pagination, dead-marker skip, `sourceVersion` verify, and typed keys

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use bytes::Bytes;
use strata_keys::{KeyElement, KeyPattern, PatternElem, encode_tuple};
use strata_proto::v1;
use strata_proto::v1::strata_admin_server::StrataAdmin;
use strata_proto::v1::strata_data_server::StrataData;
use strata_proto::v1::strata_feed_server::StrataFeed;
use stratadb_client::{
    ClientConfig, FeedStartMode, IndexScanOptions, KeyspaceRef, OnPositionExpired, StrataClient,
};
use tokio::sync::Mutex;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use common::{BoxStream, encoded_str, make_doc, moved_status, route, spawn_counting_server};

macro_rules! impl_parity_admin {
    ($($name:ident($req:ty) -> $resp:ty),* $(,)?) => {
        #[tonic::async_trait]
        impl StrataAdmin for ParityMockNode {
            async fn get_routing(
                &self,
                req: Request<v1::GetRoutingRequest>,
            ) -> Result<Response<v1::GetRoutingResponse>, Status> {
                let ver = req.into_inner().version;
                self.routing_versions_seen.lock().await.push(ver);
                let parts = if ver == Some(1) {
                    self.routing_v1.lock().await.clone()
                } else if self.split_triggered.load(Ordering::SeqCst) {
                    self.routing_after_split.lock().await.clone()
                } else {
                    self.routing_latest.lock().await.clone()
                };
                Ok(Response::new(v1::GetRoutingResponse {
                    routing_version: ver.unwrap_or(2),
                    unchanged: false,
                    partitions: parts,
                }))
            }
            async fn describe_keyspace(
                &self,
                _: Request<v1::DescribeKeyspaceRequest>,
            ) -> Result<Response<v1::DescribeKeyspaceResponse>, Status> {
                Ok(Response::new(v1::DescribeKeyspaceResponse {
                    spec: Some(v1::KeyspaceSpec {
                        keyspace: Some(v1::KeyspaceRef {
                            namespace: "default".to_owned(),
                            keyspace: "orders".to_owned(),
                        }),
                        indexes: vec![v1::IndexSpec {
                            name: "by_email".to_owned(),
                            scope: v1::IndexScope::Global as i32,
                            state: v1::IndexState::Active as i32,
                            key_levels: Vec::new(),
                        }],
                        ..Default::default()
                    }),
                    routing_version: 1,
                    schema_version: 1,
                }))
            }
            async fn health(
                &self,
                _: Request<v1::HealthRequest>,
            ) -> Result<Response<v1::HealthResponse>, Status> {
                Ok(Response::new(v1::HealthResponse {
                    node_id: "mock".to_owned(),
                    zone: "z1".to_owned(),
                    ready: true,
                    version: "test".to_owned(),
                }))
            }
            $(
                async fn $name(&self, _: Request<$req>) -> Result<Response<$resp>, Status> {
                    Err(Status::unimplemented(""))
                }
            )*
        }
    };
}

macro_rules! impl_parity_data {
    ($($name:ident($req:ty) -> $resp:ty),* $(,)?) => {
        #[tonic::async_trait]
        impl StrataData for ParityMockNode {
            type SnapshotStream = BoxStream<v1::SnapshotBatch>;
            type GetManyStream = BoxStream<v1::GetManyItem>;

            async fn snapshot(
                &self,
                req: Request<v1::SnapshotRequest>,
            ) -> Result<Response<Self::SnapshotStream>, Status> {
                self.handle_snapshot(req.into_inner()).await
            }

            async fn scan(
                &self,
                req: Request<v1::ScanRequest>,
            ) -> Result<Response<v1::ScanResponse>, Status> {
                self.handle_scan(req.into_inner()).await
            }

            async fn get_many(
                &self,
                req: Request<v1::GetManyRequest>,
            ) -> Result<Response<Self::GetManyStream>, Status> {
                self.handle_get_many(req.into_inner()).await
            }

            $(
                async fn $name(&self, _: Request<$req>) -> Result<Response<$resp>, Status> {
                    Err(Status::unimplemented(""))
                }
            )*
        }
    };
}

#[derive(Clone, Default)]
struct ParityMockNode {
    routing_v1: Arc<Mutex<Vec<v1::PartitionRoute>>>,
    routing_latest: Arc<Mutex<Vec<v1::PartitionRoute>>>,
    routing_after_split: Arc<Mutex<Vec<v1::PartitionRoute>>>,
    routing_versions_seen: Arc<Mutex<Vec<Option<u64>>>>,
    split_triggered: Arc<AtomicBool>,
    index_scan_calls: Arc<AtomicU32>,
    source_docs: Arc<Mutex<BTreeMap<Bytes, v1::Document>>>,
}

impl_parity_admin!(
    create_keyspace(v1::CreateKeyspaceRequest) -> v1::CreateKeyspaceResponse,
    list_keyspaces(v1::ListKeyspacesRequest) -> v1::ListKeyspacesResponse,
    apply_schema(v1::ApplySchemaRequest) -> v1::ApplySchemaResponse,
    drop_keyspace(v1::DropKeyspaceRequest) -> v1::DropKeyspaceResponse,
    undrop_keyspace(v1::UndropKeyspaceRequest) -> v1::UndropKeyspaceResponse,
    get_index_advice(v1::GetIndexAdviceRequest) -> v1::GetIndexAdviceResponse,
    split_partition(v1::SplitPartitionRequest) -> v1::SplitPartitionResponse,
    ensure_consumer(v1::EnsureConsumerRequest) -> v1::EnsureConsumerResponse,
    list_consumers(v1::ListConsumersRequest) -> v1::ListConsumersResponse,
    drop_consumer(v1::DropConsumerRequest) -> v1::DropConsumerResponse,
    drain_node(v1::DrainNodeRequest) -> v1::DrainNodeResponse,
    scrub(v1::ScrubRequest) -> v1::ScrubResponse,
    restore_to_point(v1::RestoreToPointRequest) -> v1::RestoreToPointResponse,
    restore_cluster(v1::RestoreClusterRequest) -> v1::RestoreClusterResponse,
    unsafe_recover(v1::UnsafeRecoverRequest) -> v1::UnsafeRecoverResponse,
    set_upgrade_gate(v1::SetUpgradeGateRequest) -> v1::SetUpgradeGateResponse,
    get_upgrade_gate(v1::GetUpgradeGateRequest) -> v1::GetUpgradeGateResponse,
    get_dr_status(v1::GetDrStatusRequest) -> v1::GetDrStatusResponse,
    freeze_region(v1::FreezeRegionRequest) -> v1::FreezeRegionResponse,
    promote_region(v1::PromoteRegionRequest) -> v1::PromoteRegionResponse,
);

impl ParityMockNode {
    async fn handle_snapshot(
        &self,
        req: v1::SnapshotRequest,
    ) -> Result<Response<BoxStream<v1::SnapshotBatch>>, Status> {
        let pid = req.partition_id;
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let mk = |documents, pos, done, resume_after| v1::SnapshotBatch {
            documents,
            snapshot_position: Some(v1::DocumentVersion {
                epoch: 1,
                position: pos,
            }),
            done,
            resume_after,
        };
        if pid == "p0" && !self.split_triggered.swap(true, Ordering::SeqCst) {
            let _ = tx
                .send(Ok(mk(
                    vec![make_doc("a1", r#"{"v":1}"#, 1)],
                    10,
                    false,
                    encoded_str("a1"),
                )))
                .await;
            let children = self.routing_after_split.lock().await.clone();
            let _ = tx.send(Err(moved_status(2, children))).await;
        } else if pid == "p0a" {
            let docs = vec![
                make_doc("a1", r#"{"v":1}"#, 1),
                make_doc("a2", r#"{"v":2}"#, 2),
            ];
            let _ = tx.send(Ok(mk(docs, 12, true, Bytes::new()))).await;
        } else {
            let docs = vec![make_doc("m1", r#"{"v":3}"#, 3)];
            let _ = tx.send(Ok(mk(docs, 15, true, Bytes::new()))).await;
        }
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        )))
    }

    async fn handle_scan(
        &self,
        req: v1::ScanRequest,
    ) -> Result<Response<v1::ScanResponse>, Status> {
        let ks_name = req.keyspace.map_or_default(|k| k.keyspace);
        assert_eq!(
            ks_name, "orders.index.by_email",
            "global index_scan must target {{ks}}.index.{{name}}"
        );
        let call = self.index_scan_calls.fetch_add(1, Ordering::SeqCst);
        let src_docs = self.source_docs.lock().await;
        let entries: Vec<(Bytes, u64, u64)> = src_docs
            .iter()
            .map(|(k, d)| {
                let v = d.version.unwrap_or_default();
                (k.clone(), v.epoch, v.position)
            })
            .collect();
        let mk_idx = |name: &str, json: String, pos: u64| v1::Document {
            encoded_key: encode_tuple(&[KeyElement::String(name.to_owned())]).unwrap(),
            json: Bytes::from(json),
            version: Some(v1::DocumentVersion {
                epoch: 1,
                position: pos,
            }),
            ..Default::default()
        };
        let to_hex = |b: &[u8]| {
            use std::fmt::Write;
            b.iter().fold(String::new(), |mut s, x| {
                let _ = write!(s, "{x:02x}");
                s
            })
        };
        let (docs, next_tok) = if call == 0 {
            let (k0, e0, v0) = &entries[0];
            let bad_utf8 = mk_idx(
                "idx0_bad",
                r#"{"source_key_hex":"aéa","sourcePosition":1}"#.to_owned(),
                1,
            );
            let dead_doc = mk_idx(
                "idx1_dead",
                format!(
                    r#"{{"dead":true,"source_key_hex":"{}","sourceEpoch":{e0},"sourcePosition":{v0}}}"#,
                    to_hex(k0)
                ),
                1,
            );
            let live1 = mk_idx(
                "idx2_live",
                format!(
                    r#"{{"source_key_hex":"{}","sourceEpoch":{e0},"sourcePosition":{v0}}}"#,
                    to_hex(k0)
                ),
                2,
            );
            let tok = live1.encoded_key.clone();
            (vec![bad_utf8, dead_doc, live1], tok)
        } else if call == 1 {
            let (k1, e1, v1) = &entries[1];
            let wrong_epoch = mk_idx(
                "idx3_stale",
                format!(
                    r#"{{"source_key_hex":"{}","sourceEpoch":99,"sourcePosition":{v1}}}"#,
                    to_hex(k1)
                ),
                3,
            );
            let live2 = mk_idx(
                "idx4_live",
                format!(
                    r#"{{"source_key_hex":"{}","sourceEpoch":{e1},"sourcePosition":{v1}}}"#,
                    to_hex(k1)
                ),
                4,
            );
            (vec![wrong_epoch, live2], Bytes::new())
        } else {
            (Vec::new(), Bytes::new())
        };
        Ok(Response::new(v1::ScanResponse {
            documents: docs,
            next_page_token: next_tok,
            metrics: None,
        }))
    }

    async fn handle_get_many(
        &self,
        req: v1::GetManyRequest,
    ) -> Result<Response<BoxStream<v1::GetManyItem>>, Status> {
        let map = self.source_docs.lock().await;
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        for (idx, tk) in req.keys.into_iter().enumerate() {
            let encoded = strata_server::grpc::convert::tuple_key_to_encoded_bytes(Some(&tk))
                .expect("encode mock get_many key");
            let item = v1::GetManyItem {
                request_index: u32::try_from(idx).unwrap_or(0),
                document: map.get(&encoded).cloned(),
                filter_error: false,
                read_position: Some(v1::DocumentVersion {
                    epoch: 1,
                    position: 10,
                }),
            };
            let _ = tx.send(Ok(item)).await;
        }
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        )))
    }
}

impl_parity_data!(
    get(v1::GetRequest) -> v1::GetResponse,
    put(v1::PutRequest) -> v1::PutResponse,
    patch(v1::PatchRequest) -> v1::PatchResponse,
    delete(v1::DeleteRequest) -> v1::DeleteResponse,
    delete_range(v1::DeleteRangeRequest) -> v1::DeleteRangeResponse,
    batch(v1::BatchRequest) -> v1::BatchResponse,
    explain(v1::ExplainRequest) -> v1::ExplainResponse,
    history(v1::HistoryRequest) -> v1::HistoryResponse,
    aggregate(v1::AggregateRequest) -> v1::AggregateResponse,
);

#[tonic::async_trait]
impl StrataFeed for ParityMockNode {
    type SubscribeStream = BoxStream<v1::SubscribeItem>;
    type WatchStream = BoxStream<v1::WatchItem>;
    type ConsumeStream = BoxStream<v1::ConsumeServerMsg>;
    async fn subscribe(
        &self,
        _: Request<v1::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let (_tx, rx) = tokio::sync::mpsc::channel(1);
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        )))
    }
    async fn watch(
        &self,
        _: Request<v1::WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn consume(
        &self,
        _: Request<tonic::Streaming<v1::ConsumeClientMsg>>,
    ) -> Result<Response<Self::ConsumeStream>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn checkpoint(
        &self,
        _: Request<v1::CheckpointRequest>,
    ) -> Result<Response<v1::CheckpointResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn get_checkpoints(
        &self,
        _: Request<v1::GetCheckpointsRequest>,
    ) -> Result<Response<v1::GetCheckpointsResponse>, Status> {
        Err(Status::unimplemented(""))
    }
}

#[tokio::test]
async fn client_sorts_routes_fetches_v1_resumes_snapshot_split_and_paginates_index_scan() {
    let node = ParityMockNode::default();
    let (uri, _, shut) = spawn_counting_server(node.clone(), node.clone(), node.clone()).await;
    *node.routing_v1.lock().await = vec![route("p0", "", "", &uri)];
    *node.routing_latest.lock().await =
        vec![route("p0b", "m", "", &uri), route("p0a", "", "m", &uri)];
    let mut cfg = ClientConfig::new(uri.clone());
    cfg.validate_on_start = false;
    let client = StrataClient::connect(cfg).await.expect("connect");
    let ks = KeyspaceRef::new("default", "orders");
    // 1. Unsorted partitions returned by server must be sorted by min_key.
    let table = client.refresh_routing(&ks, None).await.expect("refresh");
    assert_eq!(table.partitions[0].partition_id, "p0a");
    assert_eq!(table.partitions[1].partition_id, "p0b");
    // 2. FeedStartMode::Beginning fetches routing version 1.
    let _sub = client
        .subscribe(
            &ks,
            "cg-v1",
            FeedStartMode::Beginning,
            OnPositionExpired::Stop,
            16,
        )
        .await
        .expect("subscribe beginning");
    assert!(
        node.routing_versions_seen.lock().await.contains(&Some(1)),
        "FeedStartMode::Beginning must request GetRouting(version=1)"
    );

    // 3. Mid-snapshot MOVED/split refreshes routing and completes children p0a + p0b.
    *node.routing_latest.lock().await = vec![route("p0", "", "", &uri)];
    *node.routing_after_split.lock().await =
        vec![route("p0b", "m", "", &uri), route("p0a", "", "m", &uri)];
    let snap = client
        .snapshot_with_handoff(&ks, 10)
        .await
        .expect("snapshot split resume");
    let snap_keys: Vec<Vec<KeyElement>> = snap.documents.into_iter().map(|d| d.key).collect();
    assert_eq!(
        snap_keys,
        vec![
            vec![KeyElement::String("a1".to_owned())],
            vec![KeyElement::String("a2".to_owned())],
            vec![KeyElement::String("m1".to_owned())],
        ]
    );
    let sub_from_snap = client
        .subscribe(
            &ks,
            "cg-snap",
            FeedStartMode::FromCursor(snap.cursor_token),
            OnPositionExpired::Stop,
            16,
        )
        .await
        .expect("subscribe from split snapshot cursor");
    let positions = sub_from_snap.partition_positions();
    assert!(
        !positions.contains_key("p0"),
        "sealed parent p0 must be dropped from cursor"
    );
    assert_eq!(positions.get("p0a"), Some(&12));
    assert_eq!(positions.get("p0b"), Some(&15));

    verify_mock_index_scan(&node, &client, &ks).await;
    let _ = shut.send(());
}

async fn verify_mock_index_scan(node: &ParityMockNode, client: &StrataClient, ks: &KeyspaceRef) {
    // 4. Multi-page index_scan skips dead markers, filters stale sourceVersion, decodes typed keys.
    let k1 = encode_tuple(&[
        KeyElement::Uuid(Uuid::from_bytes([0xAB; 16])),
        KeyElement::Uint64(42),
    ])
    .unwrap();
    let k2 = encode_tuple(&[
        KeyElement::Bytes(Bytes::from_static(b"\x01\x02")),
        KeyElement::Timestamp(1_700_000_000_000_000),
    ])
    .unwrap();
    {
        let mut docs = node.source_docs.lock().await;
        docs.insert(
            k1.clone(),
            v1::Document {
                encoded_key: k1.clone(),
                json: Bytes::from_static(br#"{"ok":1}"#),
                version: Some(v1::DocumentVersion {
                    epoch: 1,
                    position: 5,
                }),
                ..Default::default()
            },
        );
        docs.insert(
            k2.clone(),
            v1::Document {
                encoded_key: k2.clone(),
                json: Bytes::from_static(br#"{"ok":2}"#),
                version: Some(v1::DocumentVersion {
                    epoch: 1,
                    position: 6,
                }),
                ..Default::default()
            },
        );
    }
    let idx_docs = client
        .index_scan(
            ks,
            "by_email",
            &KeyPattern(vec![PatternElem::Any]),
            IndexScanOptions {
                limit: 3,
                verify: true,
                ..IndexScanOptions::default()
            },
        )
        .await
        .expect("index_scan");
    assert_eq!(idx_docs.len(), 2);
    assert!(node.index_scan_calls.load(Ordering::SeqCst) >= 2);
    let got_keys: BTreeSet<Bytes> = idx_docs.into_iter().map(|d| d.encoded_key).collect();
    assert!(got_keys.contains(&k1) && got_keys.contains(&k2));
}
