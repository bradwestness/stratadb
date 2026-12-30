use std::pin::Pin;

use bytes::Bytes;
use futures::Stream;
use strata_proto::peer::v1 as peer_v1;
use strata_proto::peer::v1::peer_replication_client::PeerReplicationClient;
use strata_proto::peer::v1::peer_replication_server::PeerReplicationServer;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_admin_server::{StrataAdmin, StrataAdminServer};
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_data_server::{StrataData, StrataDataServer};
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_proto::v1::strata_feed_server::{StrataFeed, StrataFeedServer};
use strata_proto::validate::{validate_put_request, validate_subscribe_request};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

use super::{sample_keyspace, sample_tuple_key};

#[path = "../grpc_loopback/mock_peer.rs"]
mod mock_peer;
use mock_peer::MockPeerService;

#[derive(Default)]
struct MockClientServices;

#[tonic::async_trait]
impl StrataData for MockClientServices {
    type GetManyStream = Pin<Box<dyn Stream<Item = Result<v1::GetManyItem, Status>> + Send>>;
    type SnapshotStream = Pin<Box<dyn Stream<Item = Result<v1::SnapshotBatch, Status>> + Send>>;

    async fn get(
        &self,
        _request: Request<v1::GetRequest>,
    ) -> Result<Response<v1::GetResponse>, Status> {
        Ok(Response::new(v1::GetResponse::default()))
    }

    async fn get_many(
        &self,
        _request: Request<v1::GetManyRequest>,
    ) -> Result<Response<Self::GetManyStream>, Status> {
        Ok(Response::new(Box::pin(tokio_stream::iter(vec![]))))
    }

    async fn put(
        &self,
        request: Request<v1::PutRequest>,
    ) -> Result<Response<v1::PutResponse>, Status> {
        let req = request.into_inner();
        validate_put_request(&req).map_err(|e| Status::invalid_argument(e.to_string()))?;
        Ok(Response::new(v1::PutResponse {
            version: Some(v1::DocumentVersion {
                epoch: 1,
                position: 7,
            }),
            previous: None,
            ..Default::default()
        }))
    }

    async fn patch(
        &self,
        _request: Request<v1::PatchRequest>,
    ) -> Result<Response<v1::PatchResponse>, Status> {
        Ok(Response::new(v1::PatchResponse {
            version: Some(v1::DocumentVersion {
                epoch: 1,
                position: 8,
            }),
            document: None,
            ..Default::default()
        }))
    }

    async fn delete(
        &self,
        _request: Request<v1::DeleteRequest>,
    ) -> Result<Response<v1::DeleteResponse>, Status> {
        Ok(Response::new(v1::DeleteResponse {
            deleted: true,
            version: Some(v1::DocumentVersion {
                epoch: 1,
                position: 9,
            }),
            previous: None,
            ..Default::default()
        }))
    }

    async fn batch(
        &self,
        _request: Request<v1::BatchRequest>,
    ) -> Result<Response<v1::BatchResponse>, Status> {
        Ok(Response::new(v1::BatchResponse {
            version: Some(v1::DocumentVersion {
                epoch: 1,
                position: 10,
            }),
            ..Default::default()
        }))
    }

    async fn scan(
        &self,
        _request: Request<v1::ScanRequest>,
    ) -> Result<Response<v1::ScanResponse>, Status> {
        Ok(Response::new(v1::ScanResponse::default()))
    }

    async fn explain(
        &self,
        _request: Request<v1::ExplainRequest>,
    ) -> Result<Response<v1::ExplainResponse>, Status> {
        Ok(Response::new(v1::ExplainResponse::default()))
    }

    async fn snapshot(
        &self,
        _request: Request<v1::SnapshotRequest>,
    ) -> Result<Response<Self::SnapshotStream>, Status> {
        let batch = v1::SnapshotBatch {
            done: true,
            ..v1::SnapshotBatch::default()
        };
        Ok(Response::new(Box::pin(tokio_stream::iter(vec![Ok(batch)]))))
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

#[tonic::async_trait]
impl StrataFeed for MockClientServices {
    type SubscribeStream = Pin<Box<dyn Stream<Item = Result<v1::SubscribeItem, Status>> + Send>>;
    type WatchStream = Pin<Box<dyn Stream<Item = Result<v1::WatchItem, Status>> + Send>>;

    async fn watch(
        &self,
        _: Request<v1::WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        Ok(Response::new(Box::pin(tokio_stream::iter(Vec::new()))))
    }

    async fn subscribe(
        &self,
        request: Request<v1::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let req = request.into_inner();
        validate_subscribe_request(&req).map_err(|e| Status::invalid_argument(e.to_string()))?;
        let item = v1::SubscribeItem {
            item: Some(v1::subscribe_item::Item::Sealed(v1::PartitionSealed {
                partition_id: req.partition_id,
                split_at_position: 42,
                child_partition_ids: vec!["p0-l".to_owned(), "p0-r".to_owned()],
            })),
        };
        Ok(Response::new(Box::pin(tokio_stream::iter(vec![Ok(item)]))))
    }

    async fn checkpoint(
        &self,
        request: Request<v1::CheckpointRequest>,
    ) -> Result<Response<v1::CheckpointResponse>, Status> {
        Ok(Response::new(v1::CheckpointResponse {
            updated_count: request.into_inner().cursors.len() as u64,
        }))
    }

    async fn get_checkpoints(
        &self,
        _request: Request<v1::GetCheckpointsRequest>,
    ) -> Result<Response<v1::GetCheckpointsResponse>, Status> {
        Ok(Response::new(v1::GetCheckpointsResponse::default()))
    }
}

#[tonic::async_trait]
impl StrataAdmin for MockClientServices {
    async fn get_routing(
        &self,
        _request: Request<v1::GetRoutingRequest>,
    ) -> Result<Response<v1::GetRoutingResponse>, Status> {
        Ok(Response::new(v1::GetRoutingResponse {
            routing_version: 3,
            ..Default::default()
        }))
    }

    async fn create_keyspace(
        &self,
        request: Request<v1::CreateKeyspaceRequest>,
    ) -> Result<Response<v1::CreateKeyspaceResponse>, Status> {
        Ok(Response::new(v1::CreateKeyspaceResponse {
            spec: request.into_inner().spec,
            routing_version: 1,
            created: true,
        }))
    }

    async fn describe_keyspace(
        &self,
        _request: Request<v1::DescribeKeyspaceRequest>,
    ) -> Result<Response<v1::DescribeKeyspaceResponse>, Status> {
        Ok(Response::new(v1::DescribeKeyspaceResponse {
            routing_version: 1,
            ..Default::default()
        }))
    }

    async fn list_keyspaces(
        &self,
        _request: Request<v1::ListKeyspacesRequest>,
    ) -> Result<Response<v1::ListKeyspacesResponse>, Status> {
        Ok(Response::new(v1::ListKeyspacesResponse::default()))
    }

    async fn apply_schema(
        &self,
        request: Request<v1::ApplySchemaRequest>,
    ) -> Result<Response<v1::ApplySchemaResponse>, Status> {
        Ok(Response::new(v1::ApplySchemaResponse {
            applied: !request.into_inner().dry_run,
            ..Default::default()
        }))
    }

    async fn drop_keyspace(
        &self,
        _request: Request<v1::DropKeyspaceRequest>,
    ) -> Result<Response<v1::DropKeyspaceResponse>, Status> {
        Ok(Response::new(v1::DropKeyspaceResponse {
            dropped: true,
            purge_after_ms: 1_000,
        }))
    }

    async fn undrop_keyspace(
        &self,
        _request: Request<v1::UndropKeyspaceRequest>,
    ) -> Result<Response<v1::UndropKeyspaceResponse>, Status> {
        Ok(Response::new(v1::UndropKeyspaceResponse { restored: true }))
    }

    async fn get_index_advice(
        &self,
        _request: Request<v1::GetIndexAdviceRequest>,
    ) -> Result<Response<v1::GetIndexAdviceResponse>, Status> {
        Ok(Response::new(v1::GetIndexAdviceResponse::default()))
    }

    async fn split_partition(
        &self,
        _request: Request<v1::SplitPartitionRequest>,
    ) -> Result<Response<v1::SplitPartitionResponse>, Status> {
        Ok(Response::new(v1::SplitPartitionResponse::default()))
    }

    async fn ensure_consumer(
        &self,
        _request: Request<v1::EnsureConsumerRequest>,
    ) -> Result<Response<v1::EnsureConsumerResponse>, Status> {
        Ok(Response::new(v1::EnsureConsumerResponse::default()))
    }

    async fn list_consumers(
        &self,
        _request: Request<v1::ListConsumersRequest>,
    ) -> Result<Response<v1::ListConsumersResponse>, Status> {
        Ok(Response::new(v1::ListConsumersResponse::default()))
    }

    async fn drop_consumer(
        &self,
        _request: Request<v1::DropConsumerRequest>,
    ) -> Result<Response<v1::DropConsumerResponse>, Status> {
        Ok(Response::new(v1::DropConsumerResponse::default()))
    }

    async fn drain_node(
        &self,
        _request: Request<v1::DrainNodeRequest>,
    ) -> Result<Response<v1::DrainNodeResponse>, Status> {
        Ok(Response::new(v1::DrainNodeResponse::default()))
    }

    async fn scrub(
        &self,
        _request: Request<v1::ScrubRequest>,
    ) -> Result<Response<v1::ScrubResponse>, Status> {
        Ok(Response::new(v1::ScrubResponse::default()))
    }

    async fn restore_to_point(
        &self,
        _request: Request<v1::RestoreToPointRequest>,
    ) -> Result<Response<v1::RestoreToPointResponse>, Status> {
        Ok(Response::new(v1::RestoreToPointResponse::default()))
    }

    async fn restore_cluster(
        &self,
        _request: Request<v1::RestoreClusterRequest>,
    ) -> Result<Response<v1::RestoreClusterResponse>, Status> {
        Ok(Response::new(v1::RestoreClusterResponse::default()))
    }

    async fn unsafe_recover(
        &self,
        _request: Request<v1::UnsafeRecoverRequest>,
    ) -> Result<Response<v1::UnsafeRecoverResponse>, Status> {
        Ok(Response::new(v1::UnsafeRecoverResponse::default()))
    }

    async fn health(
        &self,
        _request: Request<v1::HealthRequest>,
    ) -> Result<Response<v1::HealthResponse>, Status> {
        Ok(Response::new(v1::HealthResponse {
            node_id: "node-a".to_owned(),
            zone: "az-a".to_owned(),
            ready: true,
            version: "0.1.0".to_owned(),
        }))
    }
}

async fn spawn_test_server() -> (String, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let incoming = TcpListenerStream::new(listener);
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        Server::builder()
            .add_service(PeerReplicationServer::new(MockPeerService))
            .add_service(StrataDataServer::new(MockClientServices))
            .add_service(StrataFeedServer::new(MockClientServices))
            .add_service(StrataAdminServer::new(MockClientServices))
            .serve_with_incoming_shutdown(incoming, async {
                let _ = shutdown_rx.await;
            })
            .await
            .expect("serve");
    });
    (format!("http://{addr}"), shutdown_tx, handle)
}

#[tokio::test]
async fn loopback_grpc_exercises_peer_replication_unary_bidi_and_fetch_streams() {
    let (endpoint, shutdown_tx, server_task) = spawn_test_server().await;
    let mut peer = PeerReplicationClient::connect(endpoint)
        .await
        .expect("connect peer");

    let append_req = peer_v1::AppendRequest {
        partition_id: "p0".to_owned(),
        epoch: 2,
        prev: Some(peer_v1::LogPoint {
            position: 0,
            epoch: 0,
        }),
        entries: vec![peer_v1::LogEntry {
            position: 1,
            epoch: 2,
            payload: Bytes::from_static(b"\x02payload"),
            stle_frame: Bytes::new(),
        }],
        leader_commit: 0,
        catchup_target: None,
    };
    let append_resp = peer
        .append(append_req.clone())
        .await
        .expect("unary append")
        .into_inner();
    assert_eq!(
        append_resp.result,
        Some(peer_v1::append_response::Result::Accepted(
            peer_v1::AppendAccepted {
                promised_epoch: 2,
                durable_position: 1,
            }
        ))
    );

    let mut bidi_stream = peer
        .append_stream(tokio_stream::iter(vec![append_req]))
        .await
        .expect("bidi stream")
        .into_inner();
    let bidi_item = bidi_stream.next().await.expect("item").expect("ok");
    assert_eq!(bidi_item.result, append_resp.result);

    let mut fetch_stream = peer
        .fetch_log(peer_v1::FetchLogRequest {
            partition_id: "p0".to_owned(),
            min_epoch: 2,
            from_position: 1,
            max_entries: 16,
            mode: peer_v1::FetchMode::Committed as i32,
        })
        .await
        .expect("fetch_log")
        .into_inner();
    let chunk = fetch_stream.next().await.expect("chunk").expect("ok");
    assert!(chunk.reached_tip);
    assert_eq!(chunk.entries.len(), 1);

    let _ = shutdown_tx.send(());
    server_task.await.expect("server shutdown");
}

#[tokio::test]
async fn loopback_grpc_exercises_client_data_feed_and_admin_services() {
    let (endpoint, shutdown_tx, server_task) = spawn_test_server().await;

    let mut data = StrataDataClient::connect(endpoint.clone())
        .await
        .expect("connect data");
    let put_resp = data
        .put(v1::PutRequest {
            keyspace: Some(sample_keyspace()),
            key: Some(sample_tuple_key()),
            json: Bytes::from_static(br#"{"ok":true}"#),
            if_not_exists: true,
            idempotency_key: "req-1".to_owned(),
            ..v1::PutRequest::default()
        })
        .await
        .expect("put")
        .into_inner();
    assert_eq!(
        put_resp.version,
        Some(v1::DocumentVersion {
            epoch: 1,
            position: 7,
        })
    );

    let mut feed = StrataFeedClient::connect(endpoint.clone())
        .await
        .expect("connect feed");
    let mut sub_stream = feed
        .subscribe(v1::SubscribeRequest {
            keyspace: Some(sample_keyspace()),
            consumer_group: "cg-1".to_owned(),
            partition_id: "p0".to_owned(),
            start_from: Some(v1::subscribe_request::StartFrom::FromBeginning(true)),
            max_batch_size: 32,
        })
        .await
        .expect("subscribe")
        .into_inner();
    let sub_item = sub_stream.next().await.expect("sealed").expect("ok");
    assert!(matches!(
        sub_item.item,
        Some(v1::subscribe_item::Item::Sealed(v1::PartitionSealed {
            split_at_position: 42,
            ..
        }))
    ));

    let mut admin = StrataAdminClient::connect(endpoint)
        .await
        .expect("connect admin");
    let health = admin
        .health(v1::HealthRequest {})
        .await
        .expect("health")
        .into_inner();
    assert!(health.ready);
    assert_eq!(health.node_id, "node-a");

    let _ = shutdown_tx.send(());
    server_task.await.expect("server shutdown");
}
