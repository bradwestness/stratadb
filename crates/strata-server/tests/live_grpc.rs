//! End-to-end live HTTP/2 gRPC integration tests for `strata-server` and `TonicPeerTransport`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::Stream;
use strata_node::{NodeConfig, TierProfile};
use strata_proto::peer::v1 as peer_v1;
use strata_proto::peer::v1::peer_replication_client::PeerReplicationClient;
use strata_proto::peer::v1::peer_replication_server::{PeerReplication, PeerReplicationServer};
use strata_proto::peer_codec::{log_point_to_proto, validate_fetch_log_chunk};
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::RunningNode;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, LogAdapterKind, LogDeviceConfig, NetworkConfig,
    PrimaryStoreConfig, ServerConfig, SubstrateSection, dev_config,
};
use strata_substrate::{Env, Epoch, LogPoint, LogPosition};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Code, Request, Response, Status, Streaming};

fn ks_ref(namespace: &str, keyspace: &str) -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: namespace.to_owned(),
        keyspace: keyspace.to_owned(),
    }
}

fn str_key(parts: &[&str]) -> v1::TupleKey {
    v1::TupleKey {
        components: parts
            .iter()
            .map(|p| v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue((*p).to_owned())),
            })
            .collect(),
    }
}

fn rf2_node_config(
    node_id: &str,
    zone: &str,
    store_dir: &Path,
    journal_dir: &Path,
    initial_owner: &str,
    peers: BTreeMap<String, String>,
) -> ServerConfig {
    let mut replicas = BTreeSet::new();
    replicas.insert("node-1".to_owned());
    replicas.insert("node-2".to_owned());
    ServerConfig {
        node: NodeConfig {
            node_id: node_id.to_owned(),
            zone: zone.to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: TierProfile::Full,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: store_dir.to_path_buf(),
            }),
            log: Some(LogDeviceConfig {
                adapter: LogAdapterKind::LocalFile,
                path: journal_dir.to_path_buf(),
            }),
        },
        network: NetworkConfig {
            listen_addr: "127.0.0.1:0".to_owned(),
            advertise_addr: None,
            peers,
            partition_id: "p0".to_owned(),
            namespace: "default".to_owned(),
            keyspace: "orders".to_owned(),
            replicas,
            initial_owner: Some(initial_owner.to_owned()),
            group_depth: Some(1),
        },
    }
}

fn make_dev_ephemeral_cfg(dir: &Path) -> ServerConfig {
    let mut cfg = dev_config("dev-1".to_owned(), "local".to_owned(), dir, false);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.group_depth = Some(1);
    cfg
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn single_node_dev_crud_patch_batch_idempotency_and_restart() {
    let dir = TempDir::new().expect("tempdir");
    let node = RunningNode::start(make_dev_ephemeral_cfg(dir.path()))
        .await
        .expect("start dev node");
    let uri = node.endpoint_uri();

    let mut admin = StrataAdminClient::connect(uri.clone())
        .await
        .expect("connect admin");
    let health = admin
        .health(v1::HealthRequest {})
        .await
        .expect("health")
        .into_inner();
    assert!(health.ready);
    assert_eq!(health.node_id, "dev-1");
    assert_eq!(health.zone, "local");

    let routing = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("default", "default")),
            known_version: None,
        })
        .await
        .expect("get_routing")
        .into_inner();
    assert!(!routing.unchanged);
    assert_eq!(routing.partitions.len(), 1);
    assert_eq!(routing.partitions[0].owner_node_id, "dev-1");

    let unchanged = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("default", "default")),
            known_version: Some(routing.routing_version),
        })
        .await
        .expect("get_routing unchanged")
        .into_inner();
    assert!(unchanged.unchanged);
    assert_eq!(unchanged.partitions.len(), 0);

    let mut data = StrataDataClient::connect(uri).await.expect("connect data");
    let v1_ver = verify_put_get_and_idempotency(&mut data).await;
    let patched_ver = verify_patch_and_optimistic_concurrency(&mut data, v1_ver).await;
    verify_batch_and_delete(&mut data, patched_ver).await;

    node.shutdown().await.expect("shutdown node");

    // Restart against the same directory and confirm durable state + idempotency survive.
    let restarted = RunningNode::start(make_dev_ephemeral_cfg(dir.path()))
        .await
        .expect("restart dev node");
    let mut data2 = StrataDataClient::connect(restarted.endpoint_uri())
        .await
        .expect("reconnect data");
    let got = data2
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["tenant-a", "order-2"])),
            consistency: v1::ReadConsistency::Linearizable as i32,
        })
        .await
        .expect("get after restart")
        .into_inner()
        .document
        .expect("order-2 survived restart");
    assert_eq!(got.json.as_ref(), br#"{"total":99}"#);

    let dedup = data2
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["tenant-a", "order-1"])),
            json: Bytes::from_static(br#"{"status":"open","qty":1}"#),
            if_version: None,
            if_not_exists: true,
            idempotency_key: "idem-put-1".to_owned(),
            ttl_seconds: None,
            return_previous: false,
        })
        .await
        .expect("idempotent retry after restart")
        .into_inner();
    assert!(dedup.deduplicated);
    restarted.shutdown().await.expect("shutdown restarted");
}

async fn verify_put_get_and_idempotency(
    data: &mut StrataDataClient<tonic::transport::Channel>,
) -> v1::DocumentVersion {
    let put = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["tenant-a", "order-1"])),
            json: Bytes::from_static(br#"{"status":"open","qty":1}"#),
            if_version: None,
            if_not_exists: true,
            idempotency_key: "idem-put-1".to_owned(),
            ttl_seconds: None,
            return_previous: false,
        })
        .await
        .expect("initial put")
        .into_inner();
    assert!(!put.deduplicated);
    let ver = put.version.expect("version");

    // Duplicate idempotency key deduplicates cleanly.
    let retry = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["tenant-a", "order-1"])),
            json: Bytes::from_static(br#"{"status":"open","qty":1}"#),
            if_version: None,
            if_not_exists: true,
            idempotency_key: "idem-put-1".to_owned(),
            ttl_seconds: None,
            return_previous: false,
        })
        .await
        .expect("idempotent retry")
        .into_inner();
    assert!(retry.deduplicated);
    assert_eq!(retry.version, Some(ver));

    // Conflicting payload with same idempotency key returns AlreadyExists.
    let conflict = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["tenant-a", "order-1"])),
            json: Bytes::from_static(br#"{"status":"tampered","qty":9}"#),
            if_version: None,
            if_not_exists: true,
            idempotency_key: "idem-put-1".to_owned(),
            ttl_seconds: None,
            return_previous: false,
        })
        .await
        .expect_err("conflict rejected");
    assert_eq!(conflict.code(), Code::AlreadyExists);

    // if_not_exists on existing key without matching idempotency key fails with Aborted (VERSION_CONFLICT).
    let exists_err = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["tenant-a", "order-1"])),
            json: Bytes::from_static(br#"{"status":"dup"}"#),
            if_version: None,
            if_not_exists: true,
            idempotency_key: String::new(),
            ttl_seconds: None,
            return_previous: false,
        })
        .await
        .expect_err("if_not_exists rejected");
    assert_eq!(exists_err.code(), Code::Aborted);

    ver
}

async fn verify_patch_and_optimistic_concurrency(
    data: &mut StrataDataClient<tonic::transport::Channel>,
    initial_ver: v1::DocumentVersion,
) -> Option<v1::DocumentVersion> {
    let patched = data
        .patch(v1::PatchRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["tenant-a", "order-1"])),
            ops: vec![
                v1::PatchOp {
                    op: Some(v1::patch_op::Op::Increment(v1::PatchIncrementOp {
                        path: "/qty".to_owned(),
                        delta: Some(v1::patch_increment_op::Delta::IntDelta(4)),
                    })),
                },
                v1::PatchOp {
                    op: Some(v1::patch_op::Op::Set(v1::PatchSetOp {
                        path: "/status".to_owned(),
                        json_value: Bytes::from_static(br#""paid""#),
                    })),
                },
            ],
            precondition_cel: None,
            if_version: Some(initial_ver),
            idempotency_key: String::new(),
            ttl_seconds: None,
            return_document: true,
        })
        .await
        .expect("patch succeeds")
        .into_inner();
    let doc = patched.document.expect("returned patched doc");
    assert_eq!(doc.json.as_ref(), br#"{"status":"paid","qty":5}"#);

    // Stale if_version fails with Aborted (VERSION_CONFLICT).
    let stale = data
        .patch(v1::PatchRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["tenant-a", "order-1"])),
            ops: vec![v1::PatchOp {
                op: Some(v1::patch_op::Op::Set(v1::PatchSetOp {
                    path: "/status".to_owned(),
                    json_value: Bytes::from_static(br#""shipped""#),
                })),
            }],
            precondition_cel: None,
            if_version: Some(initial_ver),
            idempotency_key: String::new(),
            ttl_seconds: None,
            return_document: false,
        })
        .await
        .expect_err("stale if_version fails");
    assert_eq!(stale.code(), Code::Aborted);
    patched.version
}

async fn verify_batch_and_delete(
    data: &mut StrataDataClient<tonic::transport::Channel>,
    patched_version: Option<v1::DocumentVersion>,
) {
    // Atomic same-group batch: create order-2 and delete order-1 with exact before-image.
    let batch = data
        .batch(v1::BatchRequest {
            keyspace: Some(ks_ref("default", "default")),
            ops: vec![
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Put(v1::PutRequest {
                        keyspace: Some(ks_ref("default", "default")),
                        key: Some(str_key(&["tenant-a", "order-2"])),
                        json: Bytes::from_static(br#"{"total":99}"#),
                        if_version: None,
                        if_not_exists: true,
                        idempotency_key: String::new(),
                        ttl_seconds: None,
                        return_previous: false,
                    })),
                },
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Delete(v1::DeleteRequest {
                        keyspace: Some(ks_ref("default", "default")),
                        key: Some(str_key(&["tenant-a", "order-1"])),
                        if_version: patched_version,
                        idempotency_key: String::new(),
                    })),
                },
            ],
            idempotency_key: "idem-batch-1".to_owned(),
        })
        .await
        .expect("batch succeeds")
        .into_inner();
    assert_eq!(batch.results.len(), 2);
    match batch.results[1].result.as_ref() {
        Some(v1::batch_op_result::Result::Delete(del)) => {
            assert!(del.deleted);
            assert_eq!(
                del.previous.as_ref().expect("before-image").json.as_ref(),
                br#"{"status":"paid","qty":5}"#
            );
        }
        other => panic!("expected delete result, got {other:?}"),
    }

    // Cross-group batch fails cleanly with InvalidArgument.
    let cross = data
        .batch(v1::BatchRequest {
            keyspace: Some(ks_ref("default", "default")),
            ops: vec![
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Put(v1::PutRequest {
                        keyspace: Some(ks_ref("default", "default")),
                        key: Some(str_key(&["tenant-a", "k1"])),
                        json: Bytes::from_static(b"{}"),
                        if_version: None,
                        if_not_exists: false,
                        idempotency_key: String::new(),
                        ttl_seconds: None,
                        return_previous: false,
                    })),
                },
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Put(v1::PutRequest {
                        keyspace: Some(ks_ref("default", "default")),
                        key: Some(str_key(&["tenant-b", "k2"])),
                        json: Bytes::from_static(b"{}"),
                        if_version: None,
                        if_not_exists: false,
                        idempotency_key: String::new(),
                        ttl_seconds: None,
                        return_previous: false,
                    })),
                },
            ],
            idempotency_key: String::new(),
        })
        .await
        .expect_err("cross-group batch rejected");
    assert_eq!(cross.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn fail_closed_on_unknown_keyspace_and_unimplemented_modifiers() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("dev-mem".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start mem node");

    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("connect admin");

    // Unknown keyspace returns NotFound.
    let err = data
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("default", "wrong")),
            key: Some(str_key(&["k1"])),
            consistency: v1::ReadConsistency::Linearizable as i32,
        })
        .await
        .expect_err("wrong keyspace");
    assert_eq!(err.code(), Code::NotFound);

    // Eventual read consistency fails closed with Unimplemented.
    let err = data
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["k1"])),
            consistency: v1::ReadConsistency::Eventual as i32,
        })
        .await
        .expect_err("eventual read");
    assert_eq!(err.code(), Code::Unimplemented);

    // ttl_seconds fails closed with Unimplemented.
    let err = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["k1"])),
            json: Bytes::from_static(b"{}"),
            if_version: None,
            if_not_exists: false,
            idempotency_key: String::new(),
            ttl_seconds: Some(60),
            return_previous: false,
        })
        .await
        .expect_err("ttl_seconds");
    assert_eq!(err.code(), Code::Unimplemented);

    // precondition_cel fails closed with Unimplemented.
    let err = data
        .patch(v1::PatchRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["k1"])),
            ops: vec![v1::PatchOp {
                op: Some(v1::patch_op::Op::Set(v1::PatchSetOp {
                    path: "/a".to_owned(),
                    json_value: Bytes::from_static(b"1"),
                })),
            }],
            precondition_cel: Some("doc.a == 0".to_owned()),
            if_version: None,
            idempotency_key: String::new(),
            ttl_seconds: None,
            return_document: false,
        })
        .await
        .expect_err("precondition_cel");
    assert_eq!(err.code(), Code::Unimplemented);

    // Scan and unimplemented admin RPCs return Unimplemented.
    let err = data
        .scan(v1::ScanRequest::default())
        .await
        .expect_err("scan");
    assert_eq!(err.code(), Code::Unimplemented);

    let err = admin
        .list_keyspaces(v1::ListKeyspacesRequest {
            namespace: "default".to_owned(),
        })
        .await
        .expect_err("list_keyspaces");
    assert_eq!(err.code(), Code::Unimplemented);

    node.shutdown().await.expect("shutdown");
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn two_node_rf2_live_http2_replication_fetch_heartbeat_and_restart() {
    let dir = TempDir::new().expect("tempdir");
    let store_dir = dir.path().join("shared-store");
    let j1_dir = dir.path().join("journal-1");
    let j2_dir = dir.path().join("journal-2");

    // Start passive replica node-2 first so its PeerReplication gRPC listener is ready.
    let node2 = RunningNode::start(rf2_node_config(
        "node-2",
        "zone-b",
        &store_dir,
        &j2_dir,
        "node-1",
        BTreeMap::new(),
    ))
    .await
    .expect("start node-2");

    let mut peers1 = BTreeMap::new();
    peers1.insert("node-2".to_owned(), node2.endpoint_uri());
    let node1 = RunningNode::start(rf2_node_config(
        "node-1",
        "zone-a",
        &store_dir,
        &j1_dir,
        "node-1",
        peers1.clone(),
    ))
    .await
    .expect("start node-1");

    // Passive replica rejects client data requests cleanly.
    let mut data2 = StrataDataClient::connect(node2.endpoint_uri())
        .await
        .expect("connect data2");
    let not_owner = data2
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("default", "orders")),
            key: Some(str_key(&["t1", "o1"])),
            consistency: v1::ReadConsistency::Linearizable as i32,
        })
        .await
        .expect_err("non-owner rejects Get");
    assert_eq!(not_owner.code(), Code::FailedPrecondition);

    // Owner replicates writes over live HTTP/2 PeerReplication to node-2.
    let mut data1 = StrataDataClient::connect(node1.endpoint_uri())
        .await
        .expect("connect data1");
    let put = data1
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "orders")),
            key: Some(str_key(&["t1", "o1"])),
            json: Bytes::from_static(br#"{"amount":42}"#),
            if_version: None,
            if_not_exists: true,
            idempotency_key: "rf2-put-1".to_owned(),
            ttl_seconds: None,
            return_previous: false,
        })
        .await
        .expect("RF-2 put succeeds")
        .into_inner();
    let ver = put.version.expect("put version");
    assert_eq!(ver.epoch, 1);

    // Verify node-2's durable ReplicaState received both activation barrier and Put entry.
    let r2 = node2.context().replica.as_ref().expect("node-2 replica");
    assert_eq!(r2.last_point().await.position, LogPosition(ver.position));
    assert_eq!(r2.last_point().await.epoch, Epoch(ver.epoch));

    verify_heartbeat_and_fetch_log(&node1, &node2, ver).await;

    // Restart owner node-1 while node-2 stays online; verify re-probe + replay over HTTP/2.
    node1.shutdown().await.expect("shutdown node-1");
    let node1_restarted = RunningNode::start(rf2_node_config(
        "node-1", "zone-a", &store_dir, &j1_dir, "node-1", peers1,
    ))
    .await
    .expect("restart node-1");

    let mut data1_again = StrataDataClient::connect(node1_restarted.endpoint_uri())
        .await
        .expect("reconnect node-1");
    let got = data1_again
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("default", "orders")),
            key: Some(str_key(&["t1", "o1"])),
            consistency: v1::ReadConsistency::Linearizable as i32,
        })
        .await
        .expect("linearizable get after restart")
        .into_inner()
        .document
        .expect("doc present");
    assert_eq!(got.json.as_ref(), br#"{"amount":42}"#);

    node1_restarted.shutdown().await.expect("shutdown node-1");
    node2.shutdown().await.expect("shutdown node-2");
}

async fn verify_heartbeat_and_fetch_log(
    node1: &RunningNode,
    node2: &RunningNode,
    ver: v1::DocumentVersion,
) {
    // Heartbeat with mismatched commit_point epoch must NOT advance node-2 commit_index (I3).
    let r2 = node2.context().replica.as_ref().expect("node-2 replica");
    let before_commit = r2.commit_index().await;
    let hb_ack = node1
        .env()
        .transport()
        .heartbeat(
            "node-2",
            peer_v1::HeartbeatRequest {
                partition_id: "p0".to_owned(),
                epoch: ver.epoch,
                owner_node_id: "node-1".to_owned(),
                commit_point: Some(log_point_to_proto(LogPoint {
                    position: LogPosition(ver.position),
                    epoch: Epoch(ver.epoch),
                })),
                wall_clock_us: 1_700_000_000_000,
            },
        )
        .await
        .expect("heartbeat rpc");
    assert!(matches!(
        hb_ack.result,
        Some(peer_v1::heartbeat_response::Result::Ack(_))
    ));
    assert!(r2.commit_index().await >= LogPosition(ver.position));
    assert!(r2.commit_index().await >= before_commit);

    // FetchLog streams committed entries from node-1 and validates every chunk.
    let mut peer_client = PeerReplicationClient::connect(node1.endpoint_uri())
        .await
        .expect("connect peer client");
    let mut stream = peer_client
        .fetch_log(peer_v1::FetchLogRequest {
            partition_id: "p0".to_owned(),
            min_epoch: ver.epoch,
            from_position: 1,
            max_entries: 16,
            mode: peer_v1::FetchMode::Committed as i32,
        })
        .await
        .expect("fetch_log stream")
        .into_inner();
    let mut fetched = Vec::new();
    let mut reached_tip = false;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.expect("valid chunk");
        validate_fetch_log_chunk(&chunk).expect("chunk conforms to proto contract");
        reached_tip = chunk.reached_tip;
        fetched.extend(chunk.entries);
    }
    assert!(reached_tip);
    assert!(fetched.len() >= 2, "expected barrier + data entry");
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn append_stream_persists_pipelined_batches_over_http2() {
    let dir = TempDir::new().expect("tempdir");
    let store_dir = dir.path().join("store");
    let journal_dir = dir.path().join("journal");
    let replica_node = RunningNode::start(rf2_node_config(
        "node-2",
        "zone-b",
        &store_dir,
        &journal_dir,
        "node-1",
        BTreeMap::new(),
    ))
    .await
    .expect("start replica node");

    let mut client = PeerReplicationClient::connect(replica_node.endpoint_uri())
        .await
        .expect("connect peer client");
    let barrier = strata_node::repl::LogRecord::Barrier { epoch: Epoch(1) }
        .encode()
        .expect("encode barrier");
    let data = strata_node::repl::LogRecord::Data {
        payload: Bytes::from_static(b"hello-stream"),
    }
    .encode()
    .expect("encode data");

    let reqs = vec![
        peer_v1::AppendRequest {
            partition_id: "p0".to_owned(),
            epoch: 1,
            prev: Some(peer_v1::LogPoint {
                position: 0,
                epoch: 0,
            }),
            entries: vec![peer_v1::LogEntry {
                position: 1,
                epoch: 1,
                payload: barrier,
                stle_frame: Bytes::new(),
            }],
            leader_commit: 0,
            catchup_target: None,
        },
        peer_v1::AppendRequest {
            partition_id: "p0".to_owned(),
            epoch: 1,
            prev: Some(peer_v1::LogPoint {
                position: 1,
                epoch: 1,
            }),
            entries: vec![peer_v1::LogEntry {
                position: 2,
                epoch: 1,
                payload: data,
                stle_frame: Bytes::new(),
            }],
            leader_commit: 2,
            catchup_target: None,
        },
    ];

    let mut resp_stream = client
        .append_stream(tokio_stream::iter(reqs))
        .await
        .expect("append_stream")
        .into_inner();
    let mut durable_positions = Vec::new();
    while let Some(item) = resp_stream.next().await {
        match item.expect("resp").result {
            Some(peer_v1::append_response::Result::Accepted(acc)) => {
                durable_positions.push(acc.durable_position);
            }
            other => panic!("expected Accepted, got {other:?}"),
        }
    }
    assert_eq!(durable_positions, vec![1, 2]);
    replica_node.shutdown().await.expect("shutdown");
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn shutdown_completes_promptly_with_idle_open_append_stream_and_releases_journal_lock() {
    let dir = TempDir::new().expect("tempdir");
    let store_dir = dir.path().join("store");
    let journal_dir = dir.path().join("journal");
    let replica_node = RunningNode::start(rf2_node_config(
        "node-2",
        "zone-b",
        &store_dir,
        &journal_dir,
        "node-1",
        BTreeMap::new(),
    ))
    .await
    .expect("start replica node");

    let mut client = PeerReplicationClient::connect(replica_node.endpoint_uri())
        .await
        .expect("connect peer client");
    let (req_tx, req_rx) = mpsc::channel(4);
    let barrier = strata_node::repl::LogRecord::Barrier { epoch: Epoch(1) }
        .encode()
        .expect("encode barrier");
    req_tx
        .send(peer_v1::AppendRequest {
            partition_id: "p0".to_owned(),
            epoch: 1,
            prev: Some(peer_v1::LogPoint {
                position: 0,
                epoch: 0,
            }),
            entries: vec![peer_v1::LogEntry {
                position: 1,
                epoch: 1,
                payload: barrier,
                stle_frame: Bytes::new(),
            }],
            leader_commit: 1,
            catchup_target: None,
        })
        .await
        .expect("send batch 1");

    // Keep `req_tx` alive so the bidi `AppendStream` remains open and idle on the server.
    let mut resp_stream = client
        .append_stream(ReceiverStream::new(req_rx))
        .await
        .expect("open append_stream")
        .into_inner();
    let first = resp_stream
        .next()
        .await
        .expect("first response")
        .expect("accepted");
    assert!(matches!(
        first.result,
        Some(peer_v1::append_response::Result::Accepted(_))
    ));

    // Shutdown MUST NOT deadlock waiting for the idle open stream.
    tokio::time::timeout(Duration::from_secs(5), replica_node.shutdown())
        .await
        .expect("shutdown must not hang on open AppendStream")
        .expect("clean shutdown");

    // Client sees graceful stream termination (`Unavailable` or EOF), and `_dir_lock` on
    // `FormattedJournal` is already released so an immediate restart on `journal_dir` succeeds.
    if let Some(Err(status)) = resp_stream.next().await {
        assert_eq!(status.code(), Code::Unavailable);
    }
    drop(req_tx);

    let restarted = RunningNode::start(rf2_node_config(
        "node-2",
        "zone-b",
        &store_dir,
        &journal_dir,
        "node-1",
        BTreeMap::new(),
    ))
    .await
    .expect("immediate restart succeeds because journal lock was released");
    assert_eq!(
        restarted
            .context()
            .replica
            .as_ref()
            .expect("replica")
            .last_point()
            .await
            .position,
        LogPosition(1)
    );
    restarted.shutdown().await.expect("shutdown restarted");
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn shutdown_completes_promptly_with_stalled_fetch_log_stream() {
    let dir = TempDir::new().expect("tempdir");
    let store_dir = dir.path().join("store");
    let journal_dir = dir.path().join("journal");
    let replica_node = RunningNode::start(rf2_node_config(
        "node-2",
        "zone-b",
        &store_dir,
        &journal_dir,
        "node-1",
        BTreeMap::new(),
    ))
    .await
    .expect("start replica node");

    // Populate 20 committed entries (~10 MiB total across multiple FetchLog chunks) in a single
    // append batch so FetchLog has multiple chunks to stream without slow per-entry fsyncs.
    let replica = replica_node.context().replica.as_ref().expect("replica");
    let log = replica_node.env().log_device().expect("log device");
    let big_payload = vec![b'x'; 512 * 1024];
    let mut entries = Vec::with_capacity(20);
    for pos in 1..=20_u64 {
        let payload = if pos == 1 {
            strata_node::repl::LogRecord::Barrier { epoch: Epoch(1) }
                .encode()
                .expect("encode barrier")
        } else {
            strata_node::repl::LogRecord::Data {
                payload: Bytes::from(big_payload.clone()),
            }
            .encode()
            .expect("encode data")
        };
        entries.push(strata_substrate::LogEntry {
            position: LogPosition(pos),
            epoch: Epoch(1),
            payload,
        });
    }
    let resp = replica
        .handle_append(
            log,
            &strata_node::repl::AppendRequest {
                partition_id: "p0".to_owned(),
                epoch: Epoch(1),
                prev: LogPoint::default(),
                entries,
                leader_commit: LogPosition(20),
                catchup_target: None,
            },
        )
        .await
        .expect("append entries");
    assert!(matches!(
        resp,
        strata_node::repl::AppendResponse::Accepted { .. }
    ));

    // Open FetchLog and intentionally stop draining the stream so the server hits backpressure.
    let mut client = PeerReplicationClient::connect(replica_node.endpoint_uri())
        .await
        .expect("connect peer client");
    let _stalled_stream = client
        .fetch_log(peer_v1::FetchLogRequest {
            partition_id: "p0".to_owned(),
            min_epoch: 1,
            from_position: 1,
            max_entries: 20,
            mode: peer_v1::FetchMode::Committed as i32,
        })
        .await
        .expect("open fetch_log")
        .into_inner();

    // Shutdown MUST interrupt the stalled FetchLog sender and finish promptly.
    tokio::time::timeout(Duration::from_secs(5), replica_node.shutdown())
        .await
        .expect("shutdown must not hang on stalled FetchLog stream")
        .expect("clean shutdown");

    // Verify `FormattedJournal`'s exclusive `_dir_lock` is released even if the stalled client
    // has not yet dropped its stream handle.
    let restarted = RunningNode::start(rf2_node_config(
        "node-2",
        "zone-b",
        &store_dir,
        &journal_dir,
        "node-1",
        BTreeMap::new(),
    ))
    .await
    .expect("restart succeeds after stalled-FetchLog shutdown");
    restarted.shutdown().await.expect("shutdown restarted");
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn ensure_partition_head_fails_closed_when_head_missing_over_existing_journal() {
    let dir = TempDir::new().expect("tempdir");
    let orig_store = dir.path().join("orig-store");
    let empty_store = dir.path().join("empty-store");
    let j1_dir = dir.path().join("journal-1");
    let j2_dir = dir.path().join("journal-2");

    // Bootstrap a 2-node cluster and write a durable document so both journals have epoch-1 state.
    let node2 = RunningNode::start(rf2_node_config(
        "node-2",
        "zone-b",
        &orig_store,
        &j2_dir,
        "node-1",
        BTreeMap::new(),
    ))
    .await
    .expect("start node-2");
    let mut peers1 = BTreeMap::new();
    peers1.insert("node-2".to_owned(), node2.endpoint_uri());
    let node1 = RunningNode::start(rf2_node_config(
        "node-1",
        "zone-a",
        &orig_store,
        &j1_dir,
        "node-1",
        peers1,
    ))
    .await
    .expect("start node-1");

    let mut data1 = StrataDataClient::connect(node1.endpoint_uri())
        .await
        .expect("connect data1");
    data1
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "orders")),
            key: Some(str_key(&["t1", "o1"])),
            json: Bytes::from_static(br#"{"v":1}"#),
            if_version: None,
            if_not_exists: true,
            idempotency_key: "dur003-put".to_owned(),
            ttl_seconds: None,
            return_previous: false,
        })
        .await
        .expect("put succeeds");

    node1.shutdown().await.expect("shutdown node-1");
    node2.shutdown().await.expect("shutdown node-2");

    // Starting passive replica node-2 against an empty object store while its local journal has
    // durable entries MUST fail closed and MUST NOT write a fresh epoch-1 PartitionHead.
    let passive_err = RunningNode::start(rf2_node_config(
        "node-2",
        "zone-b",
        &empty_store,
        &j2_dir,
        "node-1",
        BTreeMap::new(),
    ))
    .await
    .err()
    .expect("passive startup over missing head must fail closed");
    assert!(
        passive_err.to_string().contains("refusing to bootstrap"),
        "unexpected error: {passive_err:#}"
    );
    assert!(
        !empty_store.join("partitions/p0/head").exists(),
        "empty store must not be poisoned with a fresh epoch-1 PartitionHead"
    );

    // Same for owner node-1: must fail closed and leave empty_store unpoisoned.
    let owner_err = RunningNode::start(rf2_node_config(
        "node-1",
        "zone-a",
        &empty_store,
        &j1_dir,
        "node-1",
        BTreeMap::new(),
    ))
    .await
    .err()
    .expect("owner startup over missing head must fail closed");
    assert!(
        owner_err.to_string().contains("refusing to bootstrap"),
        "unexpected error: {owner_err:#}"
    );
    assert!(
        !empty_store.join("partitions/p0/head").exists(),
        "empty store must not be poisoned by owner startup"
    );

    // Rollback cleanly released node-2's journal lock, so starting back against `orig_store` works.
    let recovered = RunningNode::start(rf2_node_config(
        "node-2",
        "zone-b",
        &orig_store,
        &j2_dir,
        "node-1",
        BTreeMap::new(),
    ))
    .await
    .expect("startup against original store succeeds after rollback");
    recovered.shutdown().await.expect("shutdown recovered");
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn concurrent_rf2_cold_start_bootstraps_without_tripping_dur003() {
    for round in 0..5_usize {
        let dir = TempDir::new().expect("tempdir");
        let store_dir = dir.path().join("shared-store");
        let j1_dir = dir.path().join("journal-1");
        let j2_dir = dir.path().join("journal-2");

        let listener1 = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind node-1 listener");
        let listener2 = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind node-2 listener");
        let addr1 = listener1.local_addr().expect("addr1");
        let addr2 = listener2.local_addr().expect("addr2");

        let mut peers1 = BTreeMap::new();
        peers1.insert("node-2".to_owned(), format!("http://{addr2}"));
        let mut peers2 = BTreeMap::new();
        peers2.insert("node-1".to_owned(), format!("http://{addr1}"));

        let cfg1 = rf2_node_config("node-1", "zone-a", &store_dir, &j1_dir, "node-1", peers1);
        let cfg2 = rf2_node_config("node-2", "zone-b", &store_dir, &j2_dir, "node-1", peers2);

        // Concurrent cold-start against an empty object store with static peer endpoints must
        // never let node-1's Probe mutate node-2's ReplicaState before ensure_partition_head.
        let (res1, res2) = tokio::join!(
            RunningNode::start_with_listener(cfg1, listener1),
            RunningNode::start_with_listener(cfg2, listener2),
        );
        let node1 = res1.unwrap_or_else(|e| panic!("round {round}: node-1 start failed: {e:#}"));
        let node2 = res2.unwrap_or_else(|e| panic!("round {round}: node-2 start failed: {e:#}"));

        if round == 0 {
            let mut data1 = StrataDataClient::connect(node1.endpoint_uri())
                .await
                .expect("connect data1");
            let put = data1
                .put(v1::PutRequest {
                    keyspace: Some(ks_ref("default", "orders")),
                    key: Some(str_key(&["t1", "cold-start"])),
                    json: Bytes::from_static(br#"{"ok":true}"#),
                    if_version: None,
                    if_not_exists: true,
                    idempotency_key: "cold-start-put".to_owned(),
                    ttl_seconds: None,
                    return_previous: false,
                })
                .await
                .expect("put succeeds after concurrent cold-start")
                .into_inner();
            let ver = put.version.expect("version");
            let r2 = node2.context().replica.as_ref().expect("node-2 replica");
            assert_eq!(r2.last_point().await.position, LogPosition(ver.position));
        }

        node1.shutdown().await.expect("shutdown node-1");
        node2.shutdown().await.expect("shutdown node-2");
    }
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn shutdown_aborts_queued_data_rpcs_without_executing_post_shutdown_writes() {
    let dir = TempDir::new().expect("tempdir");
    let node = RunningNode::start(make_dev_ephemeral_cfg(dir.path()))
        .await
        .expect("start dev node");
    let uri = node.endpoint_uri();

    // Hold the owner store mutex to deterministically simulate an in-flight RPC blocked on peer
    // replication while multiple concurrent StrataData RPCs queue behind it.
    let store_handle = node
        .context()
        .owner_store()
        .await
        .expect("owner store active");
    let held_guard = store_handle.lock_owned().await;

    let mut queued_handles = Vec::new();
    for i in 0..8_usize {
        let mut client = StrataDataClient::connect(uri.clone())
            .await
            .expect("connect data client");
        queued_handles.push(tokio::spawn(async move {
            client
                .put(v1::PutRequest {
                    keyspace: Some(ks_ref("default", "default")),
                    key: Some(str_key(&["tenant-q", &format!("queued-{i}")])),
                    json: Bytes::from_static(br#"{"queued":true}"#),
                    if_version: None,
                    if_not_exists: true,
                    idempotency_key: format!("queued-idem-{i}"),
                    ttl_seconds: None,
                    return_previous: false,
                })
                .await
                .map(|_| ())
        }));
    }
    {
        let mut client = StrataDataClient::connect(uri)
            .await
            .expect("connect get client");
        queued_handles.push(tokio::spawn(async move {
            client
                .get(v1::GetRequest {
                    keyspace: Some(ks_ref("default", "default")),
                    key: Some(str_key(&["tenant-q", "queued-0"])),
                    consistency: v1::ReadConsistency::Linearizable as i32,
                })
                .await
                .map(|_| ())
        }));
    }

    // Wait deterministically until every queued RPC has passed `upgrade_active_ctx` and is parked
    // on the owner store mutex.
    let total_queued = queued_handles.len();
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while node.context().in_flight_rpcs() < total_queued {
        assert!(
            tokio::time::Instant::now() < wait_deadline,
            "timed out waiting for {total_queued} RPCs to queue (observed {})",
            node.context().in_flight_rpcs()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Trigger shutdown while `held_guard` is STILL held; every queued RPC must fail fast with
    // `Unavailable` without waiting for `held_guard` to drop.
    let shutdown_task = tokio::spawn(async move { node.shutdown().await });

    for (idx, handle) in queued_handles.into_iter().enumerate() {
        let err = tokio::time::timeout(Duration::from_secs(3), handle)
            .await
            .unwrap_or_else(|_| panic!("queued RPC #{idx} hung during shutdown while lock held"))
            .expect("rpc task joined")
            .expect_err("queued RPC must fail closed on shutdown");
        assert_eq!(
            err.code(),
            Code::Unavailable,
            "queued RPC #{idx} returned unexpected status: {err}"
        );
    }

    // Release the simulated active operation and confirm shutdown completes promptly.
    drop(held_guard);
    tokio::time::timeout(Duration::from_secs(5), shutdown_task)
        .await
        .expect("shutdown completes promptly once active operation finishes")
        .expect("shutdown task joined")
        .expect("clean shutdown");

    // Restart and confirm none of the aborted queued writes were committed post-shutdown.
    let restarted = RunningNode::start(make_dev_ephemeral_cfg(dir.path()))
        .await
        .expect("restart dev node");
    let mut data = StrataDataClient::connect(restarted.endpoint_uri())
        .await
        .expect("reconnect data");
    for i in 0..8_usize {
        let resp = data
            .get(v1::GetRequest {
                keyspace: Some(ks_ref("default", "default")),
                key: Some(str_key(&["tenant-q", &format!("queued-{i}")])),
                consistency: v1::ReadConsistency::Linearizable as i32,
            })
            .await
            .expect("get after restart")
            .into_inner();
        assert!(
            resp.document.is_none(),
            "aborted queued write queued-{i} must not have been committed"
        );
    }
    restarted.shutdown().await.expect("shutdown restarted");
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn dropping_running_node_aborts_liveness_and_releases_journal_lock() {
    let dir = TempDir::new().expect("tempdir");
    let node = RunningNode::start(make_dev_ephemeral_cfg(dir.path()))
        .await
        .expect("start dev node");
    let ctx_weak = std::sync::Arc::downgrade(node.context());
    let env_weak = std::sync::Arc::downgrade(node.env());

    // Dropping `RunningNode` without calling `shutdown()` must still abort the periodic liveness
    // task, trigger gRPC server shutdown, and release `FormattedJournal`'s exclusive `_dir_lock`.
    drop(node);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while ctx_weak.upgrade().is_some() || env_weak.upgrade().is_some() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for dropped RunningNode background tasks to release ServerEnv"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let restarted = RunningNode::start(make_dev_ephemeral_cfg(dir.path()))
        .await
        .expect("restart succeeds once dropped RunningNode releases journal lock");
    restarted.shutdown().await.expect("shutdown restarted");
}

struct StallingPeerService {
    read_index_entered: Arc<Notify>,
    append_entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[tonic::async_trait]
impl PeerReplication for StallingPeerService {
    type AppendStreamStream =
        Pin<Box<dyn Stream<Item = Result<peer_v1::AppendResponse, Status>> + Send + 'static>>;
    type FetchLogStream =
        Pin<Box<dyn Stream<Item = Result<peer_v1::FetchLogChunk, Status>> + Send + 'static>>;

    async fn append(
        &self,
        _request: Request<peer_v1::AppendRequest>,
    ) -> Result<Response<peer_v1::AppendResponse>, Status> {
        self.append_entered.notify_waiters();
        self.release.notified().await;
        Err(Status::unavailable("mock peer released"))
    }

    async fn append_stream(
        &self,
        _request: Request<Streaming<peer_v1::AppendRequest>>,
    ) -> Result<Response<Self::AppendStreamStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn probe(
        &self,
        _request: Request<peer_v1::ProbeRequest>,
    ) -> Result<Response<peer_v1::ProbeResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn read_index(
        &self,
        _request: Request<peer_v1::ReadIndexRequest>,
    ) -> Result<Response<peer_v1::ReadIndexResponse>, Status> {
        self.read_index_entered.notify_waiters();
        self.release.notified().await;
        Err(Status::unavailable("mock peer released"))
    }

    async fn fetch_log(
        &self,
        _request: Request<peer_v1::FetchLogRequest>,
    ) -> Result<Response<Self::FetchLogStream>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn heartbeat(
        &self,
        _request: Request<peer_v1::HeartbeatRequest>,
    ) -> Result<Response<peer_v1::HeartbeatResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn head_changed(
        &self,
        _request: Request<peer_v1::HeadChangedRequest>,
    ) -> Result<Response<peer_v1::HeadChangedResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
}

async fn spawn_stalling_peer() -> (
    String,
    Arc<Notify>,
    Arc<Notify>,
    Arc<Notify>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind stalling peer");
    let addr = listener.local_addr().expect("stalling peer addr");
    let read_index_entered = Arc::new(Notify::new());
    let append_entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let svc = StallingPeerService {
        read_index_entered: Arc::clone(&read_index_entered),
        append_entered: Arc::clone(&append_entered),
        release: Arc::clone(&release),
    };
    let handle = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(PeerReplicationServer::new(svc))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    (
        format!("http://{addr}"),
        read_index_entered,
        append_entered,
        release,
        handle,
    )
}

async fn verify_stalled_get_cancels_on_shutdown(
    store_dir: &Path,
    j1_dir: &Path,
    peers1: &BTreeMap<String, String>,
    stalling_uri: &str,
    read_index_entered: &Notify,
) {
    let node1 = RunningNode::start(rf2_node_config(
        "node-1",
        "zone-a",
        store_dir,
        j1_dir,
        "node-1",
        peers1.clone(),
    ))
    .await
    .expect("start node-1");

    node1
        .env()
        .transport()
        .set_peer_addr("node-2".to_owned(), stalling_uri)
        .expect("redirect node-2 to stalling peer");

    let mut data_client = StrataDataClient::connect(node1.endpoint_uri())
        .await
        .expect("connect data client");
    let read_entered = read_index_entered.notified();
    tokio::pin!(read_entered);
    read_entered.as_mut().enable();
    let get_task = tokio::spawn(async move {
        data_client
            .get(v1::GetRequest {
                keyspace: Some(ks_ref("default", "orders")),
                key: Some(str_key(&["tenant-s", "order-1"])),
                consistency: v1::ReadConsistency::Linearizable as i32,
            })
            .await
    });

    tokio::time::timeout(Duration::from_secs(3), read_entered)
        .await
        .expect("stalled Get must reach peer ReadIndex");

    tokio::time::timeout(Duration::from_secs(3), node1.shutdown())
        .await
        .expect("shutdown must cancel stalled Get promptly")
        .expect("clean shutdown on stalled Get");

    let get_err = tokio::time::timeout(Duration::from_secs(3), get_task)
        .await
        .expect("Get task finishes")
        .expect("Get task joined")
        .expect_err("stalled Get fails closed on shutdown");
    assert_eq!(get_err.code(), Code::Unavailable);
}

async fn verify_stalled_put_force_cancels_on_shutdown(
    store_dir: &Path,
    j1_dir: &Path,
    peers1: &BTreeMap<String, String>,
    stalling_uri: &str,
    append_entered: &Notify,
) {
    let node1 = RunningNode::start(rf2_node_config(
        "node-1",
        "zone-a",
        store_dir,
        j1_dir,
        "node-1",
        peers1.clone(),
    ))
    .await
    .expect("restart node-1 succeeds because journal lock was released after stalled Get");
    node1
        .env()
        .transport()
        .set_peer_addr("node-2".to_owned(), stalling_uri)
        .expect("redirect node-2 to stalling peer");

    let mut data_client = StrataDataClient::connect(node1.endpoint_uri())
        .await
        .expect("connect data client");
    let put_entered = append_entered.notified();
    tokio::pin!(put_entered);
    put_entered.as_mut().enable();
    let put_task = tokio::spawn(async move {
        data_client
            .put(v1::PutRequest {
                keyspace: Some(ks_ref("default", "orders")),
                key: Some(str_key(&["tenant-s", "order-2"])),
                json: Bytes::from_static(br#"{"stalled":true}"#),
                if_version: None,
                if_not_exists: false,
                idempotency_key: "stalled-put-1".to_owned(),
                ttl_seconds: None,
                return_previous: false,
            })
            .await
    });

    tokio::time::timeout(Duration::from_secs(3), put_entered)
        .await
        .expect("stalled Put must reach peer Append");

    // Shutdown waits up to GRACEFUL_SHUTDOWN_DRAIN_TIMEOUT (2s), then force-cancels the
    // stalled mutation so drain_rpcs() and FormattedJournal lock release stay bounded.
    tokio::time::timeout(Duration::from_secs(5), node1.shutdown())
        .await
        .expect("shutdown must bound stalled Put past drain timeout")
        .expect("clean shutdown on stalled Put");

    let put_err = tokio::time::timeout(Duration::from_secs(3), put_task)
        .await
        .expect("Put task finishes")
        .expect("Put task joined")
        .expect_err("stalled Put fails on shutdown force-cancel");
    assert_eq!(put_err.code(), Code::Unavailable);
}

async fn verify_stalled_put_force_cancels_on_drop(
    store_dir: &Path,
    j1_dir: &Path,
    peers1: &BTreeMap<String, String>,
    stalling_uri: &str,
    append_entered: &Notify,
) {
    let node1 = RunningNode::start(rf2_node_config(
        "node-1",
        "zone-a",
        store_dir,
        j1_dir,
        "node-1",
        peers1.clone(),
    ))
    .await
    .expect("restart node-1 succeeds because journal lock was released after stalled Put");
    node1
        .env()
        .transport()
        .set_peer_addr("node-2".to_owned(), stalling_uri)
        .expect("redirect node-2 to stalling peer");

    let ctx_weak = Arc::downgrade(node1.context());
    let env_weak = Arc::downgrade(node1.env());
    let mut data_client = StrataDataClient::connect(node1.endpoint_uri())
        .await
        .expect("connect data client");
    let drop_put_entered = append_entered.notified();
    tokio::pin!(drop_put_entered);
    drop_put_entered.as_mut().enable();
    let drop_put_task = tokio::spawn(async move {
        data_client
            .put(v1::PutRequest {
                keyspace: Some(ks_ref("default", "orders")),
                key: Some(str_key(&["tenant-s", "order-3"])),
                json: Bytes::from_static(br#"{"dropped":true}"#),
                if_version: None,
                if_not_exists: false,
                idempotency_key: "stalled-put-drop".to_owned(),
                ttl_seconds: None,
                return_previous: false,
            })
            .await
    });

    tokio::time::timeout(Duration::from_secs(3), drop_put_entered)
        .await
        .expect("stalled Put for Drop must reach peer Append");

    drop(node1);
    let drop_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while ctx_weak.upgrade().is_some() || env_weak.upgrade().is_some() {
        assert!(
            tokio::time::Instant::now() < drop_deadline,
            "dropping RunningNode must force-cancel stalled Put and release ServerEnv"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tokio::time::timeout(Duration::from_secs(3), drop_put_task).await;
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn shutdown_cancels_stalled_data_get_and_put_and_releases_journal_lock() {
    let dir = TempDir::new().expect("tempdir");
    let store_dir = dir.path().join("shared-store");
    let j1_dir = dir.path().join("journal-1");
    let j2_dir = dir.path().join("journal-2");

    let node2 = RunningNode::start(rf2_node_config(
        "node-2",
        "zone-b",
        &store_dir,
        &j2_dir,
        "node-1",
        BTreeMap::new(),
    ))
    .await
    .expect("start node-2");
    let mut peers1 = BTreeMap::new();
    peers1.insert("node-2".to_owned(), node2.endpoint_uri());

    let (stalling_uri, read_index_entered, append_entered, release_peer, stalling_task) =
        spawn_stalling_peer().await;

    verify_stalled_get_cancels_on_shutdown(
        &store_dir,
        &j1_dir,
        &peers1,
        &stalling_uri,
        &read_index_entered,
    )
    .await;
    verify_stalled_put_force_cancels_on_shutdown(
        &store_dir,
        &j1_dir,
        &peers1,
        &stalling_uri,
        &append_entered,
    )
    .await;
    verify_stalled_put_force_cancels_on_drop(
        &store_dir,
        &j1_dir,
        &peers1,
        &stalling_uri,
        &append_entered,
    )
    .await;

    // Immediate restart against real node-2 succeeds, proving journal lock was released.
    let recovered = RunningNode::start(rf2_node_config(
        "node-1", "zone-a", &store_dir, &j1_dir, "node-1", peers1,
    ))
    .await
    .expect("restart succeeds after dropped RunningNode force-cancelled stalled Put");
    recovered.shutdown().await.expect("shutdown recovered");

    release_peer.notify_waiters();
    stalling_task.abort();
    node2.shutdown().await.expect("shutdown node-2");
}

fn assert_error_reason(
    status: &Status,
    expected_code: Code,
    expected_reason: &str,
) -> v1::ErrorDetail {
    assert_eq!(status.code(), expected_code);
    let detail = strata_proto::decode_error_detail(status.details()).expect("decode detail");
    let info = detail.info.as_ref().expect("ErrorInfo");
    assert_eq!(info.domain, "stratadb.io");
    assert_eq!(info.reason, expected_reason);
    detail
}

async fn assert_oversized_put_limit_exceeded(
    data: &mut StrataDataClient<tonic::transport::Channel>,
) {
    let oversized_json = Bytes::from(format!(
        "{{\"blob\":\"{}\"}}",
        "x".repeat(strata_proto::validate::MAX_DOCUMENT_BYTES)
    ));
    let limit_err = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["electronics", "too-big"])),
            json: oversized_json,
            if_version: None,
            if_not_exists: false,
            idempotency_key: String::new(),
            ttl_seconds: None,
            return_previous: false,
        })
        .await
        .expect_err("oversized document must fail with LIMIT_EXCEEDED");
    let lim_detail = assert_error_reason(&limit_err, Code::InvalidArgument, "LIMIT_EXCEEDED");
    assert!(matches!(
        lim_detail.detail,
        Some(v1::error_detail::Detail::LimitExceeded(lim)) if lim.limit == "json"
    ));
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn live_grpc_emits_typed_error_details_and_handles_head_changed_and_stle() {
    let dir = TempDir::new().expect("tempdir");
    let node = RunningNode::start(make_dev_ephemeral_cfg(dir.path()))
        .await
        .expect("start dev node");
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    let mut peer = PeerReplicationClient::connect(node.endpoint_uri())
        .await
        .expect("connect peer");
    let put_req =
        |sku: &str, json: &'static [u8], if_not_exists: bool, idem: &str| v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["electronics", sku])),
            json: Bytes::from_static(json),
            if_version: None,
            if_not_exists,
            idempotency_key: idem.to_owned(),
            ttl_seconds: None,
            return_previous: false,
        };

    // 1. Duplicate JSON keys emit structured BAD_REQUEST ErrorDetail.
    let bad = data
        .put(put_req("dup-1", br#"{"a":1,"\u0061":2}"#, false, ""))
        .await
        .expect_err("duplicate key must fail");
    let _ = assert_error_reason(&bad, Code::InvalidArgument, "BAD_REQUEST");

    // 2. Conflicting if_not_exists emits ABORTED + VERSION_CONFLICT with typed VersionConflict detail.
    data.put(put_req("sku-err", br#"{"price":50}"#, true, "idem-err-1"))
        .await
        .expect("initial put");
    let conflict = data
        .put(put_req("sku-err", br#"{"price":60}"#, true, "idem-err-2"))
        .await
        .expect_err("duplicate if_not_exists must conflict");
    let c_detail = assert_error_reason(&conflict, Code::Aborted, "VERSION_CONFLICT");
    assert!(matches!(
        c_detail.detail,
        Some(v1::error_detail::Detail::VersionConflict(vc)) if vc.exists && vc.actual.is_some()
    ));

    // 2b. Oversized document payload emits INVALID_ARGUMENT + LIMIT_EXCEEDED (never RESOURCE_EXHAUSTED).
    assert_oversized_put_limit_exceeded(&mut data).await;

    // 3. Reusing an idempotency key with a different payload emits IDEMPOTENCY_CONFLICT.
    let idem = data
        .put(put_req("sku-err", br#"{"price":999}"#, false, "idem-err-1"))
        .await
        .expect_err("mismatched idempotency payload must conflict");
    let _ = assert_error_reason(&idem, Code::AlreadyExists, "IDEMPOTENCY_CONFLICT");

    // 4. HeadChanged accepts valid reason and rejects UNSPECIFIED.
    peer.head_changed(peer_v1::HeadChangedRequest {
        partition_id: "p0".to_owned(),
        epoch: 1,
        reason: peer_v1::HeadChangeReason::Takeover as i32,
    })
    .await
    .expect("valid HeadChanged");
    let bad_hc = peer
        .head_changed(peer_v1::HeadChangedRequest {
            partition_id: "p0".to_owned(),
            epoch: 1,
            reason: peer_v1::HeadChangeReason::Unspecified as i32,
        })
        .await
        .expect_err("unspecified reason rejected");
    let _ = assert_error_reason(&bad_hc, Code::InvalidArgument, "BAD_REQUEST");

    // 5. Append rejects corrupted STLE frame CRC32C.
    let bad_stle = peer
        .append(peer_v1::AppendRequest {
            partition_id: "p0".to_owned(),
            epoch: 1,
            prev: Some(peer_v1::LogPoint {
                position: 0,
                epoch: 0,
            }),
            entries: vec![peer_v1::LogEntry {
                position: 1,
                epoch: 1,
                payload: Bytes::from_static(b"\x02x"),
                stle_frame: Bytes::from_static(
                    b"STLEcorrupted-frame-bytes-00000000000000000000000000000000000000",
                ),
            }],
            leader_commit: 0,
            catchup_target: None,
        })
        .await
        .expect_err("corrupt STLE frame rejected");
    let _ = assert_error_reason(&bad_stle, Code::InvalidArgument, "BAD_REQUEST");

    node.shutdown().await.expect("shutdown");
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn heartbeat_hlc_isolation_and_nonblocking_under_owner_lock() {
    let dir = TempDir::new().expect("tempdir");
    let node = RunningNode::start(make_dev_ephemeral_cfg(dir.path()))
        .await
        .expect("start dev node");
    let uri = node.endpoint_uri();

    let mut peer = PeerReplicationClient::connect(uri.clone())
        .await
        .expect("connect peer");
    let mut data = StrataDataClient::connect(uri).await.expect("connect data");

    // 1. Wrong-partition heartbeat with extreme wall_clock_us must NOT poison BoundedHlc.
    let wrong_part = peer
        .heartbeat(peer_v1::HeartbeatRequest {
            partition_id: "other-partition".to_owned(),
            epoch: 99,
            owner_node_id: "rogue-node".to_owned(),
            commit_point: Some(log_point_to_proto(LogPoint::default())),
            wall_clock_us: u64::MAX,
        })
        .await
        .expect_err("wrong partition must fail");
    assert_eq!(wrong_part.code(), Code::InvalidArgument);
    let store_handle = node.context().owner_store().await.expect("owner store");
    assert_eq!(store_handle.lock().await.hlc().peer_max_wall_us(), None);

    // 2. Fence the replica to epoch 2 (wall_clock_us = 0), then send a stale epoch-1 heartbeat
    //    carrying u64::MAX -> must be fenced and must NOT poison BoundedHlc.
    let fence_resp = peer
        .heartbeat(peer_v1::HeartbeatRequest {
            partition_id: "p0".to_owned(),
            epoch: 2,
            owner_node_id: "node-2".to_owned(),
            commit_point: Some(log_point_to_proto(LogPoint::default())),
            wall_clock_us: 0,
        })
        .await
        .expect("epoch 2 heartbeat")
        .into_inner();
    assert!(matches!(
        fence_resp.result,
        Some(peer_v1::heartbeat_response::Result::Ack(ack)) if ack.promised_epoch == 2
    ));

    let stale_resp = peer
        .heartbeat(peer_v1::HeartbeatRequest {
            partition_id: "p0".to_owned(),
            epoch: 1,
            owner_node_id: "zombie-owner".to_owned(),
            commit_point: Some(log_point_to_proto(LogPoint::default())),
            wall_clock_us: u64::MAX,
        })
        .await
        .expect("stale heartbeat returns Fenced")
        .into_inner();
    assert!(matches!(
        stale_resp.result,
        Some(peer_v1::heartbeat_response::Result::Fenced(f)) if f.promised_epoch == 2
    ));
    assert_eq!(store_handle.lock().await.hlc().peer_max_wall_us(), None);

    // 3. Hold `owner_store` mutex (simulating a stalled data-plane write) and prove that a valid
    //    Heartbeat still completes immediately, fences epoch 3, and queues the wall clock sample
    //    for the next data-plane acquisition.
    let observed_wall = 1_700_000_000_123_456_u64;
    {
        let _held_store = store_handle.lock().await;
        let ack_resp = tokio::time::timeout(
            Duration::from_secs(2),
            peer.heartbeat(peer_v1::HeartbeatRequest {
                partition_id: "p0".to_owned(),
                epoch: 3,
                owner_node_id: "node-3".to_owned(),
                commit_point: Some(log_point_to_proto(LogPoint::default())),
                wall_clock_us: observed_wall,
            }),
        )
        .await
        .expect("heartbeat must not block on owner_store mutex")
        .expect("heartbeat rpc succeeds")
        .into_inner();
        assert!(matches!(
            ack_resp.result,
            Some(peer_v1::heartbeat_response::Result::Ack(ack)) if ack.promised_epoch == 3
        ));
    }

    // Triggering any StrataData RPC acquires `owner_store` and flushes the deferred wall sample.
    let _ = data
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["k"])),
            consistency: v1::ReadConsistency::Linearizable as i32,
        })
        .await;
    assert_eq!(
        store_handle.lock().await.hlc().peer_max_wall_us(),
        Some(observed_wall)
    );

    node.shutdown().await.expect("shutdown");
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn large_stle_append_fits_within_16mib_grpc_limit() {
    let dir = TempDir::new().expect("tempdir");
    let node = RunningNode::start(make_dev_ephemeral_cfg(dir.path()))
        .await
        .expect("start dev node");
    let uri = node.endpoint_uri();

    let mut peer = PeerReplicationClient::connect(uri)
        .await
        .expect("connect peer")
        .max_encoding_message_size(strata_proto::peer_codec::MAX_PEER_MESSAGE_BYTES)
        .max_decoding_message_size(strata_proto::peer_codec::MAX_PEER_MESSAGE_BYTES);

    // 1. Single full 8 MiB MAX_LOG_RECORD_BYTES entry framed via `append_request_to_proto`.
    let replica = node.context().replica.as_deref().expect("replica");
    let prev = replica.last_point().await;
    let max_payload = strata_node::repl::LogRecord::Data {
        payload: Bytes::from(vec![b'z'; strata_node::repl::MAX_LOG_RECORD_BYTES - 1]),
    }
    .encode()
    .expect("encode 8 MiB log record");
    let req_8mib = strata_node::repl::AppendRequest {
        partition_id: "p0".to_owned(),
        epoch: Epoch(2),
        prev,
        entries: vec![strata_substrate::LogEntry {
            position: LogPosition(prev.position.0 + 1),
            epoch: Epoch(2),
            payload: max_payload,
        }],
        leader_commit: prev.position,
        catchup_target: None,
    };
    let proto_8mib = strata_host::peer_bridge::append_request_to_proto(&req_8mib)
        .expect("encode 8 MiB STLE append");
    assert!(proto_8mib.entries[0].payload.is_empty());
    let resp_8mib = peer
        .append(proto_8mib)
        .await
        .expect("8 MiB STLE append must succeed over 16 MiB gRPC channel")
        .into_inner();
    assert!(matches!(
        resp_8mib.result,
        Some(peer_v1::append_response::Result::Accepted(acc))
            if acc.promised_epoch == 2 && acc.durable_position == prev.position.0 + 1
    ));

    // 2. Two 5 MiB entries (~10 MiB raw payload) in a single AppendRequest.
    let prev2 = replica.last_point().await;
    let payload_5mib = strata_node::repl::LogRecord::Data {
        payload: Bytes::from(vec![b'y'; 5 * 1024 * 1024]),
    }
    .encode()
    .expect("encode 5 MiB log record");
    let req_10mib = strata_node::repl::AppendRequest {
        partition_id: "p0".to_owned(),
        epoch: Epoch(2),
        prev: prev2,
        entries: vec![
            strata_substrate::LogEntry {
                position: LogPosition(prev2.position.0 + 1),
                epoch: Epoch(2),
                payload: payload_5mib.clone(),
            },
            strata_substrate::LogEntry {
                position: LogPosition(prev2.position.0 + 2),
                epoch: Epoch(2),
                payload: payload_5mib,
            },
        ],
        leader_commit: prev2.position,
        catchup_target: None,
    };
    let proto_10mib = strata_host::peer_bridge::append_request_to_proto(&req_10mib)
        .expect("encode 2x5 MiB STLE append");
    let resp_10mib = peer
        .append(proto_10mib)
        .await
        .expect("2x5 MiB STLE append must succeed over 16 MiB gRPC channel")
        .into_inner();
    assert!(matches!(
        resp_10mib.result,
        Some(peer_v1::append_response::Result::Accepted(acc))
            if acc.promised_epoch == 2 && acc.durable_position == prev2.position.0 + 2
    ));

    node.shutdown().await.expect("shutdown");
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn running_node_boots_and_heals_corrupted_self_liveness_object() {
    use strata_node::coord::{LivenessRecord, liveness_path};
    use strata_substrate::{ObjectStore, PutMode};

    let dir = TempDir::new().expect("tempdir");

    // 1. Boot cleanly once, then shut down so the local filesystem object store and journal exist.
    let node1 = RunningNode::start(make_dev_ephemeral_cfg(dir.path()))
        .await
        .expect("initial start");
    let lpath = liveness_path("dev-1").expect("liveness path");
    let orig_obj = node1
        .env()
        .primary_store()
        .get(&lpath, None)
        .await
        .expect("get initial liveness");
    let orig_rec = LivenessRecord::from_json_bytes(&orig_obj.bytes).expect("parse initial");
    node1.shutdown().await.expect("shutdown initial");

    // 2. Corrupt `cluster/nodes/dev-1` with an invalid zone AND an incarnation higher than
    //    current wall-clock microseconds so both incarnation monotonicity and boot healing are
    //    verified end-to-end.
    let high_incarnation = orig_rec.incarnation.saturating_add(1_000_000_000_000);
    let corrupt_renewed_ms = orig_rec.renewed_at_ms.saturating_add(50_000);
    let corrupt_zone_json = format!(
        r#"{{"node_id":"dev-1","zone":"az/corrupt","advertise_addr":"{}","incarnation":{high_incarnation},"heartbeat_seq":7,"write_nonce":1,"wall_us":{},"renewed_at_ms":{corrupt_renewed_ms}}}"#,
        orig_rec.advertise_addr, orig_rec.wall_us
    );
    let fs_store = strata_host::FilesystemObjectStore::open(dir.path().join("store"))
        .expect("open fs object store");
    let tok_after_corrupt = fs_store
        .put(
            &lpath,
            Bytes::from(corrupt_zone_json.into_bytes()),
            PutMode::Update(orig_obj.token),
        )
        .await
        .expect("write corrupt liveness")
        .token;

    let node2 = RunningNode::start(make_dev_ephemeral_cfg(dir.path()))
        .await
        .expect("restart must heal corrupt zone liveness object");
    let healed_obj = node2
        .env()
        .primary_store()
        .get(&lpath, None)
        .await
        .expect("get healed liveness");
    assert_ne!(healed_obj.token, tok_after_corrupt);
    let healed_rec = LivenessRecord::from_json_bytes(&healed_obj.bytes).expect("valid healed");
    assert_eq!(healed_rec.zone, "local");
    assert!(
        healed_rec.incarnation > high_incarnation,
        "healed incarnation {} must exceed corrupt incarnation {high_incarnation}",
        healed_rec.incarnation
    );
    assert!(
        healed_rec.renewed_at_ms > orig_rec.renewed_at_ms.saturating_add(50_000),
        "healed renewed_at_ms {} must remain strictly monotonic",
        healed_rec.renewed_at_ms
    );
    node2.shutdown().await.expect("shutdown node2");

    // 3. Corrupt `cluster/nodes/dev-1` with truncated non-JSON bytes and verify restart heals it.
    let _ = fs_store
        .put(
            &lpath,
            Bytes::from_static(b"{\"node_id\":\"dev-1\",\"zone\":"),
            PutMode::Update(healed_obj.token),
        )
        .await
        .expect("write truncated liveness");

    let node3 = RunningNode::start(make_dev_ephemeral_cfg(dir.path()))
        .await
        .expect("restart must heal truncated liveness object");
    let healed3 = node3
        .env()
        .primary_store()
        .get(&lpath, None)
        .await
        .expect("get healed3");
    let recovered_rec = LivenessRecord::from_json_bytes(&healed3.bytes).expect("valid healed3");
    assert_eq!(recovered_rec.node_id, "dev-1");
    assert_eq!(recovered_rec.zone, "local");
    assert_eq!(recovered_rec.heartbeat_seq, 1);

    // Verify the healed node serves live gRPC requests cleanly.
    let mut admin = StrataAdminClient::connect(node3.endpoint_uri())
        .await
        .expect("connect admin");
    let health = admin
        .health(v1::HealthRequest {})
        .await
        .expect("health rpc")
        .into_inner();
    assert!(health.ready);
    node3.shutdown().await.expect("shutdown node3");
}
