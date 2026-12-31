//! Live HTTP/2 gRPC tests for P0 server data, quorum, snapshot, replica, and feed parity.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use bytes::Bytes;
use strata_node::{NodeConfig, TierProfile};
use strata_proto::decode_error_detail;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_server::RunningNode;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, LogAdapterKind, LogDeviceConfig, NetworkConfig,
    PrimaryStoreConfig, ServerConfig, SubstrateSection, dev_config,
};
use tempfile::TempDir;
use tokio_stream::StreamExt;
use tonic::Code;

fn default_ks() -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: "default".to_owned(),
        keyspace: "default".to_owned(),
    }
}

fn any_pattern() -> v1::KeyPattern {
    v1::KeyPattern {
        components: vec![v1::KeyComponentMatcher {
            matcher: Some(v1::key_component_matcher::Matcher::Any(true)),
        }],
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

fn patch_set(path: &str, value_json: &str) -> v1::PatchOp {
    v1::PatchOp {
        op: Some(v1::patch_op::Op::Set(v1::PatchSetOp {
            path: path.to_owned(),
            json_value: Bytes::from(value_json.as_bytes().to_vec()),
        })),
    }
}

async fn start_dev(id: &str, group_depth: Option<usize>) -> (TempDir, RunningNode) {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config(id.to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.group_depth = group_depth;
    let node = RunningNode::start(cfg).await.expect("start node");
    (dir, node)
}

#[tokio::test]
async fn live_patch_precondition_cel_standalone_and_in_batch() {
    let (_dir, node) = start_dev("cel-p0", None).await;
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect");

    data.put(v1::PutRequest {
        keyspace: Some(default_ks()),
        key: Some(str_key(&["inv", "sku1"])),
        json: Bytes::from_static(br#"{"stock":10,"status":"open"}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("seed put");

    // 1. Failing precondition_cel rejects with FailedPrecondition (CONDITION_FAILED).
    let err = data
        .patch(v1::PatchRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["inv", "sku1"])),
            ops: vec![patch_set("/stock", "0")],
            precondition_cel: Some("doc.stock >= 50".to_owned()),
            return_document: true,
            ..v1::PatchRequest::default()
        })
        .await
        .expect_err("false precondition must fail");
    assert_eq!(err.code(), Code::FailedPrecondition);
    let detail = decode_error_detail(err.details()).expect("error detail");
    assert_eq!(detail.info.expect("info").reason, "CONDITION_FAILED");

    // 2. Invalid CEL syntax fails with InvalidArgument.
    let bad = data
        .patch(v1::PatchRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["inv", "sku1"])),
            ops: vec![patch_set("/stock", "1")],
            precondition_cel: Some("doc.stock >=".to_owned()),
            ..v1::PatchRequest::default()
        })
        .await
        .expect_err("invalid cel must fail");
    assert_eq!(bad.code(), Code::InvalidArgument);

    // 3. Matching precondition_cel succeeds and commits patch.
    let ok = data
        .patch(v1::PatchRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["inv", "sku1"])),
            ops: vec![patch_set("/stock", "7")],
            precondition_cel: Some("doc.stock == 10 && doc.status == 'open'".to_owned()),
            return_document: true,
            ..v1::PatchRequest::default()
        })
        .await
        .expect("matching precondition must succeed")
        .into_inner();
    assert_eq!(
        ok.document.expect("doc").json,
        Bytes::from_static(br#"{"stock":7,"status":"open"}"#)
    );

    // 4. Batch patch precondition failure aborts entire batch atomically.
    let batch_err = data
        .batch(v1::BatchRequest {
            keyspace: Some(default_ks()),
            ops: vec![v1::BatchOp {
                op: Some(v1::batch_op::Op::Patch(v1::PatchRequest {
                    keyspace: Some(default_ks()),
                    key: Some(str_key(&["inv", "sku1"])),
                    ops: vec![patch_set("/stock", "0")],
                    precondition_cel: Some("doc.stock == 99".to_owned()),
                    ..v1::PatchRequest::default()
                })),
            }],
            ..v1::BatchRequest::default()
        })
        .await
        .expect_err("batch false precondition must fail");
    assert_eq!(batch_err.code(), Code::FailedPrecondition);

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn live_schema_default_ttl_max_group_bytes_and_soft_drop_enforced() {
    let (_dir, node) = start_dev("lim-p0", Some(1)).await;
    let uri = node.endpoint_uri();
    let mut admin = StrataAdminClient::connect(uri.clone())
        .await
        .expect("admin");
    let mut data = StrataDataClient::connect(uri.clone()).await.expect("data");
    let mut feed = StrataFeedClient::connect(uri).await.expect("feed");

    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(v1::KeyspaceSpec {
                keyspace: Some(default_ks()),
                tier_profile: v1::TierProfile::Full as i32,
                key_levels: vec![
                    v1::KeyLevelSpec {
                        name: "grp".to_owned(),
                        level_type: v1::KeyLevelType::String as i32,
                    },
                    v1::KeyLevelSpec {
                        name: "id".to_owned(),
                        level_type: v1::KeyLevelType::String as i32,
                    },
                ],
                group_depth: 1,
                max_group_bytes: Some(120),
                default_ttl_seconds: Some(300),
                feed_images: v1::FeedImageMode::NewAndOld as i32,
                ..v1::KeyspaceSpec::default()
            }),
            if_not_exists: true,
        })
        .await
        .expect("create keyspace");

    data.put(v1::PutRequest {
        keyspace: Some(default_ks()),
        key: Some(str_key(&["g1", "k1"])),
        json: Bytes::from_static(br#"{"v":1}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("small put");

    let fetched = data
        .get(v1::GetRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["g1", "k1"])),
            ..v1::GetRequest::default()
        })
        .await
        .expect("get")
        .into_inner()
        .document
        .expect("doc");
    assert!(fetched.expires_at_micros.is_some());

    let cap_err = data
        .put(v1::PutRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["g1", "k2"])),
            json: Bytes::from(format!(r#"{{"pad":"{}"}}"#, "x".repeat(140))),
            ..v1::PutRequest::default()
        })
        .await
        .expect_err("max_group_bytes cap must reject oversized group write");
    assert_eq!(cap_err.code(), Code::InvalidArgument);
    let detail = decode_error_detail(cap_err.details()).expect("detail");
    assert_eq!(detail.info.expect("info").reason, "LIMIT_EXCEEDED");

    admin
        .drop_keyspace(v1::DropKeyspaceRequest {
            keyspace: Some(default_ks()),
            grace_period_seconds: Some(3600),
        })
        .await
        .expect("drop keyspace");

    let ev_err = data
        .get(v1::GetRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["g1", "k1"])),
            consistency: v1::ReadConsistency::Eventual as i32,
            as_of_micros: None,
        })
        .await
        .expect_err("eventual Get must be blocked on dropped keyspace");
    assert_eq!(ev_err.code(), Code::NotFound);

    let ckpt_err = feed
        .get_checkpoints(v1::GetCheckpointsRequest {
            keyspace: Some(default_ks()),
            consumer_group: "cg_drop_check".to_owned(),
        })
        .await
        .expect_err("GetCheckpoints must be blocked on dropped keyspace");
    assert_eq!(ckpt_err.code(), Code::NotFound);

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn live_snapshot_pins_single_consistent_cut_under_concurrent_writes() {
    let (_dir, node) = start_dev("snap-p0", None).await;
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("data");

    for i in 1..=6 {
        data.put(v1::PutRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["item", &format!("k{i:02}")])),
            json: Bytes::from(format!(r#"{{"v":"before-{i}"}}"#)),
            ..v1::PutRequest::default()
        })
        .await
        .expect("seed put");
    }

    let mut stream = data
        .snapshot(v1::SnapshotRequest {
            keyspace: Some(default_ks()),
            partition_id: "p0".to_owned(),
            resume_after: Bytes::new(),
            batch_size: 2,
        })
        .await
        .expect("open snapshot")
        .into_inner();

    let first = stream.next().await.expect("first").expect("first ok");
    let pinned_pos = first.snapshot_position.expect("snapshot_position");
    assert_eq!(first.documents.len(), 2);
    assert!(!first.done);

    data.put(v1::PutRequest {
        keyspace: Some(default_ks()),
        key: Some(str_key(&["item", "k05"])),
        json: Bytes::from_static(br#"{"v":"AFTER-MUTATION"}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("post-cut mutate");
    data.put(v1::PutRequest {
        keyspace: Some(default_ks()),
        key: Some(str_key(&["item", "k07"])),
        json: Bytes::from_static(br#"{"v":"POST-CUT-NEW"}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("post-cut insert");

    let mut all_docs = first.documents;
    while let Some(batch) = stream.next().await {
        let b = batch.expect("batch ok");
        assert_eq!(b.snapshot_position.expect("pos"), pinned_pos);
        all_docs.extend(b.documents);
    }
    assert_eq!(all_docs.len(), 6);
    assert_eq!(all_docs[4].json, Bytes::from_static(br#"{"v":"before-5"}"#));

    node.shutdown().await.expect("shutdown");
}

async fn start_two_node_cluster() -> (TempDir, RunningNode, RunningNode) {
    let dir = TempDir::new().expect("tempdir");
    let (obj_dir, j1_dir, j2_dir) = (
        dir.path().join("objects"),
        dir.path().join("j1"),
        dir.path().join("j2"),
    );
    for p in [&obj_dir, &j1_dir, &j2_dir] {
        std::fs::create_dir_all(p).expect("mkdir");
    }
    let l1 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("l1");
    let l2 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("l2");
    let (a1, a2) = (l1.local_addr().expect("a1"), l2.local_addr().expect("a2"));

    let make_cfg = |id: &str, zone: &str, jdir: &std::path::Path| ServerConfig {
        node: NodeConfig {
            node_id: id.to_owned(),
            zone: zone.to_owned(),
            default_profile: TierProfile::Full,
            multi_zone: false,
            allow_volatile_log: false,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: obj_dir.clone(),
            }),
            secondary: None,
            log: Some(LogDeviceConfig {
                adapter: LogAdapterKind::LocalFile,
                path: jdir.to_path_buf(),
            }),
        },
        network: NetworkConfig {
            listen_addr: if id == "n1" {
                a1.to_string()
            } else {
                a2.to_string()
            },
            partition_id: "p0".to_owned(),
            initial_owner: Some("n1".to_owned()),
            replicas: BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
            peers: [
                ("n1".to_owned(), format!("http://{a1}")),
                ("n2".to_owned(), format!("http://{a2}")),
            ]
            .into_iter()
            .collect(),
            ..NetworkConfig::default()
        },
        dr: strata_server::DrConfig::default(),
    };
    let n2 = RunningNode::start_with_listener(make_cfg("n2", "az-b", &j2_dir), l2)
        .await
        .expect("start follower n2");
    let n1 = RunningNode::start_with_listener(make_cfg("n1", "az-a", &j1_dir), l1)
        .await
        .expect("start owner n1");
    (dir, n1, n2)
}

#[tokio::test]
async fn live_replica_serves_eventual_scan_and_get_many_and_feed_records_activity() {
    let (_dir, n1, n2) = start_two_node_cluster().await;

    let (uri1, uri2) = (n1.endpoint_uri(), n2.endpoint_uri());
    let mut data1 = StrataDataClient::connect(uri1.clone()).await.expect("d1");
    let mut data2 = StrataDataClient::connect(uri2).await.expect("d2");
    let mut admin1 = StrataAdminClient::connect(uri1.clone()).await.expect("a1");
    let mut feed1 = StrataFeedClient::connect(uri1).await.expect("f1");

    for k in ["a", "b"] {
        data1
            .put(v1::PutRequest {
                keyspace: Some(default_ks()),
                key: Some(str_key(&["rep", k])),
                json: Bytes::from(format!(r#"{{"id":"{k}"}}"#)),
                ..v1::PutRequest::default()
            })
            .await
            .expect("owner put");
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match data2
            .scan(v1::ScanRequest {
                keyspace: Some(default_ks()),
                pattern: Some(any_pattern()),
                consistency: v1::ReadConsistency::Eventual as i32,
                limit: 10,
                ..v1::ScanRequest::default()
            })
            .await
        {
            Ok(resp) if resp.get_ref().documents.len() == 2 => break,
            Ok(_) => {}
            Err(status) if status.code() == Code::Unavailable => {}
            Err(status) => panic!("unexpected replica eventual scan error: {status:?}"),
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for replica scan"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let mut gm = data2
        .get_many(v1::GetManyRequest {
            keyspace: Some(default_ks()),
            keys: vec![str_key(&["rep", "a"]), str_key(&["rep", "b"])],
            consistency: v1::ReadConsistency::Eventual as i32,
            ..v1::GetManyRequest::default()
        })
        .await
        .expect("replica eventual get_many")
        .into_inner();
    let mut found = 0;
    while let Some(item) = gm.next().await {
        if item.expect("item ok").document.is_some() {
            found += 1;
        }
    }
    assert_eq!(found, 2);

    let lin_err = data2
        .scan(v1::ScanRequest {
            keyspace: Some(default_ks()),
            pattern: Some(any_pattern()),
            consistency: v1::ReadConsistency::Linearizable as i32,
            limit: 10,
            ..v1::ScanRequest::default()
        })
        .await
        .expect_err("linearizable scan on follower must fail");
    assert_eq!(lin_err.code(), Code::FailedPrecondition);

    verify_feed_activity(&mut admin1, &mut feed1).await;
    n1.shutdown().await.expect("shutdown n1");
    n2.shutdown().await.expect("shutdown n2");
}

async fn verify_feed_activity(
    admin: &mut StrataAdminClient<tonic::transport::Channel>,
    feed: &mut StrataFeedClient<tonic::transport::Channel>,
) {
    admin
        .ensure_consumer(v1::EnsureConsumerRequest {
            keyspace: Some(default_ks()),
            consumer_group: "cg_activity_p0".to_owned(),
            principal: "test-worker".to_owned(),
        })
        .await
        .expect("ensure consumer");
    let mut sub = feed
        .subscribe(v1::SubscribeRequest {
            keyspace: Some(default_ks()),
            consumer_group: "cg_activity_p0".to_owned(),
            partition_id: "p0".to_owned(),
            start_from: Some(v1::subscribe_request::StartFrom::FromBeginning(true)),
            max_batch_size: 10,
        })
        .await
        .expect("subscribe")
        .into_inner();
    let _ = sub.next().await.expect("first feed item").expect("item ok");
    drop(sub);
    let list = admin
        .list_consumers(v1::ListConsumersRequest {
            keyspace: Some(default_ks()),
        })
        .await
        .expect("list consumers")
        .into_inner();
    let rec = list
        .consumers
        .iter()
        .find(|c| c.consumer_group == "cg_activity_p0")
        .expect("consumer present");
    assert!(rec.last_active_at_ms > 0);
}
