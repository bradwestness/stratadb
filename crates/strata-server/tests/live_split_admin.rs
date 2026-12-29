//! Live HTTP/2 gRPC test for `StrataAdmin::SplitPartition`, routing v2 publication,
//! and subsequent `MOVED` redirection from the sealed parent partition.

use bytes::Bytes;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::{decode_error_detail, v1};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;
use tonic::Code;

fn ks_ref(ns: &str, ks: &str) -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: ns.to_owned(),
        keyspace: ks.to_owned(),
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

#[tokio::test]
async fn live_admin_split_partition_publishes_routing_v2_and_returns_moved_on_parent() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("split-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("connect admin");
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");

    let _ = admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(v1::KeyspaceSpec {
                keyspace: Some(ks_ref("default", "default")),
                tier_profile: v1::TierProfile::Full as i32,
                key_levels: vec![
                    v1::KeyLevelSpec {
                        name: "tenant".to_owned(),
                        level_type: v1::KeyLevelType::String as i32,
                    },
                    v1::KeyLevelSpec {
                        name: "id".to_owned(),
                        level_type: v1::KeyLevelType::String as i32,
                    },
                ],
                group_depth: 1,
                feed_images: v1::FeedImageMode::NewAndOld as i32,
                ..v1::KeyspaceSpec::default()
            }),
            if_not_exists: true,
        })
        .await
        .expect("create catalog");

    for t in ["t1", "t2", "t3", "t4"] {
        data.put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&[t, "doc1"])),
            json: Bytes::from(format!(r#"{{"t":"{t}"}}"#)),
            ..v1::PutRequest::default()
        })
        .await
        .expect("put doc");
    }

    let split_resp = admin
        .split_partition(v1::SplitPartitionRequest {
            keyspace: Some(ks_ref("default", "default")),
            partition_id: "p0".to_owned(),
            left_child_id: "p0_left".to_owned(),
            right_child_id: "p0_right".to_owned(),
            split_key: None,
        })
        .await
        .expect("split_partition")
        .into_inner();
    assert_eq!(split_resp.parent_partition_id, "p0");
    assert_eq!(split_resp.left_child_id, "p0_left");
    assert_eq!(split_resp.right_child_id, "p0_right");
    assert_eq!(split_resp.routing_version, 2);
    assert!(!split_resp.split_key.is_empty());

    // GetRouting returns v2 with sealed parent + 2 active child partitions.
    let routing = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("default", "default")),
            ..v1::GetRoutingRequest::default()
        })
        .await
        .expect("get_routing")
        .into_inner();
    assert_eq!(routing.routing_version, 2);
    assert_eq!(routing.partitions.iter().filter(|p| !p.sealed).count(), 2);

    // Snapshot explicitly targeting the sealed parent returns structured MOVED with v2 routing.
    assert_sealed_parent_snapshot_moved(&mut data).await;
    // Live keyspace reads & writes seamlessly route to the newly mounted child partitions
    // (`p0_left` and `p0_right`) with zero restart, preserving inherited docs.
    assert_live_split_children_serve_reads_and_writes(&mut data).await;

    node.shutdown().await.expect("shutdown");
}

async fn assert_sealed_parent_snapshot_moved(
    data: &mut StrataDataClient<tonic::transport::Channel>,
) {
    let mut snap_stream = data
        .snapshot(v1::SnapshotRequest {
            keyspace: Some(ks_ref("default", "default")),
            partition_id: "p0".to_owned(),
            ..v1::SnapshotRequest::default()
        })
        .await
        .expect("open snapshot stream")
        .into_inner();
    let err = snap_stream
        .message()
        .await
        .expect_err("sealed parent snapshot rejects with MOVED");
    assert_eq!(err.code(), Code::FailedPrecondition);
    let detail = decode_error_detail(err.details()).expect("decode MOVED detail");
    assert_eq!(detail.info.as_ref().unwrap().reason, "MOVED");
    assert!(matches!(
        detail.detail,
        Some(v1::error_detail::Detail::Moved(m)) if m.routing_version == 2
    ));
}

async fn assert_live_split_children_serve_reads_and_writes(
    data: &mut StrataDataClient<tonic::transport::Channel>,
) {
    for t in ["t1", "t2", "t3", "t4"] {
        let got = data
            .get(v1::GetRequest {
                keyspace: Some(ks_ref("default", "default")),
                key: Some(str_key(&[t, "doc1"])),
                ..v1::GetRequest::default()
            })
            .await
            .expect("get inherited doc after split")
            .into_inner();
        assert!(
            got.document.is_some(),
            "inherited doc {t}/doc1 should be readable after split"
        );
    }
    for (tenant, side) in [("t1", "left"), ("t4", "right")] {
        data.put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&[tenant, "doc2"])),
            json: Bytes::from(format!(r#"{{"new":"{side}"}}"#)),
            ..v1::PutRequest::default()
        })
        .await
        .expect("put to child after split");
    }
    let scan = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("default", "default")),
            pattern: Some(v1::KeyPattern {
                components: vec![v1::KeyComponentMatcher {
                    matcher: Some(v1::key_component_matcher::Matcher::Any(true)),
                }],
            }),
            ..v1::ScanRequest::default()
        })
        .await
        .expect("scan across split children")
        .into_inner();
    assert_eq!(scan.documents.len(), 6);
}
