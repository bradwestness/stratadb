//! Live end-to-end integration tests for PR 3.3:
//! - Remote `memory-object` warm followers attaching via `PeerReplication::Follow` (`O2`)
//! - Live `Follow` catch-up + streaming frames served via `Get`, `GetMany`, and `Scan` (`EVENTUAL`)
//! - Zone-aware `PartitionRoute` (`owner_zone`, `replica_zones`, `warm_following`) over gRPC & HTTP
//! - Zone-preferred `EVENTUAL` routing in `stratadb-client` and warm-follower takeover priority.

use std::path::Path;
use std::time::{Duration, Instant};

use bytes::Bytes;
use strata_keys::KeyElement;
use strata_node::NodeConfig;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, NetworkConfig, PrimaryStoreConfig, ServerConfig,
    SubstrateSection,
};
use strata_server::runtime::RunningNode;
use stratadb_client::{ClientConfig, KeyspaceRef, ReadMode, StrataClient};
use tokio_stream::StreamExt;

fn memory_object_cfg(dir: &Path, node_id: &str, zone: &str, partition_id: &str) -> ServerConfig {
    ServerConfig {
        node: NodeConfig {
            node_id: node_id.to_owned(),
            zone: zone.to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: strata_node::TierProfile::MemoryObject,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: dir.join("store"),
            }),
            secondary: None,
            log: None,
        },
        network: NetworkConfig {
            listen_addr: "127.0.0.1:0".to_owned(),
            partition_id: partition_id.to_owned(),
            ..NetworkConfig::default()
        },
        dr: strata_server::config::DrConfig::default(),
    }
}

fn ks_ref(ks: &str) -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: "default".into(),
        keyspace: ks.to_owned(),
    }
}

fn tuple_key(parts: &[&str]) -> v1::TupleKey {
    v1::TupleKey {
        components: parts
            .iter()
            .map(|s| v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue((*s).to_owned())),
            })
            .collect(),
    }
}

fn any_two_level_pattern() -> v1::KeyPattern {
    v1::KeyPattern {
        components: vec![
            v1::KeyComponentMatcher {
                matcher: Some(v1::key_component_matcher::Matcher::Any(true)),
            },
            v1::KeyComponentMatcher {
                matcher: Some(v1::key_component_matcher::Matcher::Any(true)),
            },
        ],
    }
}

fn catalog_spec() -> v1::KeyspaceSpec {
    v1::KeyspaceSpec {
        keyspace: Some(ks_ref("catalog")),
        tier_profile: v1::TierProfile::MemoryObject as i32,
        key_levels: vec![
            v1::KeyLevelSpec {
                name: "tenant".into(),
                level_type: v1::KeyLevelType::String as i32,
            },
            v1::KeyLevelSpec {
                name: "item".into(),
                level_type: v1::KeyLevelType::String as i32,
            },
        ],
        group_depth: 1,
        ..Default::default()
    }
}

async fn put_doc(
    data: &mut StrataDataClient<tonic::transport::Channel>,
    tenant: &str,
    item: &str,
    json: &str,
) {
    let resp = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("catalog")),
            key: Some(tuple_key(&[tenant, item])),
            json: Bytes::from(json.as_bytes().to_vec()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.achieved_durability, v1::Durability::Archived as i32);
}

async fn wait_for_warm_doc(
    data: &mut StrataDataClient<tonic::transport::Channel>,
    tenant: &str,
    item: &str,
    expected_substr: &str,
) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(resp) = data
            .get(v1::GetRequest {
                keyspace: Some(ks_ref("catalog")),
                key: Some(tuple_key(&[tenant, item])),
                consistency: v1::ReadConsistency::Eventual as i32,
                ..Default::default()
            })
            .await
            && let Some(doc) = resp.into_inner().document
            && std::str::from_utf8(&doc.json)
                .unwrap_or("")
                .contains(expected_substr)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "warm follower did not receive ({tenant}, {item}) containing {expected_substr:?} within 5s"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn verify_warm_get_many_and_scan(data2: &mut StrataDataClient<tonic::transport::Channel>) {
    let mut gm = data2
        .get_many(v1::GetManyRequest {
            keyspace: Some(ks_ref("catalog")),
            keys: vec![tuple_key(&["t1", "k1"]), tuple_key(&["t3", "k3"])],
            consistency: v1::ReadConsistency::Eventual as i32,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let mut found = 0usize;
    while let Some(item) = gm.next().await {
        if item.unwrap().document.is_some() {
            found += 1;
        }
    }
    assert_eq!(found, 2);

    let scan_resp = data2
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("catalog")),
            pattern: Some(any_two_level_pattern()),
            limit: 10,
            consistency: v1::ReadConsistency::Eventual as i32,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(scan_resp.documents.len(), 3);

    // Non-EVENTUAL read on the warm follower MUST be rejected (owner authority preserved).
    let lin_err = data2
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("catalog")),
            key: Some(tuple_key(&["t1", "k1"])),
            consistency: v1::ReadConsistency::Linearizable as i32,
            ..Default::default()
        })
        .await
        .expect_err("linearizable read on warm follower must redirect/reject");
    assert_eq!(lin_err.code(), tonic::Code::FailedPrecondition);

    // Linearizable GetMany & Scan on warm follower MUST redirect (MOVED), not NOT_FOUND (C1).
    let gm_lin_err = data2
        .get_many(v1::GetManyRequest {
            keyspace: Some(ks_ref("catalog")),
            keys: vec![tuple_key(&["t1", "k1"])],
            consistency: v1::ReadConsistency::Linearizable as i32,
            ..Default::default()
        })
        .await
        .expect_err("linearizable GetMany on warm follower must return MOVED");
    assert_eq!(gm_lin_err.code(), tonic::Code::FailedPrecondition);

    let scan_lin_err = data2
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("catalog")),
            pattern: Some(any_two_level_pattern()),
            limit: 10,
            consistency: v1::ReadConsistency::Linearizable as i32,
            ..Default::default()
        })
        .await
        .expect_err("linearizable Scan on warm follower must return MOVED");
    assert_eq!(scan_lin_err.code(), tonic::Code::FailedPrecondition);

    // Writes hitting a warm-follower-only pod MUST return retryable MOVED, not NOT_FOUND (C1).
    let put_err = data2
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("catalog")),
            key: Some(tuple_key(&["t1", "k9"])),
            json: Bytes::from_static(br#"{"v":"nope"}"#),
            ..Default::default()
        })
        .await
        .expect_err("Put on warm follower must return MOVED");
    assert_eq!(put_err.code(), tonic::Code::FailedPrecondition);

    // Internal local index prefix MUST be rejected with InvalidArgument on warm followers (H2).
    let idx_err = data2
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("catalog")),
            key: Some(tuple_key(&["t1", "\x01idx:by_cat"])),
            consistency: v1::ReadConsistency::Eventual as i32,
            ..Default::default()
        })
        .await
        .expect_err("reserved local index key must be rejected on warm follower");
    assert_eq!(idx_err.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn memory_object_remote_warm_follower_and_zone_preferred_eventual_routing() {
    let dir = tempfile::tempdir().unwrap();
    let n1 = RunningNode::start(memory_object_cfg(
        dir.path(),
        "n1",
        "az-a",
        "0000000000000001",
    ))
    .await
    .unwrap();
    let n2 = RunningNode::start(memory_object_cfg(
        dir.path(),
        "n2",
        "az-b",
        "0000000000000002",
    ))
    .await
    .unwrap();
    let mut admin1 = StrataAdminClient::connect(format!("http://{}", n1.local_addr()))
        .await
        .unwrap();
    let mut data1 = StrataDataClient::connect(format!("http://{}", n1.local_addr()))
        .await
        .unwrap();
    let mut data2 = StrataDataClient::connect(format!("http://{}", n2.local_addr()))
        .await
        .unwrap();

    admin1
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(catalog_spec()),
            if_not_exists: true,
        })
        .await
        .unwrap();
    put_doc(&mut data1, "t1", "k1", r#"{"v":"one"}"#).await;
    put_doc(&mut data1, "t2", "k2", r#"{"v":"two"}"#).await;

    // n2 reconciles warm followers and attaches to n1's MemoryObject partition via Follow.
    let followed = n2.context().reconcile_warm_followers_once().await.unwrap();
    assert_eq!(followed, 1);
    assert_eq!(n2.context().warm_follower_count().await, 1);

    // Wait for initial catch-up, then commit a new live doc on n1 and verify live Follow streaming.
    wait_for_warm_doc(&mut data2, "t1", "k1", "one").await;
    put_doc(&mut data1, "t3", "k3", r#"{"v":"three"}"#).await;
    wait_for_warm_doc(&mut data2, "t3", "k3", "three").await;
    verify_warm_get_many_and_scan(&mut data2).await;

    verify_zone_routing_and_drain(&mut admin1, &n1, &n2).await;

    let _ = n1.shutdown().await;
    let _ = n2.shutdown().await;
}

async fn wait_for_route_zone(
    admin: &mut StrataAdminClient<tonic::transport::Channel>,
    zone: &str,
    expected_present: bool,
) -> v1::PartitionRoute {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let routing = admin
            .get_routing(v1::GetRoutingRequest {
                keyspace: Some(ks_ref("catalog")),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let active = routing
            .partitions
            .into_iter()
            .find(|p| !p.sealed)
            .expect("active catalog route");
        if active.replica_zones.iter().any(|z| z == zone) == expected_present {
            return active;
        }
        assert!(
            Instant::now() < deadline,
            "GetRouting zone {zone:?} expected_present={expected_present} not reached within 5s"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn verify_zone_routing_and_drain(
    admin1: &mut StrataAdminClient<tonic::transport::Channel>,
    n1: &RunningNode,
    n2: &RunningNode,
) {
    let route = wait_for_route_zone(admin1, "az-b", true).await;
    assert_eq!(route.owner_zone, "az-a");
    assert_eq!(route.replica_addrs.len(), route.replica_zones.len());
    assert!(route.replica_zones.iter().any(|z| z == "az-a"));
    assert!(route.replica_zones.iter().any(|z| z == "az-b"));

    let mut cfg = ClientConfig::new(format!("http://{}", n1.local_addr()));
    cfg.zone = Some("az-b".into());
    cfg.validate_on_start = false;
    let client = StrataClient::connect(cfg).await.unwrap();
    let ks = KeyspaceRef::new("default", "catalog");
    let table = client.refresh_routing(&ks, None).await.unwrap();
    let entry = &table.partitions[0];
    let n2_addr = format!("http://{}", n2.local_addr());
    let n1_addr = format!("http://{}", n1.local_addr());
    assert_eq!(
        entry.preferred_endpoint(Some(ReadMode::Eventual), Some("az-b")),
        Some(n2_addr.as_str())
    );
    assert_eq!(
        entry.preferred_endpoint(Some(ReadMode::Eventual), Some("az-a")),
        Some(n1_addr.as_str())
    );
    assert_eq!(
        entry.preferred_endpoint(Some(ReadMode::Linearizable), Some("az-b")),
        Some(n1_addr.as_str())
    );

    let got = client
        .get(
            &ks,
            &[
                KeyElement::String("t3".into()),
                KeyElement::String("k3".into()),
            ],
            Some(ReadMode::Eventual),
        )
        .await
        .unwrap()
        .expect("EVENTUAL client get routed to warm follower");
    assert!(std::str::from_utf8(&got.json).unwrap().contains("three"));

    let mut admin2 = StrataAdminClient::connect(format!("http://{}", n2.local_addr()))
        .await
        .unwrap();
    admin2
        .drain_node(v1::DrainNodeRequest {
            node_id: "n2".into(),
            drain: true,
            reason: "test drain warm follower".into(),
        })
        .await
        .unwrap();
    assert_eq!(n2.context().warm_follower_count().await, 0);
    assert_eq!(n2.context().ready_warm_follower_count().await, 0);
    let _ = wait_for_route_zone(admin1, "az-b", false).await;
}

#[tokio::test]
async fn warm_follower_mixed_owned_and_warm_eventual_scan_after_split() {
    let dir = tempfile::tempdir().unwrap();
    let n1 = RunningNode::start(memory_object_cfg(
        dir.path(),
        "n1",
        "az-a",
        "0000000000000001",
    ))
    .await
    .unwrap();
    let n2 = RunningNode::start(memory_object_cfg(
        dir.path(),
        "n2",
        "az-b",
        "0000000000000002",
    ))
    .await
    .unwrap();
    let mut admin1 = StrataAdminClient::connect(format!("http://{}", n1.local_addr()))
        .await
        .unwrap();
    let mut data1 = StrataDataClient::connect(format!("http://{}", n1.local_addr()))
        .await
        .unwrap();
    let mut data2 = StrataDataClient::connect(format!("http://{}", n2.local_addr()))
        .await
        .unwrap();

    admin1
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(catalog_spec()),
            if_not_exists: true,
        })
        .await
        .unwrap();
    put_doc(&mut data1, "a-tenant", "k1", r#"{"side":"left"}"#).await;
    put_doc(&mut data1, "z-tenant", "k2", r#"{"side":"right"}"#).await;

    // Trigger split on n1 so left stays on n1 and right is assigned to n2.
    let policy = strata_node::ops::AutoSplitPolicy {
        max_partition_bytes: 1,
        max_sst_count: 1,
        ..Default::default()
    };
    let split = n1.context().run_auto_split_once(&policy).await.unwrap();
    assert_eq!(split.len(), 1);
    assert!(n2.context().adopt_assigned_partitions_once().await.unwrap() >= 1);

    // n2 now owns the right child and warm-follows the left child on n1.
    let followed = n2.context().reconcile_warm_followers_once().await.unwrap();
    assert_eq!(followed, 1);

    let any_pattern = any_two_level_pattern();
    // Wait for n2's warm follower on the left child to catch up, then scan ALL keys EVENTUAL on n2!
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(resp) = data2
            .scan(v1::ScanRequest {
                keyspace: Some(ks_ref("catalog")),
                pattern: Some(any_pattern.clone()),
                limit: 0,
                include_metrics: true,
                consistency: v1::ReadConsistency::Eventual as i32,
                ..Default::default()
            })
            .await
        {
            let body = resp.into_inner();
            if body.documents.len() == 2 {
                assert_eq!(body.metrics.unwrap().docs_returned, 2);
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "mixed owned+warm EVENTUAL scan on n2 did not return both partitions within 5s"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Linearizable Scan on n2 MUST still redirect (n2 only owns right child, not left child).
    let lin_scan = data2
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("catalog")),
            pattern: Some(any_pattern),
            limit: 10,
            consistency: v1::ReadConsistency::Linearizable as i32,
            ..Default::default()
        })
        .await
        .expect_err("linearizable scan on partial owner must return MOVED");
    assert_eq!(lin_scan.code(), tonic::Code::FailedPrecondition);

    let _ = n1.shutdown().await;
    let _ = n2.shutdown().await;
}
