//! Live multi-node `Full`-profile integration tests for PR 4.1:
//! - Multi-zone `plan_initial_placement` for dynamic keyspaces (`CreateKeyspace`)
//! - Multi-partition `PeerReplicationService` (`Append`, `Probe`, `ReadIndex`, `Heartbeat`, `HeadChanged`, `FetchLog(FETCH_MODE_ALL)`)
//! - Dynamic `Full` `Durability::Archived` upload confirmation & SST fold maintenance
//! - Dynamic passive-replica `EVENTUAL` reads (`Get`, batched `GetMany`, `Scan`) & `MOVED` redirects
//! - Live `LivenessRenewer::set_degraded_owned` and cluster-wide `ArchiveTakeoverScan`.

use std::path::Path;
use std::time::{Duration, Instant};

use bytes::Bytes;
use strata_node::NodeConfig;
use strata_node::coord::LivenessTracker;
use strata_proto::peer::v1::peer_replication_client::PeerReplicationClient;
use strata_proto::peer::v1::{FetchLogRequest, FetchMode, HeadChangeReason, HeadChangedRequest};
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, LogAdapterKind, LogDeviceConfig, NetworkConfig,
    PrimaryStoreConfig, ServerConfig, SubstrateSection,
};
use strata_server::runtime::RunningNode;
use tokio_stream::StreamExt;

fn full_node_cfg(dir: &Path, node_id: &str, zone: &str, partition_id: &str) -> ServerConfig {
    ServerConfig {
        node: NodeConfig {
            node_id: node_id.to_owned(),
            zone: zone.to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: strata_node::TierProfile::Full,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: dir.join("store"),
            }),
            secondary: None,
            log: Some(LogDeviceConfig {
                adapter: LogAdapterKind::LocalFile,
                path: dir.join(format!("wal-{node_id}")),
            }),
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

fn orders_spec(ks: &str) -> v1::KeyspaceSpec {
    v1::KeyspaceSpec {
        keyspace: Some(ks_ref(ks)),
        tier_profile: v1::TierProfile::Full as i32,
        key_levels: vec![
            v1::KeyLevelSpec {
                name: "tenant".into(),
                level_type: v1::KeyLevelType::String as i32,
            },
            v1::KeyLevelSpec {
                name: "id".into(),
                level_type: v1::KeyLevelType::String as i32,
            },
        ],
        group_depth: 1,
        ..Default::default()
    }
}

#[tokio::test]
async fn multi_zone_full_dynamic_keyspace_archived_writes_passive_reads_and_fetch_all() {
    let dir = tempfile::tempdir().unwrap();
    let n1 = RunningNode::start(full_node_cfg(dir.path(), "n1", "az-a", "0000000000000001"))
        .await
        .unwrap();
    let n2 = RunningNode::start(full_node_cfg(dir.path(), "n2", "az-b", "0000000000000002"))
        .await
        .unwrap();
    let _ = n1.context().refresh_discovered_peers_once().await.unwrap();
    let _ = n2.context().refresh_discovered_peers_once().await.unwrap();

    let mut admin1 = StrataAdminClient::connect(format!("http://{}", n1.local_addr()))
        .await
        .unwrap();
    let resp = admin1
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(orders_spec("orders")),
            if_not_exists: true,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(resp.created);

    let routing = admin1
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("orders")),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let route = routing
        .partitions
        .into_iter()
        .find(|p| !p.sealed)
        .expect("active orders partition");
    // Multi-zone plan_initial_placement MUST place replicas across both az-a and az-b (RF=2).
    assert_eq!(route.replica_addrs.len(), 2);
    assert!(route.replica_zones.iter().any(|z| z == "az-a"));
    assert!(route.replica_zones.iter().any(|z| z == "az-b"));

    let (owner_node, passive_node) = if route.owner_node_id == "n1" {
        (&n1, &n2)
    } else {
        (&n2, &n1)
    };
    verify_owner_archived_writes_and_get_many(owner_node).await;
    verify_passive_eventual_reads_and_redirects(owner_node, passive_node).await;
    verify_fetch_all_fold_and_takeover_scan(owner_node, passive_node, &route).await;

    let _ = n1.shutdown().await;
    let _ = n2.shutdown().await;
}

async fn verify_owner_archived_writes_and_get_many(owner_node: &RunningNode) {
    let mut owner_data = StrataDataClient::connect(format!("http://{}", owner_node.local_addr()))
        .await
        .unwrap();
    for (idx, item) in ["o1", "o2", "o3"].iter().enumerate() {
        let put = owner_data
            .put(v1::PutRequest {
                keyspace: Some(ks_ref("orders")),
                key: Some(tuple_key(&["t1", item])),
                json: Bytes::from(format!(r#"{{"seq":{idx}}}"#)),
                durability: v1::Durability::Archived as i32,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(put.achieved_durability, v1::Durability::Archived as i32);
    }

    let mut gm = owner_data
        .get_many(v1::GetManyRequest {
            keyspace: Some(ks_ref("orders")),
            keys: vec![
                tuple_key(&["t1", "o3"]),
                tuple_key(&["t1", "missing"]),
                tuple_key(&["t1", "o1"]),
                tuple_key(&["t1", "o3"]),
            ],
            consistency: v1::ReadConsistency::Linearizable as i32,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let mut got_docs = Vec::new();
    while let Some(item) = gm.next().await {
        got_docs.push(item.unwrap());
    }
    assert_eq!(got_docs.len(), 4);
    assert!(got_docs[0].document.is_some());
    assert!(got_docs[1].document.is_none());
    assert!(got_docs[2].document.is_some());
    assert!(got_docs[3].document.is_some());
}

async fn verify_passive_eventual_reads_and_redirects(
    owner_node: &RunningNode,
    passive_node: &RunningNode,
) {
    let mut passive_data =
        StrataDataClient::connect(format!("http://{}", passive_node.local_addr()))
            .await
            .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        owner_node.context().sync_dynamic_replicas_once(false).await;
        passive_node
            .context()
            .sync_dynamic_replicas_once(false)
            .await;
        if let Ok(r) = passive_data
            .get(v1::GetRequest {
                keyspace: Some(ks_ref("orders")),
                key: Some(tuple_key(&["t1", "o2"])),
                consistency: v1::ReadConsistency::Eventual as i32,
                ..Default::default()
            })
            .await
            && r.into_inner().document.is_some()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "passive Full replica did not serve EVENTUAL read within 5s"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let scan = passive_data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("orders")),
            pattern: Some(any_two_level_pattern()),
            limit: 10,
            consistency: v1::ReadConsistency::Eventual as i32,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(scan.documents.len(), 3);

    let lin_err = passive_data
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("orders")),
            key: Some(tuple_key(&["t1", "o1"])),
            consistency: v1::ReadConsistency::Linearizable as i32,
            ..Default::default()
        })
        .await
        .expect_err("linearizable read on passive Full replica must return MOVED");
    assert_eq!(lin_err.code(), tonic::Code::FailedPrecondition);

    let put_err = passive_data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("orders")),
            key: Some(tuple_key(&["t1", "o9"])),
            json: Bytes::from_static(br#"{"bad":true}"#),
            ..Default::default()
        })
        .await
        .expect_err("Put on passive Full replica must return MOVED");
    assert_eq!(put_err.code(), tonic::Code::FailedPrecondition);
}

async fn verify_fetch_all_fold_and_takeover_scan(
    owner_node: &RunningNode,
    passive_node: &RunningNode,
    route: &v1::PartitionRoute,
) {
    let mut peer_client =
        PeerReplicationClient::connect(format!("http://{}", owner_node.local_addr()))
            .await
            .unwrap();
    let mut stream = peer_client
        .fetch_log(FetchLogRequest {
            partition_id: route.partition_id.clone(),
            from_position: 1,
            max_entries: 100,
            min_epoch: 1,
            mode: FetchMode::All as i32,
        })
        .await
        .unwrap()
        .into_inner();
    let mut fetched = 0usize;
    while let Some(chunk) = stream.next().await {
        fetched += chunk.unwrap().entries.len();
    }
    assert!(
        fetched >= 3,
        "expected >=3 entries from FETCH_MODE_ALL, got {fetched}"
    );

    let folded = owner_node
        .context()
        .run_dynamic_full_maintenance_once(true)
        .await
        .unwrap();
    assert!(folded >= 1);

    peer_client
        .head_changed(HeadChangedRequest {
            partition_id: route.partition_id.clone(),
            epoch: route.epoch,
            reason: HeadChangeReason::Handoff as i32,
        })
        .await
        .unwrap();
    owner_node.context().sync_degraded_owned_liveness().await;
    let mut tracker = LivenessTracker::default();
    let candidates = passive_node
        .context()
        .scan_cluster_archive_takeover_candidates(&mut tracker)
        .await
        .unwrap();
    assert_eq!(candidates.len(), 0);
}
