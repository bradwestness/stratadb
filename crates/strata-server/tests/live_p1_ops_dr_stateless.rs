//! Live integration tests for PR 5:
//! - Zero-seed `PeerDiscovery` + graceful `DrainNode` handoff + liveness `draining=true` + `/readyz` 503
//! - `[substrate.secondary]` `DualUploadMirror` + real `RestoreCluster` + real `RestoreToPoint` + `UnsafeRecover` reload
//! - Live `ApplySchema` tier-profile switching (`Full` -> `Object`)

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use strata_node::coord::{DEFAULT_LIVENESS_EXPIRY, LivenessTracker, load_head};
use strata_node::{NodeConfig, TierProfile};
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::RunningNode;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, LogAdapterKind, LogDeviceConfig, NetworkConfig,
    PrimaryStoreConfig, ServerConfig, SubstrateSection, dev_config,
};
use strata_substrate::{Env, ObjectStore};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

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

fn two_node_zero_seed_cfg(
    node_id: &str,
    zone: &str,
    store_dir: &std::path::Path,
    journal_dir: &std::path::Path,
    initial_owner: &str,
) -> ServerConfig {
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
            secondary: None,
            log: Some(LogDeviceConfig {
                adapter: LogAdapterKind::LocalFile,
                path: journal_dir.to_path_buf(),
            }),
        },
        network: NetworkConfig {
            listen_addr: "127.0.0.1:0".to_owned(),
            http_listen_addr: Some("127.0.0.1:0".to_owned()),
            peers: BTreeMap::new(),
            partition_id: "p0".to_owned(),
            namespace: "default".to_owned(),
            keyspace: "orders".to_owned(),
            replicas: BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
            initial_owner: Some(initial_owner.to_owned()),
            ..NetworkConfig::default()
        },
        dr: strata_server::DrConfig::default(),
    }
}

async fn http_status(addr: std::net::SocketAddr, path: &str) -> u16 {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.expect("write");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read");
    let text = String::from_utf8_lossy(&buf);
    text.lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0)
}

#[tokio::test]
async fn zero_seed_discovery_and_graceful_drain_handoff_updates_liveness_and_readyz() {
    let dir = TempDir::new().expect("tempdir");
    let shared_store = dir.path().join("store");
    let n2 = RunningNode::start(two_node_zero_seed_cfg(
        "n2",
        "az-b",
        &shared_store,
        &dir.path().join("j2"),
        "n1",
    ))
    .await
    .expect("start n2");
    let n1 = RunningNode::start(two_node_zero_seed_cfg(
        "n1",
        "az-a",
        &shared_store,
        &dir.path().join("j1"),
        "n1",
    ))
    .await
    .expect("start n1");

    // Zero static peers configured; discovery learns peer endpoints from cluster/nodes/*.
    assert!(
        n1.context()
            .refresh_discovered_peers_once()
            .await
            .expect("discover n1")
            >= 1
    );
    assert!(n1.env().peer_addrs().contains_key("n2"));

    let mut data1 = StrataDataClient::connect(n1.endpoint_uri())
        .await
        .expect("data1");
    data1
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "orders")),
            key: Some(str_key(&["t1", "o1"])),
            json: Bytes::from_static(br#"{"v":1}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect("replicated put via zero-seed discovery");

    let http1 = n1.http_addr().expect("http1");
    assert_eq!(http_status(http1, "/readyz").await, 200);

    // Drain n1: immediately publishes draining=true liveness, flips /readyz -> 503, hands off to n2.
    let mut admin1 = StrataAdminClient::connect(n1.endpoint_uri())
        .await
        .expect("admin1");
    let drain = admin1
        .drain_node(v1::DrainNodeRequest {
            node_id: "n1".to_owned(),
            drain: true,
            reason: "rolling upgrade".to_owned(),
        })
        .await
        .expect("drain_node")
        .into_inner();
    assert!(drain.draining);
    assert_eq!(http_status(http1, "/readyz").await, 503);

    let health = admin1
        .health(v1::HealthRequest {})
        .await
        .expect("health")
        .into_inner();
    assert!(!health.ready);

    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    tracker
        .poll_node(n1.env().primary_store(), "n1", n1.env().clock())
        .await
        .expect("poll n1 liveness");
    assert!(tracker.peer("n1").unwrap().record.capabilities.draining);

    let (head, _) = load_head(n1.env().primary_store(), "p0")
        .await
        .expect("load head after handoff");
    assert_eq!(head.owner, "n2");
    assert!(head.epoch.0 >= 2);

    n1.shutdown().await.expect("shutdown n1");
    n2.shutdown().await.expect("shutdown n2");
}

#[tokio::test]
async fn secondary_dr_mirror_restore_cluster_pitr_unsafe_recover_and_profile_switch() {
    let dir = TempDir::new().expect("tempdir");
    let primary_a = dir.path().join("primary-a");
    let secondary_dir = dir.path().join("secondary");
    let mut cfg = dev_config("dr-1".to_owned(), "az-a".to_owned(), &primary_a, false);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.substrate.secondary = Some(PrimaryStoreConfig::Filesystem(FilesystemConfig {
        adapter: FilesystemTag::Filesystem,
        path: secondary_dir.clone(),
    }));
    let node = RunningNode::start(cfg).await.expect("start dr node");
    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("admin");
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("data");

    // 1. Seed keyspace + two docs separated by cutoff timestamp for real RestoreToPoint.
    let spec = v1::KeyspaceSpec {
        keyspace: Some(ks_ref("app", "items")),
        tier_profile: v1::TierProfile::Full as i32,
        key_levels: vec![v1::KeyLevelSpec {
            name: "id".to_owned(),
            level_type: v1::KeyLevelType::String as i32,
        }],
        group_depth: 1,
        feed_images: v1::FeedImageMode::NewAndOld as i32,
        ..v1::KeyspaceSpec::default()
    };
    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(spec.clone()),
            if_not_exists: false,
        })
        .await
        .expect("create app.items");

    data.put(v1::PutRequest {
        keyspace: Some(ks_ref("default", "default")),
        key: Some(str_key(&["k1"])),
        json: Bytes::from_static(br#"{"stage":"early"}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("put k1");
    let cutoff_us = strata_substrate::Clock::wall(node.env().clock()).0;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    data.put(v1::PutRequest {
        keyspace: Some(ks_ref("default", "default")),
        key: Some(str_key(&["k2"])),
        json: Bytes::from_static(br#"{"stage":"late"}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("put k2");

    // 2. Create a target keyspace and run real RestoreToPoint writing k1 (<= cutoff) and skipping k2.
    verify_restore_to_point(&mut admin, &mut data, &spec, cutoff_us).await;

    // 3. Live tier-profile switch, DR mirror, UnsafeRecover reload, and cold RestoreCluster.
    verify_profile_switch_mirror_and_recover(
        &node,
        &mut admin,
        &mut data,
        spec,
        &dir,
        secondary_dir,
    )
    .await;
    node.shutdown().await.expect("shutdown dr-1");
}

async fn verify_restore_to_point(
    admin: &mut StrataAdminClient<tonic::transport::Channel>,
    data: &mut StrataDataClient<tonic::transport::Channel>,
    spec: &v1::KeyspaceSpec,
    cutoff_us: u64,
) {
    let mut restore_spec = spec.clone();
    restore_spec.keyspace = Some(ks_ref("app", "restored_items"));
    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(restore_spec),
            if_not_exists: false,
        })
        .await
        .expect("create app.restored_items");
    let restore_routing = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("app", "restored_items")),
            ..v1::GetRoutingRequest::default()
        })
        .await
        .expect("restore routing")
        .into_inner();
    let target_pid = restore_routing.partitions[0].partition_id.clone();

    let pitr = admin
        .restore_to_point(v1::RestoreToPointRequest {
            source_partition_id: String::new(),
            target_partition_id: target_pid,
            target_timestamp_micros: i64::try_from(cutoff_us).unwrap_or(i64::MAX),
            reason: "verify real pitr write".to_owned(),
        })
        .await
        .expect("restore_to_point")
        .into_inner();
    assert_eq!(pitr.restored_documents, 1);
    assert_eq!(pitr.skipped_after_target, 1);

    let restored_k1 = data
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("app", "restored_items")),
            key: Some(str_key(&["k1"])),
            ..v1::GetRequest::default()
        })
        .await
        .expect("get restored k1")
        .into_inner();
    assert!(restored_k1.document.is_some());
    let restored_k2 = data
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("app", "restored_items")),
            key: Some(str_key(&["k2"])),
            ..v1::GetRequest::default()
        })
        .await
        .expect("get skipped k2")
        .into_inner();
    assert!(restored_k2.document.is_none());
}

async fn verify_profile_switch_mirror_and_recover(
    node: &RunningNode,
    admin: &mut StrataAdminClient<tonic::transport::Channel>,
    data: &mut StrataDataClient<tonic::transport::Channel>,
    mut switched_spec: v1::KeyspaceSpec,
    dir: &TempDir,
    secondary_dir: std::path::PathBuf,
) {
    switched_spec.tier_profile = v1::TierProfile::Object as i32;
    let applied = admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "app".to_owned(),
            keyspaces: vec![switched_spec],
            drop_keyspaces: Vec::new(),
            dry_run: false,
            ..v1::ApplySchemaRequest::default()
        })
        .await
        .expect("apply tier_profile switch")
        .into_inner();
    assert!(applied.applied);
    let routing = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("app", "items")),
            ..v1::GetRoutingRequest::default()
        })
        .await
        .expect("routing")
        .into_inner();
    let app_pid = &routing.partitions[0].partition_id;
    let (switched_head, _) = load_head(node.env().primary_store(), app_pid)
        .await
        .expect("load switched head");
    assert_eq!(switched_head.tier_profile, TierProfile::Object);

    let mirror = node
        .context()
        .run_dr_mirror_once()
        .await
        .expect("dr mirror")
        .expect("secondary configured");
    assert_eq!(mirror.failed, 0);
    let mirrored_objects = node
        .env()
        .secondary_store()
        .expect("secondary store")
        .list(None, None)
        .await
        .expect("list secondary store");
    assert!(
        mirrored_objects.len() >= 2,
        "expected >= 2 mirrored objects in secondary store, got {} (uploaded={}, skipped_existing={})",
        mirrored_objects.len(),
        mirror.uploaded,
        mirror.skipped_existing,
    );

    let rec = admin
        .unsafe_recover(v1::UnsafeRecoverRequest {
            partition_id: String::new(),
            new_owner: "dr-1".to_owned(),
            reason: "reload after recovery".to_owned(),
        })
        .await
        .expect("unsafe_recover")
        .into_inner();
    assert_eq!(rec.new_epoch, rec.previous_epoch + 1);
    let post_put = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["k3"])),
            json: Bytes::from_static(br#"{"after_recover":true}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect("write immediately after unsafe_recover")
        .into_inner();
    assert_eq!(post_put.version.unwrap().epoch, rec.new_epoch);

    let primary_b = dir.path().join("primary-b");
    let mut cfg_b = dev_config("dr-2".to_owned(), "az-b".to_owned(), &primary_b, false);
    "127.0.0.1:0".clone_into(&mut cfg_b.network.listen_addr);
    cfg_b.substrate.secondary = Some(PrimaryStoreConfig::Filesystem(FilesystemConfig {
        adapter: FilesystemTag::Filesystem,
        path: secondary_dir,
    }));
    let node_b = RunningNode::start(cfg_b).await.expect("start dr-2");
    let mut admin_b = StrataAdminClient::connect(node_b.endpoint_uri())
        .await
        .expect("admin_b");
    let restored = admin_b
        .restore_cluster(v1::RestoreClusterRequest {
            generation: Some(1),
            dry_run: false,
            reason: "region failover restore".to_owned(),
        })
        .await
        .expect("restore_cluster from secondary")
        .into_inner();
    assert!(restored.restored_heads >= 1);
    assert!(restored.restored_schemas >= 1);
    node_b.shutdown().await.expect("shutdown dr-2");
}
