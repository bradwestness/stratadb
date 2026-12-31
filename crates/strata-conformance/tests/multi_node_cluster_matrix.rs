//! 2-node multi-zone cluster conformance matrix (`specs/conformance.md`):
//! - `TP`: `Object`, `MemoryObject`, and `Full` tier profiles + cross-AZ placement
//! - `SP`: Dynamic partition split + `GrpcFaultProxy` chaos + `scan_all_partitions_with_metrics`
//!   + `snapshot_with_handoff` + split-lineage `FeedSubscription`
//! - `FO`: Multi-zone `DrainNode` + node shutdown failover with transparent client recovery
//! - `IX`: `Local` and `Global` secondary indexes + `StrataClient::index_scan`.

use std::path::Path;
use std::time::{Duration, Instant};

use bytes::Bytes;
use strata_conformance::{GrpcFaultProxy, ProxyFault};
use strata_node::NodeConfig;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, LogAdapterKind, LogDeviceConfig, NetworkConfig,
    PrimaryStoreConfig, ServerConfig, SubstrateSection,
};
use strata_server::runtime::RunningNode;
use stratadb_client::{
    ClientConfig, ClientFeedImageMode, ClientIndexScope, ClientIndexState, ClientKeyLevelKind,
    ClientTierProfile, FeedItemEvent, FeedStartMode, IndexKeyLevelSpec, IndexScanOptions,
    IndexSpec, KeyElement, KeyLevelSpec, KeyPattern, KeyspaceRef, KeyspaceSpec, OnPositionExpired,
    PatternElem, PutOptions, ReadMode, ScanOptions, StrataClient,
};
use tempfile::TempDir;

fn cluster_node_cfg(
    dir: &Path,
    node_id: &str,
    zone: &str,
    partition_id: &str,
    profile: strata_node::TierProfile,
) -> ServerConfig {
    let log = (profile == strata_node::TierProfile::Full).then(|| LogDeviceConfig {
        adapter: LogAdapterKind::LocalFile,
        path: dir.join(format!("wal-{node_id}")),
    });
    ServerConfig {
        node: NodeConfig {
            node_id: node_id.to_owned(),
            zone: zone.to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: profile,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: dir.join("store"),
            }),
            secondary: None,
            log,
        },
        network: NetworkConfig {
            listen_addr: "127.0.0.1:0".to_owned(),
            partition_id: partition_id.to_owned(),
            ..NetworkConfig::default()
        },
        dr: strata_server::config::DrConfig::default(),
    }
}

fn str_level(name: &str) -> KeyLevelSpec {
    KeyLevelSpec {
        name: name.to_owned(),
        level_type: ClientKeyLevelKind::String,
    }
}

fn idx_level(name: &str, expr: &str) -> IndexKeyLevelSpec {
    IndexKeyLevelSpec {
        name: name.to_owned(),
        level_type: ClientKeyLevelKind::String,
        source_expr: expr.to_owned(),
    }
}

fn two_level_spec(
    ks: &KeyspaceRef,
    profile: ClientTierProfile,
    indexes: Vec<IndexSpec>,
) -> KeyspaceSpec {
    KeyspaceSpec {
        keyspace: ks.clone(),
        tier_profile: profile,
        key_levels: vec![str_level("tenant"), str_level("id")],
        group_depth: 1,
        feed_images: ClientFeedImageMode::NewAndOld,
        default_ttl_seconds: None,
        indexes,
        max_group_bytes: None,
    }
}

fn str_key(a: &str, b: &str) -> Vec<KeyElement> {
    vec![
        KeyElement::String(a.to_owned()),
        KeyElement::String(b.to_owned()),
    ]
}

async fn put_json(client: &StrataClient, ks: &KeyspaceRef, a: &str, b: &str, body: &str) {
    client
        .put(
            ks,
            &str_key(a, b),
            Bytes::from(body.to_owned()),
            PutOptions::default(),
        )
        .await
        .expect("put");
}

async fn start_two_zone_full_cluster(dir: &Path) -> (RunningNode, RunningNode) {
    let n1 = RunningNode::start(cluster_node_cfg(
        dir,
        "mz-n1",
        "az-a",
        "0000000000000001",
        strata_node::TierProfile::Full,
    ))
    .await
    .expect("start n1");
    let n2 = RunningNode::start(cluster_node_cfg(
        dir,
        "mz-n2",
        "az-b",
        "0000000000000002",
        strata_node::TierProfile::Full,
    ))
    .await
    .expect("start n2");
    let _ = n1.context().refresh_discovered_peers_once().await.unwrap();
    let _ = n2.context().refresh_discovered_peers_once().await.unwrap();
    (n1, n2)
}

fn catalog_indexes() -> Vec<IndexSpec> {
    vec![
        IndexSpec {
            name: "by_status_local".to_owned(),
            scope: ClientIndexScope::Local,
            key_levels: vec![
                idx_level("tenant", "$key.tenant"),
                idx_level("status", "$.status"),
            ],
            state: ClientIndexState::Active,
        },
        IndexSpec {
            name: "by_brand_global".to_owned(),
            scope: ClientIndexScope::Global,
            key_levels: vec![idx_level("brand", "$.brand")],
            state: ClientIndexState::Building,
        },
    ]
}

async fn verify_tier_profiles(client: &StrataClient) {
    for (name, profile) in [
        ("tp_obj", ClientTierProfile::Object),
        ("tp_mem", ClientTierProfile::MemoryObject),
        ("tp_full", ClientTierProfile::Full),
    ] {
        let ks = KeyspaceRef::new("default", name);
        let created = client
            .create_keyspace(&two_level_spec(&ks, profile, vec![]), true)
            .await
            .expect("create tier-profile keyspace");
        assert!(created, "expected {name} to be newly created");
        assert_eq!(
            client
                .describe_keyspace(&ks)
                .await
                .expect("describe")
                .tier_profile,
            profile
        );
        put_json(client, &ks, "t1", "k1", r#"{"ok":true}"#).await;
        let got = client
            .get(&ks, &str_key("t1", "k1"), Some(ReadMode::Eventual))
            .await
            .expect("get on tier profile");
        assert!(got.is_some(), "missing doc on profile {name}");
    }
    let full_route = client
        .refresh_routing(&KeyspaceRef::new("default", "tp_full"), None)
        .await
        .expect("routing for tp_full");
    assert_eq!(full_route.partitions.len(), 1);
    assert!(
        !full_route.partitions[0].replica_addrs.is_empty(),
        "expected cross-AZ replica on 2-zone Full cluster: {full_route:?}"
    );
}

#[tokio::test]
async fn tp_and_ix_multi_zone_profiles_and_secondary_indexes_work_end_to_end() {
    let dir = TempDir::new().expect("tempdir");
    let (n1, n2) = start_two_zone_full_cluster(dir.path()).await;

    let mut cfg = ClientConfig::new(n1.endpoint_uri());
    cfg.additional_endpoints.push(n2.endpoint_uri());
    cfg.zone = Some("az-b".to_owned());
    let client = StrataClient::connect(cfg).await.expect("connect client");

    verify_tier_profiles(&client).await;

    let ix_ks = KeyspaceRef::new("default", "catalog_ix");
    client
        .create_keyspace(
            &two_level_spec(&ix_ks, ClientTierProfile::Full, catalog_indexes()),
            true,
        )
        .await
        .expect("create indexed keyspace");

    for (tenant, id, brand, status) in [
        ("acme", "sku-1", "sony", "active"),
        ("acme", "sku-2", "bose", "paused"),
        ("beta", "sku-3", "sony", "active"),
    ] {
        put_json(
            &client,
            &ix_ks,
            tenant,
            id,
            &format!(r#"{{"brand":"{brand}","status":"{status}"}}"#),
        )
        .await;
    }

    let local_pat = KeyPattern(vec![
        PatternElem::Eq(KeyElement::String("acme".to_owned())),
        PatternElem::Eq(KeyElement::String("active".to_owned())),
    ]);
    let local_docs = client
        .index_scan(
            &ix_ks,
            "by_status_local",
            &local_pat,
            IndexScanOptions::default(),
        )
        .await
        .expect("local index scan");
    assert_eq!(local_docs.len(), 1);
    assert_eq!(local_docs[0].key, str_key("acme", "sku-1"));

    n1.context()
        .run_index_maintenance_once()
        .await
        .expect("n1 index maintenance");
    n2.context()
        .run_index_maintenance_once()
        .await
        .expect("n2 index maintenance");
    let global_pat = KeyPattern(vec![PatternElem::Eq(KeyElement::String("sony".to_owned()))]);
    let global_docs = client
        .index_scan(
            &ix_ks,
            "by_brand_global",
            &global_pat,
            IndexScanOptions::default(),
        )
        .await
        .expect("global index scan");
    assert_eq!(
        global_docs.len(),
        2,
        "expected 2 sony docs via global index"
    );

    n2.shutdown().await.expect("shutdown n2");
    n1.shutdown().await.expect("shutdown n1");
}

async fn verify_post_split_feed(client: &StrataClient, ks: &KeyspaceRef, expected_count: usize) {
    client
        .ensure_consumer(ks, "cg_sp", "conformance")
        .await
        .expect("ensure consumer");
    let mut sub = client
        .subscribe(
            ks,
            "cg_sp",
            FeedStartMode::Beginning,
            OnPositionExpired::Stop,
            32,
        )
        .await
        .expect("subscribe across split");
    let mut seen_keys = std::collections::BTreeSet::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while seen_keys.len() < expected_count && Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), sub.next_event()).await {
            Ok(Ok(Some(FeedItemEvent::Change(ev)))) => {
                seen_keys.insert(ev.key);
            }
            Ok(Ok(Some(_))) | Err(_) => {}
            Ok(Ok(None)) => break,
            Ok(Err(err)) => panic!("unexpected feed error across split: {err}"),
        }
    }
    assert_eq!(
        seen_keys.len(),
        expected_count,
        "feed across split missed keys: {seen_keys:?}"
    );
}

#[tokio::test]
async fn sp_split_through_grpc_fault_proxy_preserves_scans_snapshots_and_feed() {
    let dir = TempDir::new().expect("tempdir");
    let (n1, n2) = start_two_zone_full_cluster(dir.path()).await;
    let proxy = GrpcFaultProxy::start(n1.local_addr())
        .await
        .expect("start gRPC fault proxy");

    let mut cfg = ClientConfig::new(proxy.base_url());
    cfg.additional_endpoints.push(n2.endpoint_uri());
    let client = StrataClient::connect(cfg).await.expect("connect");

    let ks = KeyspaceRef::new("default", "split_sp");
    client
        .create_keyspace(&two_level_spec(&ks, ClientTierProfile::Full, vec![]), true)
        .await
        .expect("create split_sp");

    for (tenant, id) in [("a", "1"), ("b", "2"), ("m", "3"), ("z", "4")] {
        put_json(
            &client,
            &ks,
            tenant,
            id,
            &format!(r#"{{"tenant":"{tenant}","id":"{id}"}}"#),
        )
        .await;
    }

    let initial = client
        .refresh_routing(&ks, None)
        .await
        .expect("initial routing");
    let parent_pid = initial.partitions[0].partition_id.clone();

    let mut admin = StrataAdminClient::connect(n1.endpoint_uri())
        .await
        .expect("admin connect");
    let split = admin
        .split_partition(v1::SplitPartitionRequest {
            keyspace: Some(v1::KeyspaceRef {
                namespace: ks.namespace.clone(),
                keyspace: ks.keyspace.clone(),
            }),
            partition_id: parent_pid.clone(),
            left_child_id: format!("{parent_pid}_l"),
            right_child_id: format!("{parent_pid}_r"),
            split_key: None,
        })
        .await
        .expect("split_partition")
        .into_inner();
    assert!(split.routing_version >= 2);

    // Inject transient 503 fault right after split to verify client follows MOVED + retries cleanly.
    proxy.push_fault(ProxyFault::InjectStatus {
        http_status: 503,
        code: "Unavailable".to_owned(),
        reason: "POST_SPLIT_CHAOS".to_owned(),
        retry_after_ms: Some(10),
    });
    let put_out = client
        .put(
            &ks,
            &str_key("y", "5"),
            Bytes::from_static(br#"{"tenant":"y","id":"5"}"#),
            PutOptions::default(),
        )
        .await
        .expect("post-split put after chaos");
    assert!(
        put_out.attempts >= 2 && proxy.stats().faults_injected >= 1,
        "expected post-split chaos retry: attempts={}, faults={}",
        put_out.attempts,
        proxy.stats().faults_injected
    );

    let all_pat = KeyPattern(vec![PatternElem::Any, PatternElem::Any]);
    let scan_page = client
        .scan_all_partitions_with_metrics(
            &ks,
            &all_pat,
            ScanOptions {
                limit: 50,
                populate_metrics: true,
                ..ScanOptions::default()
            },
        )
        .await
        .expect("multi-partition scan");
    assert_eq!(scan_page.documents.len(), 5);
    assert!(scan_page.metrics.is_some());

    let snap = client
        .snapshot_with_handoff(&ks, 10)
        .await
        .expect("snapshot across split");
    assert_eq!(snap.documents.len(), 5);

    verify_post_split_feed(&client, &ks, 5).await;

    proxy.shutdown().await;
    n2.shutdown().await.expect("shutdown n2");
    n1.shutdown().await.expect("shutdown n1");
}

#[tokio::test]
async fn fo_stateless_drain_and_shutdown_fails_over_cleanly_to_surviving_zone() {
    let dir = TempDir::new().expect("tempdir");
    let n1 = RunningNode::start(cluster_node_cfg(
        dir.path(),
        "fo-n1",
        "az-a",
        "0000000000000001",
        strata_node::TierProfile::MemoryObject,
    ))
    .await
    .expect("start fo-n1");
    let n2 = RunningNode::start(cluster_node_cfg(
        dir.path(),
        "fo-n2",
        "az-b",
        "0000000000000002",
        strata_node::TierProfile::MemoryObject,
    ))
    .await
    .expect("start fo-n2");
    let _ = n1.context().refresh_discovered_peers_once().await.unwrap();
    let _ = n2.context().refresh_discovered_peers_once().await.unwrap();

    let mut cfg = ClientConfig::new(n1.endpoint_uri());
    cfg.additional_endpoints.push(n2.endpoint_uri());
    let client = StrataClient::connect(cfg).await.expect("connect");

    let ks = KeyspaceRef::new("default", "failover_fo");
    client
        .create_keyspace(
            &two_level_spec(&ks, ClientTierProfile::MemoryObject, vec![]),
            true,
        )
        .await
        .expect("create failover_fo");
    put_json(&client, &ks, "acct", "before-fo", r#"{"phase":"before"}"#).await;

    // Gracefully drain node 1 (zero-fence cooperative handoff to node 2) and shut it down.
    let mut admin1 = StrataAdminClient::connect(n1.endpoint_uri())
        .await
        .expect("admin1");
    let drain_resp = admin1
        .drain_node(v1::DrainNodeRequest {
            node_id: "fo-n1".to_owned(),
            drain: true,
            reason: "conformance-fo-failover".to_owned(),
        })
        .await
        .expect("drain_node")
        .into_inner();
    assert!(drain_resp.draining);
    n1.shutdown().await.expect("shutdown fo-n1");

    // Ensure node 2 has adopted the stateless partition and serves reads + new writes.
    let _ = n2.context().adopt_assigned_partitions_once().await;
    let _ = n2.context().run_stateless_failover_once().await;
    let doc = client
        .get(
            &ks,
            &str_key("acct", "before-fo"),
            Some(ReadMode::Linearizable),
        )
        .await
        .expect("linearizable read after failover");
    assert!(doc.is_some(), "committed doc lost across failover");

    put_json(&client, &ks, "acct", "after-fo", r#"{"phase":"after"}"#).await;
    let after = client
        .get(
            &ks,
            &str_key("acct", "after-fo"),
            Some(ReadMode::Linearizable),
        )
        .await
        .expect("read post-failover write");
    assert!(after.is_some());

    n2.shutdown().await.expect("shutdown fo-n2");
}
