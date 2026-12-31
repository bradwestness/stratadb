//! Multi-node feed & lease conformance matrix (`specs/conformance.md`):
//! - `LS`: Multi-worker `LiveFeedProcessor` lease coordination & clean handoff
//! - `DL`: Poison dead-letter isolation while healthy messages continue processing
//! - `PE`: `PositionExpired` handling under `OnPositionExpired::Stop` vs `RestartFromEarliest`.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::{Duration, Instant};

use bytes::Bytes;
use strata_node::NodeConfig;
use strata_proto::testing::v1 as tv1;
use strata_proto::testing::v1::test_control_server::TestControl;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, LogAdapterKind, LogDeviceConfig, NetworkConfig,
    PrimaryStoreConfig, ServerConfig, SubstrateSection,
};
use strata_server::grpc::test_control::{TestControlService, TestHooksState};
use strata_server::runtime::RunningNode;
use strata_substrate::MonoTime;
use stratadb_client::{
    ClientConfig, ClientError, ClientFeedImageMode, ClientKeyLevelKind, ClientTierProfile,
    FeedItemEvent, FeedStartMode, KeyElement, KeyLevelSpec, KeyPattern, KeyspaceRef, KeyspaceSpec,
    LiveFeedProcessor, OnPositionExpired, PatternElem, PoisonPolicy, PutOptions, ScanOptions,
    StrataClient,
};
use tempfile::TempDir;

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

fn dynamic_spec(ks: &KeyspaceRef) -> KeyspaceSpec {
    KeyspaceSpec {
        keyspace: ks.clone(),
        tier_profile: ClientTierProfile::Full,
        key_levels: vec![
            KeyLevelSpec {
                name: "tenant".to_owned(),
                level_type: ClientKeyLevelKind::String,
            },
            KeyLevelSpec {
                name: "id".to_owned(),
                level_type: ClientKeyLevelKind::String,
            },
        ],
        group_depth: 1,
        feed_images: ClientFeedImageMode::NewAndOld,
        default_ttl_seconds: None,
        indexes: Vec::new(),
        max_group_bytes: None,
    }
}

fn str_key(a: &str, b: &str) -> Vec<KeyElement> {
    vec![
        KeyElement::String(a.to_owned()),
        KeyElement::String(b.to_owned()),
    ]
}

async fn seed_and_split_ls_dl_keyspace(n1_uri: String, client: &StrataClient, ks: &KeyspaceRef) {
    client
        .create_keyspace(&dynamic_spec(ks), true)
        .await
        .expect("create ks");
    for (t, id) in [("a", "ok-1"), ("b", "poison"), ("z", "ok-2")] {
        client
            .put(
                ks,
                &str_key(t, id),
                Bytes::from(format!(r#"{{"id":"{id}"}}"#)),
                PutOptions::default(),
            )
            .await
            .expect("seed");
    }
    let route = client.refresh_routing(ks, None).await.expect("routing");
    let pid = route.partitions[0].partition_id.clone();
    let mut admin = StrataAdminClient::connect(n1_uri).await.expect("admin");
    admin
        .split_partition(v1::SplitPartitionRequest {
            keyspace: Some(v1::KeyspaceRef {
                namespace: ks.namespace.clone(),
                keyspace: ks.keyspace.clone(),
            }),
            partition_id: pid.clone(),
            left_child_id: format!("{pid}_l"),
            right_child_id: format!("{pid}_r"),
            split_key: None,
        })
        .await
        .expect("split");
}

async fn poll_until_ls_dl_complete(
    p1: &mut LiveFeedProcessor,
    p2: &mut LiveFeedProcessor,
    client: &StrataClient,
    dlq_ks: &KeyspaceRef,
) -> BTreeSet<String> {
    let mut seen_set = BTreeSet::<String>::new();
    let deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < deadline {
        for proc in [&mut *p1, &mut *p2] {
            let outcome = proc
                .poll_and_process(
                    FeedStartMode::Beginning,
                    OnPositionExpired::Stop,
                    16,
                    |rec| {
                        if let Ok(key) = strata_keys::decode_tuple(&rec.source_key)
                            && let Some(KeyElement::String(id)) = key.0.last()
                        {
                            if id == "poison" {
                                return Err("simulated poison record".to_owned());
                            }
                            seen_set.insert(id.clone());
                        }
                        Ok(())
                    },
                )
                .await;
            if let Err(err) = outcome {
                assert!(
                    err.to_string().contains("simulated poison record"),
                    "unexpected LiveFeedProcessor error: {err}"
                );
            }
        }
        let dlq_now = client
            .scan_all_partitions(
                dlq_ks,
                &KeyPattern(vec![PatternElem::Any, PatternElem::Any]),
                ScanOptions {
                    limit: 20,
                    ..ScanOptions::default()
                },
            )
            .await
            .expect("scan dlq");
        if seen_set.contains("ok-1") && seen_set.contains("ok-2") && !dlq_now.is_empty() {
            return seen_set;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    seen_set
}

#[tokio::test]
async fn ls_and_dl_multi_worker_leases_and_poison_dead_letter_isolation() {
    let dir = TempDir::new().expect("tempdir");
    let n1 = RunningNode::start(full_node_cfg(
        dir.path(),
        "ls-n1",
        "az-a",
        "0000000000000001",
    ))
    .await
    .expect("start n1");
    let n2 = RunningNode::start(full_node_cfg(
        dir.path(),
        "ls-n2",
        "az-b",
        "0000000000000002",
    ))
    .await
    .expect("start n2");
    let _ = n1.context().refresh_discovered_peers_once().await.unwrap();
    let _ = n2.context().refresh_discovered_peers_once().await.unwrap();

    let mut cfg = ClientConfig::new(n1.endpoint_uri());
    cfg.additional_endpoints.push(n2.endpoint_uri());
    let client = StrataClient::connect(cfg).await.expect("connect");

    let ks = KeyspaceRef::new("default", "orders_ls_dl");
    seed_and_split_ls_dl_keyspace(n1.endpoint_uri(), &client, &ks).await;

    let reg = client
        .ensure_consumer(&ks, "cg_ls_dl", "conformance")
        .await
        .expect("ensure consumer");

    let mut p1 = LiveFeedProcessor::new(client.clone(), ks.clone(), "cg_ls_dl", "worker-1")
        .with_policy(PoisonPolicy::DeadLetter)
        .with_max_handler_attempts(2);
    let mut p2 = LiveFeedProcessor::new(client.clone(), ks.clone(), "cg_ls_dl", "worker-2")
        .with_policy(PoisonPolicy::DeadLetter)
        .with_max_handler_attempts(2);

    let _ = p1.start("conformance").await.expect("p1 start");
    let _ = p2.start("conformance").await.expect("p2 start");

    let now = MonoTime(10_000_000_000);
    let r1 = p1.rebalance_once(now).await.expect("p1 rebalance");
    let r2 = p2.rebalance_once(now).await.expect("p2 rebalance");
    assert!(
        !r1.owned_partitions.is_empty() && !r2.owned_partitions.is_empty(),
        "expected both workers to own leases: r1={r1:?}, r2={r2:?}"
    );

    let dlq_ks = KeyspaceRef::new("default", &reg.deadletter_keyspace);
    let seen_set = poll_until_ls_dl_complete(&mut p1, &mut p2, &client, &dlq_ks).await;
    assert!(seen_set.contains("ok-1"), "ok-1 missing: {seen_set:?}");
    assert!(seen_set.contains("ok-2"), "ok-2 missing: {seen_set:?}");

    let dlq_docs = client
        .scan_all_partitions(
            &dlq_ks,
            &KeyPattern(vec![PatternElem::Any, PatternElem::Any]),
            ScanOptions {
                limit: 20,
                ..ScanOptions::default()
            },
        )
        .await
        .expect("scan dlq");
    assert!(
        !dlq_docs.is_empty(),
        "expected poison record isolated in dead-letter keyspace {}",
        reg.deadletter_keyspace
    );

    p1.stop().await.expect("p1 stop");
    let takeover = p2
        .rebalance_once(MonoTime(11_000_000_000))
        .await
        .expect("p2 takeover");
    assert!(
        takeover.owned_partitions.len() >= 2,
        "expected surviving worker to take over released lease: {takeover:?}"
    );
    p2.stop().await.expect("p2 stop");

    n2.shutdown().await.expect("shutdown n2");
    n1.shutdown().await.expect("shutdown n1");
}

#[tokio::test]
async fn pe_position_expired_stop_vs_restart_from_earliest() {
    let dir = TempDir::new().expect("tempdir");
    let n1 = RunningNode::start(full_node_cfg(dir.path(), "pe-n1", "az-a", "p0"))
        .await
        .expect("start pe-n1");
    let client = StrataClient::connect(ClientConfig::new(n1.endpoint_uri()))
        .await
        .expect("connect");

    let ks = KeyspaceRef::new("default", "default");
    for i in 0..6 {
        client
            .put(
                &ks,
                &str_key("pe", &format!("k-{i}")),
                Bytes::from(format!(r#"{{"i":{i}}}"#)),
                PutOptions::default(),
            )
            .await
            .expect("put");
    }

    let hooks = TestHooksState::default();
    let tc = TestControlService::new(hooks.clone());
    tc.expire_before(tonic::Request::new(tv1::ExpireBeforeRequest {
        partition_id: "p0".to_owned(),
        min_position: 4,
    }))
    .await
    .expect("arm expire_before");
    n1.context().attach_test_hooks(hooks);

    client
        .ensure_consumer(&ks, "cg_pe", "conformance")
        .await
        .expect("ensure");
    client
        .checkpoint(&ks, "cg_pe", &[("p0".to_owned(), 1, 1)])
        .await
        .expect("checkpoint behind retention");

    let mut stop_sub = client
        .subscribe(
            &ks,
            "cg_pe",
            FeedStartMode::FromCheckpoint,
            OnPositionExpired::Stop,
            16,
        )
        .await
        .expect("subscribe stop");
    let err = tokio::time::timeout(Duration::from_secs(3), stop_sub.next_event())
        .await
        .expect("stop timeout")
        .expect_err("expected PositionExpired error");
    assert!(
        matches!(err, ClientError::PositionExpired { .. }),
        "expected ClientError::PositionExpired, got {err:?}"
    );

    let mut recover_sub = client
        .subscribe(
            &ks,
            "cg_pe",
            FeedStartMode::FromCheckpoint,
            OnPositionExpired::RestartFromEarliest,
            16,
        )
        .await
        .expect("subscribe recover");
    let mut recovered_pos: Option<u64> = None;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), recover_sub.next_event()).await {
            Ok(Ok(Some(FeedItemEvent::Change(ev)))) => {
                recovered_pos = Some(ev.position);
                break;
            }
            Ok(Ok(Some(_))) | Err(_) => {}
            Ok(Ok(None)) => break,
            Ok(Err(err)) => panic!("RestartFromEarliest returned unexpected error: {err}"),
        }
    }
    assert!(
        recovered_pos.is_some_and(|p| p >= 4),
        "RestartFromEarliest did not deliver retained change >= 4 (got {recovered_pos:?})"
    );

    n1.shutdown().await.expect("shutdown pe-n1");
}
