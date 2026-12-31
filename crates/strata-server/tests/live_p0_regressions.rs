//! Live gRPC regression tests for replica eventual Scan/GetMany fail-closed behavior,
//! stepped-down owner eventual routing, and versioned/cross-node keyspace drop cache convergence.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use strata_node::coord::{HeadCasOutcome, cas_update_head, load_head};
use strata_node::doc::{DocStoreConfig, PartitionDocumentStore};
use strata_node::repl::{PartitionOwner, ReconfigPolicy};
use strata_node::{NodeConfig, TierProfile};
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::RunningNode;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, LogAdapterKind, LogDeviceConfig, NetworkConfig,
    PrimaryStoreConfig, ServerConfig, SubstrateSection, dev_config,
};
use strata_substrate::Env;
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

async fn take_over_and_regrow(successor: &RunningNode, previous_owner: &RunningNode) {
    let env = successor.env().as_ref();
    let primary = env.primary_store();
    let (head, token) = load_head(primary, "p0").await.expect("load head");
    let node_id = &successor.context().node_id;
    let boot = env.local_node_epoch(node_id).expect("boot");
    let claimed = head
        .next_takeover_with_node_epoch(node_id, boot.get(), head.write_nonce.wrapping_add(1), None)
        .expect("next_takeover");
    let HeadCasOutcome::Committed {
        head: claimed,
        token,
    } = cas_update_head(primary, &token, &claimed)
        .await
        .expect("cas")
    else {
        panic!("takeover claim conflicted");
    };
    let replica = Arc::clone(successor.context().replica.as_ref().expect("replica"));
    let mut owner = PartitionOwner::new(node_id.clone(), claimed, token, replica).expect("owner");
    owner.recover_and_activate(env).await.expect("activate");
    let learner = &previous_owner.context().node_id;
    assert!(owner.add_learner(env, learner).await.expect("add learner"));
    let progress = owner
        .catch_up_learner(env, learner, &ReconfigPolicy::default())
        .await
        .expect("catchup");
    assert!(progress.ready_to_promote);
    owner.promote_learner(env, learner).await.expect("promote");
    let store = PartitionDocumentStore::open_recovered(owner, DocStoreConfig::default())
        .await
        .expect("open store");
    successor.context().set_owner_store(store).await;
}

#[tokio::test]
async fn unapplied_follower_eventual_scan_and_get_many_fail_closed() {
    let dir = TempDir::new().expect("tempdir");
    let (obj_dir, j2_dir) = (dir.path().join("objects"), dir.path().join("j2"));
    std::fs::create_dir_all(&obj_dir).expect("mkdir obj");
    std::fs::create_dir_all(&j2_dir).expect("mkdir j2");

    // Start follower n2 BEFORE owner n1 exists, so n2 has applied.position == 0.
    let l1 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("l1");
    let l2 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("l2");
    let (a1, a2) = (l1.local_addr().expect("a1"), l2.local_addr().expect("a2"));
    let cfg_n2 = ServerConfig {
        node: NodeConfig {
            node_id: "n2".to_owned(),
            zone: "az-b".to_owned(),
            default_profile: TierProfile::Full,
            multi_zone: false,
            allow_volatile_log: false,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: obj_dir,
            }),
            secondary: None,
            log: Some(LogDeviceConfig {
                adapter: LogAdapterKind::LocalFile,
                path: j2_dir,
            }),
        },
        network: NetworkConfig {
            listen_addr: a2.to_string(),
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
    let n2 = RunningNode::start_with_listener(cfg_n2, l2)
        .await
        .expect("start unapplied follower");
    let mut data2 = StrataDataClient::connect(n2.endpoint_uri())
        .await
        .expect("connect n2");

    let scan_err = data2
        .scan(v1::ScanRequest {
            keyspace: Some(default_ks()),
            pattern: Some(any_pattern()),
            consistency: v1::ReadConsistency::Eventual as i32,
            limit: 10,
            ..v1::ScanRequest::default()
        })
        .await
        .expect_err("unapplied follower Scan(Eventual) must return UNAVAILABLE");
    assert_eq!(scan_err.code(), Code::Unavailable);

    let gm_err = data2
        .get_many(v1::GetManyRequest {
            keyspace: Some(default_ks()),
            keys: vec![str_key(&["k", "1"])],
            consistency: v1::ReadConsistency::Eventual as i32,
            ..v1::GetManyRequest::default()
        })
        .await
        .expect_err("unapplied follower GetMany(Eventual) must return UNAVAILABLE");
    assert_eq!(gm_err.code(), Code::Unavailable);
    drop(l1);
    n2.shutdown().await.expect("shutdown n2");
}

#[tokio::test]
async fn stepped_down_owner_eventual_scan_and_get_many_follow_replica_view() {
    let (_dir2, n1, n2) = start_two_node_cluster().await;
    let mut data1 = StrataDataClient::connect(n1.endpoint_uri())
        .await
        .expect("d1");
    let mut data2 = StrataDataClient::connect(n2.endpoint_uri())
        .await
        .expect("d2");
    data1
        .put(v1::PutRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["demote", "k1"])),
            json: Bytes::from_static(br#"{"v":1}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect("put before failover");

    take_over_and_regrow(&n2, &n1).await;

    data2
        .put(v1::PutRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["demote", "k1"])),
            json: Bytes::from_static(br#"{"v":2}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect("put after failover");

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(resp) = data1
            .scan(v1::ScanRequest {
                keyspace: Some(default_ks()),
                pattern: Some(any_pattern()),
                consistency: v1::ReadConsistency::Eventual as i32,
                limit: 10,
                ..v1::ScanRequest::default()
            })
            .await
            && resp
                .into_inner()
                .documents
                .iter()
                .any(|d| d.json.as_ref() == br#"{"v":2}"#)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "stepped-down owner n1 Eventual Scan stayed pinned on stale pre-failover owner store"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let mut gm = data1
        .get_many(v1::GetManyRequest {
            keyspace: Some(default_ks()),
            keys: vec![str_key(&["demote", "k1"])],
            consistency: v1::ReadConsistency::Eventual as i32,
            ..v1::GetManyRequest::default()
        })
        .await
        .expect("demoted GetMany(Eventual)")
        .into_inner();
    let item = gm
        .next()
        .await
        .expect("item")
        .expect("ok")
        .document
        .expect("doc");
    assert_eq!(item.json.as_ref(), br#"{"v":2}"#);

    n1.shutdown().await.expect("shutdown n1");
    n2.shutdown().await.expect("shutdown n2");
}

#[tokio::test]
async fn keyspace_drop_cache_converges_across_nodes_and_apply_schema_drop() {
    let (_dir, n1, n2) = start_two_node_cluster().await;
    let mut admin1 = StrataAdminClient::connect(n1.endpoint_uri())
        .await
        .expect("a1");
    let mut data1 = StrataDataClient::connect(n1.endpoint_uri())
        .await
        .expect("d1");
    let mut data2 = StrataDataClient::connect(n2.endpoint_uri())
        .await
        .expect("d2");

    admin1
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
                ..v1::KeyspaceSpec::default()
            }),
            if_not_exists: true,
        })
        .await
        .expect("create keyspace");

    let key = str_key(&["g", "1"]);
    data1
        .put(v1::PutRequest {
            keyspace: Some(default_ks()),
            key: Some(key.clone()),
            json: Bytes::from_static(br#"{"ok":true}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect("seed put");

    // Drop via ApplySchema on n1: MUST update n1 immediately AND converge to follower n2.
    admin1
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "default".to_owned(),
            keyspaces: Vec::new(),
            drop_keyspaces: vec!["default".to_owned()],
            drop_grace_seconds: Some(3600),
            ..v1::ApplySchemaRequest::default()
        })
        .await
        .expect("apply_schema drop");

    let n1_err = data1
        .get(v1::GetRequest {
            keyspace: Some(default_ks()),
            key: Some(key.clone()),
            consistency: v1::ReadConsistency::Eventual as i32,
            as_of_micros: None,
        })
        .await
        .expect_err("ApplySchema drop must immediately block Eventual Get on n1");
    assert_eq!(n1_err.code(), Code::NotFound);

    // Follower n2 refreshes drop cache in background and blocks Eventual Get with NOT_FOUND.
    poll_eventual_get(&mut data2, &key, false, "cross-node drop").await;
    admin1
        .undrop_keyspace(v1::UndropKeyspaceRequest {
            keyspace: Some(default_ks()),
        })
        .await
        .expect("undrop");
    poll_eventual_get(&mut data2, &key, true, "cross-node undrop").await;

    n1.shutdown().await.expect("shutdown n1");
    n2.shutdown().await.expect("shutdown n2");
}

async fn poll_eventual_get(
    client: &mut StrataDataClient<tonic::transport::Channel>,
    key: &v1::TupleKey,
    expect_ok: bool,
    label: &str,
) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let res = client
            .get(v1::GetRequest {
                keyspace: Some(default_ks()),
                key: Some(key.clone()),
                consistency: v1::ReadConsistency::Eventual as i32,
                as_of_micros: None,
            })
            .await;
        let matched = if expect_ok {
            res.is_ok()
        } else {
            matches!(res, Err(status) if status.code() == Code::NotFound)
        };
        if matched {
            return;
        }
        assert!(Instant::now() < deadline, "drop cache timed out: {label}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn restarted_node_loads_dropped_keyspace_state_for_eventual_get() {
    let dir_restart = TempDir::new().expect("tempdir");
    let make_restart_cfg = || {
        let mut cfg = dev_config(
            "restart-drop".into(),
            "local".into(),
            dir_restart.path(),
            false,
        );
        "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
        cfg
    };
    let node_a = RunningNode::start(make_restart_cfg())
        .await
        .expect("start a");
    let mut adm_a = StrataAdminClient::connect(node_a.endpoint_uri())
        .await
        .expect("adm_a");
    adm_a
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(v1::KeyspaceSpec {
                keyspace: Some(default_ks()),
                tier_profile: v1::TierProfile::Full as i32,
                key_levels: vec![v1::KeyLevelSpec {
                    name: "id".to_owned(),
                    level_type: v1::KeyLevelType::String as i32,
                }],
                ..v1::KeyspaceSpec::default()
            }),
            if_not_exists: true,
        })
        .await
        .expect("create ks");
    adm_a
        .drop_keyspace(v1::DropKeyspaceRequest {
            keyspace: Some(default_ks()),
            grace_period_seconds: Some(3600),
        })
        .await
        .expect("drop ks");
    node_a.shutdown().await.expect("shutdown a");

    let node_b = RunningNode::start(make_restart_cfg())
        .await
        .expect("restart b");
    let mut data_b = StrataDataClient::connect(node_b.endpoint_uri())
        .await
        .expect("data_b");
    let restarted_err = data_b
        .get(v1::GetRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["k1"])),
            consistency: v1::ReadConsistency::Eventual as i32,
            as_of_micros: None,
        })
        .await
        .expect_err("restarted node must block Eventual Get on already-dropped keyspace");
    assert_eq!(restarted_err.code(), Code::NotFound);
    node_b.shutdown().await.expect("shutdown b");
}
