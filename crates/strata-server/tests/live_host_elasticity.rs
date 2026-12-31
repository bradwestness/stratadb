//! Live multi-pod stateless (`object` / `memory-object`) KEDA host elasticity integration tests:
//! auto-split + right-child adoption, live zero-fence rebalancing, graceful `DrainNode`
//! (handoff to peer, scale-to-0 fold, and `drain=false` re-activation), background failover
//! watchdog for OOM-killed pods, and KEDA Prometheus/OTLP metrics.

use std::num::NonZeroU64;
use std::path::Path;

use bytes::Bytes;
use strata_node::NodeConfig;
use strata_node::catalog::load_latest_routing;
use strata_node::coord::liveness_path;
use strata_node::ops::AutoSplitPolicy;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, NetworkConfig, PrimaryStoreConfig, ServerConfig,
    SubstrateSection,
};
use strata_server::observability::render_prometheus;
use strata_server::runtime::RunningNode;
use strata_substrate::{Env, ObjectStore};

fn stateless_cfg(dir: &Path, node_id: &str, zone: &str, partition_id: &str) -> ServerConfig {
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

fn keyspace_spec(ks: &str) -> v1::KeyspaceSpec {
    v1::KeyspaceSpec {
        keyspace: Some(ks_ref(ks)),
        tier_profile: v1::TierProfile::Object as i32,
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

async fn put_doc(
    data: &mut StrataDataClient<tonic::transport::Channel>,
    ks: &str,
    tenant: &str,
    id: &str,
    payload: &str,
) {
    let resp = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref(ks)),
            key: Some(tuple_key(&[tenant, id])),
            json: Bytes::from(payload.as_bytes().to_vec()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.achieved_durability, v1::Durability::Archived as i32);
}

async fn get_doc_json(
    data: &mut StrataDataClient<tonic::transport::Channel>,
    ks: &str,
    tenant: &str,
    id: &str,
) -> Option<String> {
    let resp = data
        .get(v1::GetRequest {
            keyspace: Some(ks_ref(ks)),
            key: Some(tuple_key(&[tenant, id])),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    resp.document
        .map(|d| String::from_utf8(d.json.to_vec()).unwrap())
}

#[tokio::test]
async fn two_pod_stateless_auto_split_adoption_rebalance_and_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let n1 = RunningNode::start(stateless_cfg(dir.path(), "n1", "az-a", "0000000000000001"))
        .await
        .unwrap();
    let n2 = RunningNode::start(stateless_cfg(dir.path(), "n2", "az-b", "0000000000000002"))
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
            spec: Some(keyspace_spec("orders")),
            if_not_exists: true,
        })
        .await
        .unwrap();
    for (t, id) in [
        ("alpha", "1"),
        ("bravo", "2"),
        ("charlie", "3"),
        ("delta", "4"),
        ("echo", "5"),
        ("foxtrot", "6"),
    ] {
        put_doc(&mut data1, "orders", t, id, &format!(r#"{{"t":"{t}"}}"#)).await;
    }

    // Verify KEDA Prometheus metrics expose owned partitions + write QPS + upload lag.
    let prom = render_prometheus(n1.context());
    assert!(prom.contains("strata_owned_partitions{node_id=\"n1\",zone=\"az-a\"} 2"));
    assert!(prom.contains("strata_partition_write_qps{node_id=\"n1\",partition_id="));
    assert!(prom.contains("strata_upload_lag_ms{partition_id="));

    // Trigger auto-split on n1 with a tiny live_bytes threshold; n2 should be picked for right child.
    let policy = AutoSplitPolicy {
        max_partition_bytes: 1,
        max_sst_count: 100,
        max_write_qps: 100_000,
        min_hot_duration_ms: 60_000,
        cooldown_ms: 60_000,
    };
    let split_parents = n1.context().run_auto_split_once(&policy).await.unwrap();
    assert_eq!(split_parents.len(), 1);

    let (routing, _) = load_latest_routing(
        n1.context().env.primary_store(),
        NonZeroU64::MIN,
        "default",
        "orders",
    )
    .await
    .unwrap();
    let active_parts: Vec<_> = routing.partitions.iter().filter(|p| !p.sealed).collect();
    assert_eq!(active_parts.len(), 2);
    assert_eq!(active_parts[0].owner, "n1");
    assert_eq!(active_parts[1].owner, "n2");

    // n2 adopts its newly assigned right child partition and serves reads + new writes.
    let adopted = n2.context().adopt_assigned_partitions_once().await.unwrap();
    assert!(adopted >= 1);
    assert_eq!(
        get_doc_json(&mut data1, "orders", "alpha", "1")
            .await
            .as_deref(),
        Some(r#"{"t":"alpha"}"#)
    );
    assert_eq!(
        get_doc_json(&mut data2, "orders", "foxtrot", "6")
            .await
            .as_deref(),
        Some(r#"{"t":"foxtrot"}"#)
    );
    put_doc(&mut data2, "orders", "zulu", "9", r#"{"t":"zulu"}"#).await;
    assert_eq!(
        get_doc_json(&mut data2, "orders", "zulu", "9")
            .await
            .as_deref(),
        Some(r#"{"t":"zulu"}"#)
    );

    verify_rebalance_across_two_pods(&n1, &n2, &mut admin1, &mut data1).await;

    let _ = n1.shutdown().await;
    let _ = n2.shutdown().await;
}

async fn verify_rebalance_across_two_pods(
    n1: &RunningNode,
    n2: &RunningNode,
    admin1: &mut StrataAdminClient<tonic::transport::Channel>,
    data1: &mut StrataDataClient<tonic::transport::Channel>,
) {
    // Create two more keyspaces on n1 so n1 owns 3 catalog partitions vs n2's 1 -> imbalance = 2.
    for ks in ["events", "audit"] {
        admin1
            .create_keyspace(v1::CreateKeyspaceRequest {
                spec: Some(keyspace_spec(ks)),
                if_not_exists: true,
            })
            .await
            .unwrap();
        put_doc(data1, ks, "t1", "1", &format!(r#"{{"ks":"{ks}"}}"#)).await;
    }

    let plan = n1
        .context()
        .run_rebalance_once(2)
        .await
        .unwrap()
        .expect("rebalance plan executed from n1 -> n2");
    assert_eq!(plan.from_owner, "n1");
    assert_eq!(plan.to_owner, "n2");
    assert!(n2.context().adopt_assigned_partitions_once().await.unwrap() >= 1);

    // Find a catalog keyspace still hosted on n1 and verify it accepts writes cleanly
    // (confirming zero STFN fence on n1's shared canonical stream!).
    let mut remaining_ks = None;
    for ks in ["orders", "events", "audit"] {
        let (rt, _) = load_latest_routing(
            n1.context().env.primary_store(),
            NonZeroU64::MIN,
            "default",
            ks,
        )
        .await
        .unwrap();
        if rt.partitions.iter().any(|p| !p.sealed && p.owner == "n1") {
            remaining_ks = Some(ks);
            break;
        }
    }
    let remaining_ks =
        remaining_ks.expect("n1 still owns sibling catalog partitions after rebalance");
    put_doc(
        data1,
        remaining_ks,
        "alpha",
        "2",
        r#"{"after":"rebalance"}"#,
    )
    .await;
    assert_eq!(
        get_doc_json(data1, remaining_ks, "alpha", "2")
            .await
            .as_deref(),
        Some(r#"{"after":"rebalance"}"#)
    );
}

#[tokio::test]
async fn stateless_drain_handoff_scale_to_zero_and_undrain() {
    let dir = tempfile::tempdir().unwrap();
    let n1 = RunningNode::start(stateless_cfg(dir.path(), "n1", "az-a", "0000000000000001"))
        .await
        .unwrap();
    let n2 = RunningNode::start(stateless_cfg(dir.path(), "n2", "az-b", "0000000000000002"))
        .await
        .unwrap();
    let mut admin1 = StrataAdminClient::connect(format!("http://{}", n1.local_addr()))
        .await
        .unwrap();
    let mut admin2 = StrataAdminClient::connect(format!("http://{}", n2.local_addr()))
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
            spec: Some(keyspace_spec("orders")),
            if_not_exists: true,
        })
        .await
        .unwrap();
    put_doc(&mut data1, "orders", "t1", "1", r#"{"step":"on-n1"}"#).await;

    // Drain n1 -> hands off orders to surviving peer n2 via zero-fence SST fold + head/routing CAS.
    let drain_resp = admin1
        .drain_node(v1::DrainNodeRequest {
            node_id: "n1".into(),
            drain: true,
            reason: "keda scale-in".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(drain_resp.draining);

    assert!(n2.context().adopt_assigned_partitions_once().await.unwrap() >= 1);
    assert_eq!(
        get_doc_json(&mut data2, "orders", "t1", "1")
            .await
            .as_deref(),
        Some(r#"{"step":"on-n1"}"#)
    );
    put_doc(&mut data2, "orders", "t2", "2", r#"{"step":"on-n2"}"#).await;

    // Shut down n1 and remove its liveness so n2 has 0 surviving peers -> scale-to-0 fold.
    let n1_live_path = liveness_path("n1").unwrap();
    let _ = n1.shutdown().await;
    let _ = n2.context().env.primary_store().delete(&n1_live_path).await;

    let drain2 = admin2
        .drain_node(v1::DrainNodeRequest {
            node_id: "n2".into(),
            drain: true,
            reason: "scale-to-zero".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(drain2.draining);

    // Undrain n2 -> re-activates assigned partitions from folded SST without data loss.
    let undrain2 = admin2
        .drain_node(v1::DrainNodeRequest {
            node_id: "n2".into(),
            drain: false,
            reason: "scale-from-zero".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!undrain2.draining);

    assert_eq!(
        get_doc_json(&mut data2, "orders", "t1", "1")
            .await
            .as_deref(),
        Some(r#"{"step":"on-n1"}"#)
    );
    assert_eq!(
        get_doc_json(&mut data2, "orders", "t2", "2")
            .await
            .as_deref(),
        Some(r#"{"step":"on-n2"}"#)
    );

    let _ = n2.shutdown().await;
}

#[tokio::test]
async fn stateless_background_failover_takes_over_dead_owner() {
    let dir = tempfile::tempdir().unwrap();
    let n1 = RunningNode::start(stateless_cfg(dir.path(), "n1", "az-a", "0000000000000001"))
        .await
        .unwrap();
    let n2 = RunningNode::start(stateless_cfg(dir.path(), "n2", "az-b", "0000000000000002"))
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
            spec: Some(keyspace_spec("orders")),
            if_not_exists: true,
        })
        .await
        .unwrap();
    put_doc(&mut data1, "orders", "t1", "1", r#"{"alive":"yes"}"#).await;

    // Simulate OOM-kill of n1 + liveness expiry without calling DrainNode.
    let n1_live_path = liveness_path("n1").unwrap();
    let _ = n1.shutdown().await;
    n2.context()
        .env
        .primary_store()
        .delete(&n1_live_path)
        .await
        .unwrap();

    let taken = n2.context().run_stateless_failover_once().await.unwrap();
    assert_ne!(taken.len(), 0);

    assert_eq!(
        get_doc_json(&mut data2, "orders", "t1", "1")
            .await
            .as_deref(),
        Some(r#"{"alive":"yes"}"#)
    );
    put_doc(&mut data2, "orders", "t2", "2", r#"{"after":"failover"}"#).await;
    assert_eq!(
        get_doc_json(&mut data2, "orders", "t2", "2")
            .await
            .as_deref(),
        Some(r#"{"after":"failover"}"#)
    );

    let _ = n2.shutdown().await;
}
