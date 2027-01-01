//! Live 3-store integration tests for automated 3rd-region CAS witness-lease failover:
//! 1. Active Region A (`gen-1`) mirrors to Standby Region B and renews `dr/lease.json` on Witness C.
//!    When Region A shuts down (simulated outage), Standby Region B (`auto_promote = true`)
//!    detects lease expiry, CAS-claims `gen-2`, promotes its bucket automatically, and boots
//!    a newly Active Region B node serving all Region A documents with `Linearizable` consistency.
//! 2. When an Active node's witness lease is superseded in Region C, the primary immediately
//!    self-fences writes with `FAILED_PRECONDITION` (`REGION_FROZEN`) and exposes
//!    `strata_dr_witness_lease_held 0` + `strata_dr_frozen 1` on `/metrics`.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::path::Path;
use std::time::{Duration, Instant};

use bytes::Bytes;
use strata_host::FilesystemObjectStore;
use strata_node::dr::{DR_WITNESS_LEASE_PATH, RegionState, WitnessLease, load_region_dr_state};
use strata_node::{NodeConfig, TierProfile};
use strata_proto::decode_error_detail;
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, PrimaryStoreConfig, SubstrateSection,
};
use strata_server::{DrConfig, DrRole, DrWitnessConfig, NetworkConfig, RunningNode, ServerConfig};
use strata_substrate::{ObjectPath, ObjectStore, PutMode};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tonic::Code;

const PID: &str = "0000000000000001";

fn str_key(parts: &[&str]) -> v1::TupleKey {
    v1::TupleKey {
        components: parts
            .iter()
            .map(|s| v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue((*s).to_owned())),
            })
            .collect(),
    }
}

fn ks_ref() -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: "default".to_owned(),
        keyspace: "default".to_owned(),
    }
}

fn fs_store(path: &Path) -> PrimaryStoreConfig {
    PrimaryStoreConfig::Filesystem(FilesystemConfig {
        adapter: FilesystemTag::Filesystem,
        path: path.to_path_buf(),
    })
}

fn witness_cfg(
    witness_dir: &Path,
    region_id: &str,
    auto_promote: bool,
    owner: Option<&str>,
) -> DrWitnessConfig {
    DrWitnessConfig {
        store: fs_store(witness_dir),
        region_id: region_id.to_owned(),
        lease_ttl_ms: 800,
        renew_interval_ms: 100,
        safety_margin_ms: 250,
        takeover_grace_ms: 150,
        auto_promote,
        target_owner_node_id: owner.map(str::to_owned),
        new_replicas: owner.map_or_default(|o| BTreeSet::from([o.to_owned()])),
    }
}

fn active_with_witness(
    node_id: &str,
    zone: &str,
    primary: &Path,
    secondary: Option<&Path>,
    witness: Option<DrWitnessConfig>,
    generation: u64,
) -> ServerConfig {
    ServerConfig {
        node: NodeConfig {
            node_id: node_id.to_owned(),
            zone: zone.to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: TierProfile::MemoryObject,
        },
        substrate: SubstrateSection {
            primary: fs_store(primary),
            secondary: secondary.map(fs_store),
            log: None,
        },
        network: NetworkConfig {
            listen_addr: "127.0.0.1:0".to_owned(),
            http_listen_addr: Some("127.0.0.1:0".to_owned()),
            partition_id: PID.to_owned(),
            ..NetworkConfig::default()
        },
        dr: DrConfig {
            role: DrRole::Active,
            generation: NonZeroU64::new(generation).unwrap(),
            mirror_reconcile_interval_secs: 60,
            mirror_debounce_ms: 25,
            witness: witness.map(Box::new),
            ..DrConfig::default()
        },
    }
}

fn replica_with_witness(
    node_id: &str,
    zone: &str,
    bucket: &Path,
    witness: DrWitnessConfig,
) -> ServerConfig {
    ServerConfig {
        node: NodeConfig {
            node_id: node_id.to_owned(),
            zone: zone.to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: TierProfile::Object,
        },
        substrate: SubstrateSection {
            primary: fs_store(bucket),
            secondary: None,
            log: None,
        },
        network: NetworkConfig {
            listen_addr: "127.0.0.1:0".to_owned(),
            http_listen_addr: Some("127.0.0.1:0".to_owned()),
            partition_id: PID.to_owned(),
            ..NetworkConfig::default()
        },
        dr: DrConfig {
            role: DrRole::ReadReplica,
            generation: NonZeroU64::MIN,
            replica_poll_interval_ms: 40,
            witness: Some(Box::new(witness)),
            ..DrConfig::default()
        },
    }
}

async fn http_get(addr: std::net::SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.expect("connect http");
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.expect("write http");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read http");
    String::from_utf8_lossy(&buf).into_owned()
}

#[tokio::test]
async fn standby_auto_promotes_on_witness_lease_expiry_and_serves_linearizable_reads() {
    let dir = TempDir::new().expect("tempdir");
    let store_a = dir.path().join("region-a");
    let store_b = dir.path().join("region-b");
    let store_w = dir.path().join("region-c-witness");
    for d in [&store_a, &store_b, &store_w] {
        std::fs::create_dir_all(d).expect("mkdir");
    }

    let active_a = RunningNode::start(active_with_witness(
        "active-a",
        "us-east-1",
        &store_a,
        Some(&store_b),
        Some(witness_cfg(&store_w, "us-east-1", false, None)),
        1,
    ))
    .await
    .expect("start active A");
    let replica_b = RunningNode::start(replica_with_witness(
        "replica-b",
        "eu-west-1",
        &store_b,
        witness_cfg(&store_w, "eu-west-1", true, Some("active-b")),
    ))
    .await
    .expect("start standby B");

    let metrics_a = http_get(active_a.http_addr().expect("http A"), "/metrics").await;
    assert!(metrics_a.contains(r#"strata_dr_witness_lease_held{node_id="active-a"} 1"#));
    let html_a = http_get(active_a.http_addr().expect("http A"), "/").await;
    assert!(html_a.contains("Disaster Recovery"));

    let mut data_a = StrataDataClient::connect(active_a.endpoint_uri())
        .await
        .expect("data A");
    data_a
        .put(v1::PutRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&["order", "101"])),
            json: Bytes::from_static(br#"{"total":99}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect("put order/101 on A");

    // Wait for standby B to receive and apply order/101 before simulating Region A outage.
    let mut data_b_ro = StrataDataClient::connect(replica_b.endpoint_uri())
        .await
        .expect("data replica B");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let got = data_b_ro
            .get(v1::GetRequest {
                keyspace: Some(ks_ref()),
                key: Some(str_key(&["order", "101"])),
                consistency: v1::ReadConsistency::Eventual as i32,
                ..v1::GetRequest::default()
            })
            .await
            .expect("get on standby B")
            .into_inner();
        if got.document.is_some() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "standby B did not mirror order/101"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Simulate total Region A outage: shut down active_a so witness lease expires!
    active_a.shutdown().await.expect("shutdown active A");

    wait_for_auto_promotion_and_verify_b(&store_b, &store_w, replica_b).await;
}

async fn wait_for_auto_promotion_and_verify_b(
    store_b: &Path,
    store_w: &Path,
    replica_b: RunningNode,
) {
    // Poll Region B's bucket until witness_runtime automatically promotes it to gen-2!
    let fs_b = FilesystemObjectStore::open(store_b).expect("open store_b");
    let promo_deadline = Instant::now() + Duration::from_secs(8);
    loop {
        if let Ok(Some((st, _))) = load_region_dr_state(&fs_b).await
            && st.role == RegionState::Active
            && st.generation == 2
        {
            break;
        }
        assert!(
            Instant::now() < promo_deadline,
            "standby B did not auto-promote after witness lease expiry"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let metrics_b = http_get(replica_b.http_addr().expect("http B"), "/metrics").await;
    assert!(
        metrics_b.contains(r#"strata_dr_witness_auto_promotions_total{node_id="replica-b"} 1"#)
    );
    replica_b.shutdown().await.expect("shutdown replica B");

    // Boot promoted Active Region B on gen-2 and verify Linearizable read of order/101!
    let active_b = RunningNode::start(active_with_witness(
        "active-b",
        "eu-west-1",
        store_b,
        None,
        Some(witness_cfg(store_w, "eu-west-1", false, None)),
        2,
    ))
    .await
    .expect("start promoted active B");
    let mut data_b = StrataDataClient::connect(active_b.endpoint_uri())
        .await
        .expect("data active B");
    let got = data_b
        .get(v1::GetRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&["order", "101"])),
            consistency: v1::ReadConsistency::Linearizable as i32,
            ..v1::GetRequest::default()
        })
        .await
        .expect("linearizable get on promoted B")
        .into_inner();
    assert_eq!(
        got.document.expect("order/101 exists").json,
        Bytes::from_static(br#"{"total":99}"#)
    );
    active_b.shutdown().await.expect("shutdown active B");
}

#[tokio::test]
async fn active_primary_self_fences_immediately_when_witness_lease_is_superseded() {
    let dir = TempDir::new().expect("tempdir");
    let store_a = dir.path().join("region-a");
    let store_w = dir.path().join("region-c-witness");
    std::fs::create_dir_all(&store_a).expect("mkdir a");
    std::fs::create_dir_all(&store_w).expect("mkdir w");

    let active_a = RunningNode::start(active_with_witness(
        "active-a",
        "us-east-1",
        &store_a,
        None,
        Some(witness_cfg(&store_w, "us-east-1", false, None)),
        1,
    ))
    .await
    .expect("start active A");

    let mut data_a = StrataDataClient::connect(active_a.endpoint_uri())
        .await
        .expect("data A");
    data_a
        .put(v1::PutRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&["k", "before"])),
            json: Bytes::from_static(br#"{"ok":true}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect("write succeeds while holding witness lease");

    // Another region supersedes dr/lease.json at generation 2 in the witness store.
    let fs_w = FilesystemObjectStore::open(&store_w).expect("open witness");
    let path = ObjectPath::parse(DR_WITNESS_LEASE_PATH).expect("lease path");
    let cur = fs_w.get(&path, None).await.expect("read lease");
    let superseded = WitnessLease {
        active_region_id: "eu-west-1".to_owned(),
        generation: 2,
        holder_node_id: "active-b".to_owned(),
        lease_epoch: 99,
        renewed_at_us: u64::MAX / 2,
        expires_at_us: u64::MAX / 2 + 30_000_000,
        ttl_us: 30_000_000,
        active_region_endpoint: None,
    };
    let _ = fs_w
        .put(
            &path,
            Bytes::from(serde_json::to_vec(&superseded).unwrap()),
            PutMode::Update(cur.token),
        )
        .await
        .expect("supersede witness lease");

    // Wait until active_a detects supersession and trips its local REGION_FROZEN fence!
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let res = data_a
            .put(v1::PutRequest {
                keyspace: Some(ks_ref()),
                key: Some(str_key(&["k", "after"])),
                json: Bytes::from_static(br#"{"ok":false}"#),
                ..v1::PutRequest::default()
            })
            .await;
        if let Err(status) = res {
            assert_eq!(status.code(), Code::FailedPrecondition);
            let detail = decode_error_detail(status.details()).expect("error detail");
            assert_eq!(detail.info.expect("info").reason, "REGION_FROZEN");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "active A did not self-fence after witness supersession"
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    let metrics = http_get(active_a.http_addr().expect("http A"), "/metrics").await;
    assert!(metrics.contains(r#"strata_dr_witness_lease_held{node_id="active-a"} 0"#));
    assert!(metrics.contains(r#"strata_dr_frozen{node_id="active-a"} 1"#));
    active_a.shutdown().await.expect("shutdown active A");
}
