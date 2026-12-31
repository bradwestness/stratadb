//! Live 2-region gRPC integration test for DR failover & planned RPO-0 switchover orchestration:
//! - Active Region A (`gen-1`) -> `GetDrStatus` -> `FreezeRegion(flush_mirror = true)`
//! - Verifies frozen Region A rejects writes with `FAILED_PRECONDITION` (`REGION_FROZEN`) and
//!   exposes `strata_dr_frozen 1` on `/metrics`
//! - Calls `PromoteRegion` (`dry_run = true`, then `dry_run = false`) on Standby Region B
//! - Boots a newly Active Region B node on `gen-2` (with reverse mirroring `B -> A`): verifies
//!   all Region A docs are immediately readable via `Linearizable` `Get`, writes a new doc on
//!   Region B, and verifies a demoted Region A `ReadReplica` on `gen-2` tails it via reverse mirror!

use std::num::NonZeroU64;
use std::path::Path;
use std::time::{Duration, Instant};

use bytes::Bytes;
use strata_node::{NodeConfig, TierProfile};
use strata_proto::decode_error_detail;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, PrimaryStoreConfig, SubstrateSection,
};
use strata_server::{DrConfig, DrRole, NetworkConfig, RunningNode, ServerConfig};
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

fn active_cfg(
    node_id: &str,
    zone: &str,
    primary: &Path,
    secondary: &Path,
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
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: primary.to_path_buf(),
            }),
            secondary: Some(PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: secondary.to_path_buf(),
            })),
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
            mirror_debounce_ms: 30,
            ..DrConfig::default()
        },
    }
}

fn replica_cfg(node_id: &str, zone: &str, bucket: &Path, generation: u64) -> ServerConfig {
    ServerConfig {
        node: NodeConfig {
            node_id: node_id.to_owned(),
            zone: zone.to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: TierProfile::Object,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: bucket.to_path_buf(),
            }),
            secondary: None,
            log: None,
        },
        network: NetworkConfig {
            listen_addr: "127.0.0.1:0".to_owned(),
            partition_id: PID.to_owned(),
            ..NetworkConfig::default()
        },
        dr: DrConfig {
            role: DrRole::ReadReplica,
            generation: NonZeroU64::new(generation).unwrap(),
            replica_poll_interval_ms: 40,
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

async fn http_post_json(addr: std::net::SocketAddr, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect http");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.expect("write http");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read http");
    let raw = String::from_utf8_lossy(&buf).into_owned();
    let status = raw
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(0);
    let resp_body = raw.split_once("\r\n\r\n").map_or("", |(_, b)| b).to_owned();
    (status, resp_body)
}

async fn seed_region_a_and_freeze(active_a: &RunningNode) {
    let mut data_a = StrataDataClient::connect(active_a.endpoint_uri())
        .await
        .expect("data A");
    for (k, body) in [
        (&["acme", "1"][..], br#"{"v":1}"#.as_slice()),
        (&["acme", "2"][..], br#"{"v":2}"#.as_slice()),
        (&["beta", "3"][..], br#"{"v":3}"#.as_slice()),
    ] {
        data_a
            .put(v1::PutRequest {
                keyspace: Some(ks_ref()),
                key: Some(str_key(k)),
                json: Bytes::copy_from_slice(body),
                ..v1::PutRequest::default()
            })
            .await
            .expect("put on A");
    }
    data_a
        .delete(v1::DeleteRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&["acme", "2"])),
            ..v1::DeleteRequest::default()
        })
        .await
        .expect("delete on A");

    let mut admin_a = StrataAdminClient::connect(active_a.endpoint_uri())
        .await
        .expect("admin A");
    let st = admin_a
        .get_dr_status(v1::GetDrStatusRequest {})
        .await
        .expect("status A")
        .into_inner();
    assert_eq!(st.role, "active");
    assert_eq!(st.generation, 1);
    assert!(!st.frozen);

    let freeze = admin_a
        .freeze_region(v1::FreezeRegionRequest {
            region_id: "us-east-1".to_owned(),
            reason: "planned switchover".to_owned(),
            flush_mirror: true,
        })
        .await
        .expect("freeze A")
        .into_inner();
    assert_eq!(freeze.generation, 1);
    assert!(!freeze.already_frozen);

    // Subsequent writes on frozen Region A must fail closed with REGION_FROZEN.
    let err = data_a
        .put(v1::PutRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&["acme", "blocked"])),
            json: Bytes::from_static(br#"{"v":99}"#),
            ..v1::PutRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let detail = decode_error_detail(err.details()).expect("detail");
    assert_eq!(detail.info.expect("info").reason, "REGION_FROZEN");

    let metrics_a = http_get(active_a.http_addr().expect("http A"), "/metrics").await;
    assert!(metrics_a.contains(r#"strata_dr_frozen{node_id="active-a"} 1"#));
    verify_http_dr_admin_endpoints(active_a.http_addr().expect("http A")).await;

    // PromoteRegion against an Active primary node must fail closed with FAILED_PRECONDITION.
    let bad_promo = admin_a
        .promote_region(v1::PromoteRegionRequest {
            region_id: "us-east-1".to_owned(),
            target_owner_node_id: "active-a".to_owned(),
            new_replicas: vec!["active-a".to_owned()],
            active_region_endpoint: None,
            reason: "accidental promote on active".to_owned(),
            dry_run: false,
        })
        .await
        .unwrap_err();
    assert_eq!(bad_promo.code(), Code::FailedPrecondition);
}

async fn verify_http_dr_admin_endpoints(http_a: std::net::SocketAddr) {
    let (code, body) = http_post_json(http_a, "/strata.v1.StrataAdmin/GetDrStatus", "{}").await;
    assert_eq!(code, 200, "GetDrStatus HTTP body: {body}");
    let v: serde_json::Value = serde_json::from_str(&body).expect("json");
    assert_eq!(v["role"], "active");
    assert_eq!(v["frozen"], true);

    let (fcode, fbody) = http_post_json(
        http_a,
        "/strata.v1.StrataAdmin/FreezeRegion",
        r#"{"region_id":"us-east-1","reason":"http idempotent freeze","flush_mirror":false}"#,
    )
    .await;
    assert_eq!(fcode, 200, "FreezeRegion HTTP body: {fbody}");
    let fv: serde_json::Value = serde_json::from_str(&fbody).expect("json");
    assert_eq!(fv["already_frozen"], true);

    let (pcode, _) = http_post_json(
        http_a,
        "/strata.v1.StrataAdmin/PromoteRegion",
        r#"{"reason":"cannot promote active"}"#,
    )
    .await;
    assert_eq!(
        pcode, 412,
        "PromoteRegion on active must return 412 FailedPrecondition"
    );
}

async fn verify_promoted_region_b_and_reverse_mirror(store_a: &Path, store_b: &Path) {
    let active_b = RunningNode::start(active_cfg("active-b", "eu-west-1", store_b, store_a, 2))
        .await
        .expect("start promoted active B on gen-2");
    let mut data_b = StrataDataClient::connect(active_b.endpoint_uri())
        .await
        .expect("data B");

    // Promoted Region B immediately serves all Region A live documents with LINEARIZABLE consistency!
    let got_a1 = data_b
        .get(v1::GetRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&["acme", "1"])),
            consistency: v1::ReadConsistency::Linearizable as i32,
            ..v1::GetRequest::default()
        })
        .await
        .expect("get acme/1 on promoted B")
        .into_inner();
    assert!(got_a1.document.is_some());
    let got_a2 = data_b
        .get(v1::GetRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&["acme", "2"])),
            consistency: v1::ReadConsistency::Linearizable as i32,
            ..v1::GetRequest::default()
        })
        .await
        .expect("get deleted acme/2 on promoted B")
        .into_inner();
    assert!(got_a2.document.is_none());
    let beta_doc = data_b
        .get(v1::GetRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&["beta", "3"])),
            consistency: v1::ReadConsistency::Linearizable as i32,
            ..v1::GetRequest::default()
        })
        .await
        .expect("get beta/3 on promoted B")
        .into_inner();
    assert!(beta_doc.document.is_some());

    // Write a new doc on promoted Region B (gen-2) and verify reverse mirroring B -> A!
    data_b
        .put(v1::PutRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&["gamma", "4"])),
            json: Bytes::from_static(br#"{"origin":"eu-west-1"}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect("put gamma/4 on promoted B");

    let replica_a = RunningNode::start(replica_cfg("replica-a", "us-east-1", store_a, 2))
        .await
        .expect("start demoted Region A read replica on gen-2");
    let mut data_a_ro = StrataDataClient::connect(replica_a.endpoint_uri())
        .await
        .expect("data replica A");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let got = data_a_ro
            .get(v1::GetRequest {
                keyspace: Some(ks_ref()),
                key: Some(str_key(&["gamma", "4"])),
                consistency: v1::ReadConsistency::Eventual as i32,
                ..v1::GetRequest::default()
            })
            .await
            .expect("get gamma/4 on demoted A")
            .into_inner();
        if got.document.is_some() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for reverse mirror B->A on gen-2"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    replica_a.shutdown().await.expect("shutdown replica A");
    active_b.shutdown().await.expect("shutdown active B");
}

#[tokio::test]
async fn live_planned_rpo0_switchover_promotes_region_b_and_reverse_mirrors_to_a() {
    let dir = TempDir::new().expect("tempdir");
    let store_a = dir.path().join("region-a");
    let store_b = dir.path().join("region-b");
    std::fs::create_dir_all(&store_a).expect("mkdir a");
    std::fs::create_dir_all(&store_b).expect("mkdir b");

    let active_a = RunningNode::start(active_cfg("active-a", "us-east-1", &store_a, &store_b, 1))
        .await
        .expect("start active A");
    let replica_b = RunningNode::start(replica_cfg("replica-b", "eu-west-1", &store_b, 1))
        .await
        .expect("start replica B");

    seed_region_a_and_freeze(&active_a).await;

    // Wait for replica B to apply the flushed tail, then dry-run + live promote Region B!
    let mut admin_b = StrataAdminClient::connect(replica_b.endpoint_uri())
        .await
        .expect("admin B");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let st_b = admin_b
            .get_dr_status(v1::GetDrStatusRequest {})
            .await
            .expect("status B")
            .into_inner();
        if st_b.replica_applied_position >= 4 {
            break;
        }
        assert!(Instant::now() < deadline, "standby B did not converge");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let dry = admin_b
        .promote_region(v1::PromoteRegionRequest {
            region_id: "eu-west-1".to_owned(),
            target_owner_node_id: "active-b".to_owned(),
            new_replicas: vec!["active-b".to_owned()],
            active_region_endpoint: None,
            reason: "dry run check".to_owned(),
            dry_run: true,
        })
        .await
        .expect("dry promote B")
        .into_inner();
    assert!(dry.dry_run);
    assert_eq!(dry.new_generation, 2);
    assert_eq!(dry.materialized_documents, 2);

    let promo = admin_b
        .promote_region(v1::PromoteRegionRequest {
            region_id: "eu-west-1".to_owned(),
            target_owner_node_id: "active-b".to_owned(),
            new_replicas: vec!["active-b".to_owned()],
            active_region_endpoint: None,
            reason: "execute planned switchover".to_owned(),
            dry_run: false,
        })
        .await
        .expect("promote B")
        .into_inner();
    assert!(!promo.dry_run);
    assert_eq!(promo.previous_generation, 1);
    assert_eq!(promo.new_generation, 2);
    assert_eq!(promo.promoted_partitions, 1);
    assert_eq!(promo.materialized_documents, 2);

    replica_b.shutdown().await.expect("shutdown replica B");
    active_a.shutdown().await.expect("shutdown active A");

    verify_promoted_region_b_and_reverse_mirror(&store_a, &store_b).await;
}
