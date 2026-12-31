//! Live 2-node integration test for event-driven DR mirroring + cross-region read replicas:
//! - Active Region A (`MemoryObject` with `[substrate.secondary]` -> Region B bucket)
//! - Standby Region B (`[dr].role = "read-replica"` tailing Region B bucket strictly read-only)
//! - Verifies zero writes to Region B by the replica, event-driven mirror flush (without waiting
//!   for full-bucket `LIST` reconciliation), local `Eventual` `Get`/`GetMany`/`Scan`, fail-closed
//!   `READ_ONLY_REPLICA` rejections with `active_region_endpoint` on writes & `Linearizable` reads,
//!   `/readyz` + Prometheus DR metrics, and bounded-staleness `REPLICA_STALE` enforcement.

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
use tokio_stream::StreamExt;
use tonic::Code;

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

fn active_region_a_cfg(store_a: &Path, store_b: &Path) -> ServerConfig {
    ServerConfig {
        node: NodeConfig {
            node_id: "active-a".to_owned(),
            zone: "us-east-1a".to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: TierProfile::MemoryObject,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: store_a.to_path_buf(),
            }),
            secondary: Some(PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: store_b.to_path_buf(),
            })),
            log: None,
        },
        network: NetworkConfig {
            listen_addr: "127.0.0.1:0".to_owned(),
            http_listen_addr: Some("127.0.0.1:0".to_owned()),
            partition_id: "0000000000000001".to_owned(),
            ..NetworkConfig::default()
        },
        dr: DrConfig {
            role: DrRole::Active,
            // Long reconcile interval proves replication was driven by the event notifier, not LIST polling.
            mirror_reconcile_interval_secs: 300,
            mirror_debounce_ms: 40,
            ..DrConfig::default()
        },
    }
}

fn replica_region_b_cfg(
    node_id: &str,
    store_b: &Path,
    active_hint: &str,
    default_max_staleness_ms: Option<u64>,
) -> ServerConfig {
    ServerConfig {
        node: NodeConfig {
            node_id: node_id.to_owned(),
            zone: "eu-west-1a".to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: TierProfile::Object,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: store_b.to_path_buf(),
            }),
            secondary: None,
            log: None,
        },
        network: NetworkConfig {
            listen_addr: "127.0.0.1:0".to_owned(),
            http_listen_addr: Some("127.0.0.1:0".to_owned()),
            partition_id: "0000000000000001".to_owned(),
            ..NetworkConfig::default()
        },
        dr: DrConfig {
            role: DrRole::ReadReplica,
            active_region_endpoint: Some(active_hint.to_owned()),
            replica_poll_interval_ms: 50,
            default_max_staleness_ms,
            ..DrConfig::default()
        },
    }
}

async fn http_get(addr: std::net::SocketAddr, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect http");
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.expect("write http");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read http");
    let text = String::from_utf8_lossy(&buf).into_owned();
    let status = text
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    (status, text)
}

fn assert_read_only_status(status: &tonic::Status, expected_hint: &str) {
    assert_eq!(status.code(), Code::FailedPrecondition, "status={status:?}");
    let detail = decode_error_detail(status.details()).expect("decode ErrorDetail");
    let info = detail.info.expect("ErrorInfo");
    assert_eq!(info.reason, "READ_ONLY_REPLICA");
    assert_eq!(
        info.metadata
            .get("active_region_endpoint")
            .map(String::as_str),
        Some(expected_hint)
    );
}

async fn wait_for_replica_convergence(client_b: &mut StrataDataClient<tonic::transport::Channel>) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let got_beta = client_b
            .get(v1::GetRequest {
                keyspace: Some(ks_ref()),
                key: Some(str_key(&["beta", "3"])),
                consistency: v1::ReadConsistency::Eventual as i32,
                ..v1::GetRequest::default()
            })
            .await
            .expect("eventual get on B")
            .into_inner();
        let got_deleted = client_b
            .get(v1::GetRequest {
                keyspace: Some(ks_ref()),
                key: Some(str_key(&["acme", "2"])),
                consistency: v1::ReadConsistency::Eventual as i32,
                ..v1::GetRequest::default()
            })
            .await
            .expect("eventual get deleted on B")
            .into_inner();
        if got_beta.document.is_some()
            && got_deleted.document.is_none()
            && got_beta.read_position >= 4
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for Region B read replica to converge via event-driven mirror"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn verify_replica_queries_and_rejections(
    client_b: &mut StrataDataClient<tonic::transport::Channel>,
    active_hint: &str,
) {
    let mut gm_stream = client_b
        .get_many(v1::GetManyRequest {
            keyspace: Some(ks_ref()),
            keys: vec![str_key(&["acme", "1"]), str_key(&["beta", "3"])],
            consistency: v1::ReadConsistency::Eventual as i32,
            filter_cel: Some("doc.n >= 3".to_owned()),
        })
        .await
        .expect("get_many on B")
        .into_inner();
    let mut gm_items = Vec::new();
    while let Some(item) = gm_stream.next().await {
        gm_items.push(item.expect("gm item"));
    }
    assert_eq!(gm_items.len(), 2);
    assert!(gm_items[0].document.is_none());
    assert!(gm_items[1].document.is_some());

    let scan = client_b
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref()),
            pattern: Some(v1::KeyPattern {
                components: vec![v1::KeyComponentMatcher {
                    matcher: Some(v1::key_component_matcher::Matcher::Exact(v1::KeyValue {
                        value: Some(v1::key_value::Value::StringValue("acme".to_owned())),
                    })),
                }],
            }),
            limit: 10,
            consistency: v1::ReadConsistency::Eventual as i32,
            filter_cel: Some(r#"doc.tier == "gold""#.to_owned()),
            ..v1::ScanRequest::default()
        })
        .await
        .expect("scan on B")
        .into_inner();
    assert_eq!(scan.documents.len(), 1);

    let put_err = client_b
        .put(v1::PutRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&["acme", "blocked"])),
            json: Bytes::from_static(br#"{"x":1}"#),
            ..v1::PutRequest::default()
        })
        .await
        .unwrap_err();
    assert_read_only_status(&put_err, active_hint);

    let del_err = client_b
        .delete(v1::DeleteRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&["acme", "1"])),
            ..v1::DeleteRequest::default()
        })
        .await
        .unwrap_err();
    assert_read_only_status(&del_err, active_hint);

    let lin_err = client_b
        .get(v1::GetRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&["acme", "1"])),
            consistency: v1::ReadConsistency::Linearizable as i32,
            ..v1::GetRequest::default()
        })
        .await
        .unwrap_err();
    assert_read_only_status(&lin_err, active_hint);

    let as_of_err = client_b
        .get(v1::GetRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&["acme", "1"])),
            as_of_micros: Some(1_000_000),
            consistency: v1::ReadConsistency::Eventual as i32,
        })
        .await
        .unwrap_err();
    assert_read_only_status(&as_of_err, active_hint);

    let idx_err = client_b
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref()),
            pattern: Some(v1::KeyPattern {
                components: vec![v1::KeyComponentMatcher {
                    matcher: Some(v1::key_component_matcher::Matcher::Any(true)),
                }],
            }),
            index_hint: Some("by_tier".to_owned()),
            consistency: v1::ReadConsistency::Eventual as i32,
            ..v1::ScanRequest::default()
        })
        .await
        .unwrap_err();
    assert_read_only_status(&idx_err, active_hint);
}

async fn verify_strict_staleness_rejection(store_b: &Path, active_hint: &str) {
    let strict_b = RunningNode::start(replica_region_b_cfg(
        "dr-replica-strict",
        store_b,
        active_hint,
        Some(1),
    ))
    .await
    .expect("start strict read replica");
    let mut client_strict = StrataDataClient::connect(strict_b.endpoint_uri())
        .await
        .expect("connect strict B");
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        match client_strict
            .get(v1::GetRequest {
                keyspace: Some(ks_ref()),
                key: Some(str_key(&["acme", "1"])),
                consistency: v1::ReadConsistency::Eventual as i32,
                ..v1::GetRequest::default()
            })
            .await
        {
            Err(status) if status.code() == Code::FailedPrecondition => {
                let detail = decode_error_detail(status.details()).expect("detail");
                assert_eq!(detail.info.expect("info").reason, "REPLICA_STALE");
                break;
            }
            _ => {
                assert!(
                    Instant::now() < deadline,
                    "expected REPLICA_STALE rejection"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    strict_b.shutdown().await.expect("shutdown strict B");
}

#[tokio::test]
async fn live_event_driven_mirror_and_cross_region_read_replica() {
    let dir = TempDir::new().expect("tempdir");
    let store_a = dir.path().join("region-a-bucket");
    let store_b = dir.path().join("region-b-bucket");
    std::fs::create_dir_all(&store_a).expect("mkdir a");
    std::fs::create_dir_all(&store_b).expect("mkdir b");

    let active_a = RunningNode::start(active_region_a_cfg(&store_a, &store_b))
        .await
        .expect("start active region A");
    let active_hint = active_a.endpoint_uri();
    let replica_b = RunningNode::start(replica_region_b_cfg(
        "dr-replica-b",
        &store_b,
        &active_hint,
        None,
    ))
    .await
    .expect("start read replica B");

    assert!(
        !store_b.join("cluster").exists(),
        "read replica must not write cluster/nodes/* to Region B bucket"
    );

    let mut client_a = StrataDataClient::connect(active_a.endpoint_uri())
        .await
        .expect("connect A");
    for (k, body) in [
        (&["acme", "1"][..], br#"{"tier":"gold","n":1}"#.as_slice()),
        (&["acme", "2"][..], br#"{"tier":"silver","n":2}"#.as_slice()),
        (&["beta", "3"][..], br#"{"tier":"gold","n":3}"#.as_slice()),
    ] {
        client_a
            .put(v1::PutRequest {
                keyspace: Some(ks_ref()),
                key: Some(str_key(k)),
                json: Bytes::copy_from_slice(body),
                ..v1::PutRequest::default()
            })
            .await
            .expect("put on A");
    }
    client_a
        .delete(v1::DeleteRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&["acme", "2"])),
            ..v1::DeleteRequest::default()
        })
        .await
        .expect("delete on A");

    let mut client_b = StrataDataClient::connect(replica_b.endpoint_uri())
        .await
        .expect("connect B");
    wait_for_replica_convergence(&mut client_b).await;
    verify_replica_queries_and_rejections(&mut client_b, &active_hint).await;

    // Verify mutating StrataAdmin RPCs fail closed on the read replica (never touch Region B).
    let mut admin_b = StrataAdminClient::connect(replica_b.endpoint_uri())
        .await
        .expect("connect admin B");
    let admin_err = admin_b
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(v1::KeyspaceSpec {
                keyspace: Some(v1::KeyspaceRef {
                    namespace: "default".to_owned(),
                    keyspace: "blocked_ks".to_owned(),
                }),
                ..v1::KeyspaceSpec::default()
            }),
            if_not_exists: false,
        })
        .await
        .unwrap_err();
    assert_read_only_status(&admin_err, &active_hint);

    let (status_b, _) = http_get(replica_b.http_addr().expect("http B"), "/readyz").await;
    assert_eq!(status_b, 200);
    let (_, metrics_b) = http_get(replica_b.http_addr().expect("http B"), "/metrics").await;
    assert!(metrics_b.contains(r#"strata_dr_role{node_id="dr-replica-b"} 1"#));
    assert!(metrics_b.contains(r#"strata_replica_lag_seconds{node_id="dr-replica-b"}"#));
    assert!(metrics_b.contains(r#"strata_replica_applied_position{node_id="dr-replica-b"}"#));

    let (_, metrics_a) = http_get(active_a.http_addr().expect("http A"), "/metrics").await;
    assert!(metrics_a.contains(r#"strata_dr_role{node_id="active-a"} 0"#));
    assert!(
        active_a
            .context()
            .metrics
            .dr
            .snapshot()
            .mirror_event_flushes
            >= 1,
        "expected event-driven DR mirror flush without waiting 300s for LIST reconciliation"
    );

    verify_strict_staleness_rejection(&store_b, &active_hint).await;
    replica_b.shutdown().await.expect("shutdown B");
    active_a.shutdown().await.expect("shutdown A");
}
