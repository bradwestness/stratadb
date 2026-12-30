//! End-to-end observability integration tests:
//! - Prometheus `GET /metrics` covering all alert/dashboard series & multi-partition gauges
//! - Auth/RBAC denial counters under live OIDC enforcement
//! - Pure-Rust OTLP/HTTP JSON metrics export to a local loopback receiver

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use serde_json::Value;
use strata_node::security::{AuthMode, JwtVerifier, OidcVerifierConfig, RbacPolicy};
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::grpc::auth::ServerAuth;
use strata_server::observability::OtlpConfig;
use strata_server::{RunningNode, dev_config};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn ks_ref(ns: &str, ks: &str) -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: ns.to_owned(),
        keyspace: ks.to_owned(),
    }
}

fn tuple_key(parts: &[&str]) -> v1::TupleKey {
    v1::TupleKey {
        components: parts
            .iter()
            .map(|p| v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue((*p).to_owned())),
            })
            .collect(),
    }
}

#[tokio::test]
async fn prometheus_metrics_expose_all_dashboard_series_and_multi_partition_gauges() {
    strata_server::security::ensure_crypto_provider();
    let dir = TempDir::new().unwrap();
    let mut cfg = dev_config("obs-node".to_owned(), "az-1".to_owned(), dir.path(), false);
    cfg.network.listen_addr = "127.0.0.1:0".to_owned();
    cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());

    let node = RunningNode::start(cfg).await.unwrap();
    let http_base = node.http_base_url().unwrap();

    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .unwrap();
    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .unwrap();

    data.put(v1::PutRequest {
        keyspace: Some(ks_ref("default", "default")),
        key: Some(tuple_key(&["item", "1"])),
        json: Bytes::from_static(br#"{"v":1}"#),
        ..v1::PutRequest::default()
    })
    .await
    .unwrap();

    let _ = data
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(tuple_key(&["item", "1"])),
            consistency: v1::ReadConsistency::Linearizable as i32,
            as_of_micros: None,
        })
        .await
        .unwrap();

    // Create a second dynamically mounted keyspace to verify multi-partition /metrics coverage.
    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(v1::KeyspaceSpec {
                keyspace: Some(ks_ref("default", "orders")),
                tier_profile: v1::TierProfile::Full as i32,
                key_levels: vec![
                    v1::KeyLevelSpec {
                        name: "bucket".to_owned(),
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
        .unwrap();

    let routing = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("default", "orders")),
            ..v1::GetRoutingRequest::default()
        })
        .await
        .unwrap()
        .into_inner();
    let orders_pid = routing.partitions[0].partition_id.clone();

    data.put(v1::PutRequest {
        keyspace: Some(ks_ref("default", "orders")),
        key: Some(tuple_key(&["west", "o-1"])),
        json: Bytes::from_static(br#"{"total":42}"#),
        ..v1::PutRequest::default()
    })
    .await
    .unwrap();

    let body = scrape_metrics(&http_base).await;
    assert_dashboard_metrics(&body, &orders_pid);

    node.shutdown().await.unwrap();
}

async fn scrape_metrics(http_base: &str) -> String {
    reqwest::Client::new()
        .get(format!("{http_base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap()
}

fn assert_dashboard_metrics(body: &str, orders_pid: &str) {
    let orders_memtable = format!("strata_memtable_bytes{{partition_id=\"{orders_pid}\"}}");
    let orders_epoch = format!("strata_partition_epoch{{partition_id=\"{orders_pid}\"}}");
    for expected in [
        "strata_node_ready{node_id=\"obs-node\",zone=\"az-1\"} 1",
        "strata_in_flight_rpcs{node_id=\"obs-node\"}",
        "strata_upload_lag_ms{partition_id=\"p0\"}",
        "strata_archive_upload_lag_seconds{node_id=\"obs-node\",partition_id=\"p0\"}",
        "strata_retained_journal_bytes{partition_id=\"p0\"}",
        "strata_dr_mirror_pending_items{node_id=\"obs-node\"} 0",
        "strata_memtable_bytes{partition_id=\"p0\"}",
        orders_memtable.as_str(),
        "strata_partition_degraded{partition_id=\"p0\"}",
        orders_epoch.as_str(),
        "strata_fold_lag_entries{partition_id=\"p0\"}",
        "strata_write_duration_seconds_bucket{le=\"+Inf\"} 2",
        "strata_write_duration_seconds_count 2",
        "strata_read_duration_seconds_count 1",
        "strata_rpc_requests_total{method=\"put\",status=\"ok\"} 2",
        "strata_rpc_requests_total{method=\"get\",status=\"ok\"} 1",
        "strata_auth_denied_total{reason=\"unauthenticated\"} 0",
        "strata_failover_takeovers_total{kind=\"standard\"} 0",
        "strata_membership_transitions_total{action=\"regrow_rf2\"} 0",
        "strata_backpressure_events_total{decision=\"reject\"} 0",
        "strata_object_store_ops_total{op=\"put\",status=\"ok\"}",
    ] {
        assert!(
            body.contains(expected),
            "expected metric line containing `{expected}` in:\n{body}"
        );
    }
}

#[tokio::test]
async fn prometheus_metrics_increment_auth_denied_counter() {
    strata_server::security::ensure_crypto_provider();
    let dir = TempDir::new().unwrap();
    let mut cfg = dev_config("auth-node".to_owned(), "az-1".to_owned(), dir.path(), false);
    cfg.network.listen_addr = "127.0.0.1:0".to_owned();
    cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());

    let node = RunningNode::start(cfg).await.unwrap();
    let verifier = JwtVerifier::new(OidcVerifierConfig {
        issuer: "https://issuer.example".to_owned(),
        audience: "stratadb".to_owned(),
        clock_skew_secs: 30,
        keys: BTreeMap::new(),
    })
    .unwrap();
    let policy = RbacPolicy {
        mode: AuthMode::Oidc,
        ..RbacPolicy::default()
    };
    node.context()
        .set_auth(ServerAuth::oidc(verifier, policy))
        .await;

    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .unwrap();
    let status = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(tuple_key(&["item", "denied"])),
            json: Bytes::from_static(br#"{"v":1}"#),
            ..v1::PutRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unauthenticated);

    let body = reqwest::Client::new()
        .get(format!("{}/metrics", node.http_base_url().unwrap()))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        body.contains("strata_auth_denied_total{reason=\"unauthenticated\"} 1"),
        "expected unauthenticated denial count 1 in:\n{body}"
    );
    assert!(
        body.contains("strata_rpc_requests_total{method=\"put\",status=\"error\"} 1"),
        "expected failed put count 1 in:\n{body}"
    );

    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn otlp_metrics_exporter_flushes_resource_metrics_json_on_shutdown() {
    let dir = TempDir::new().unwrap();
    let mut cfg = dev_config("otlp-node".to_owned(), "az-2".to_owned(), dir.path(), false);
    cfg.network.listen_addr = "127.0.0.1:0".to_owned();

    let node = RunningNode::start(cfg).await.unwrap();
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .unwrap();
    data.put(v1::PutRequest {
        keyspace: Some(ks_ref("default", "default")),
        key: Some(tuple_key(&["k", "1"])),
        json: Bytes::from_static(br#"{"ok":true}"#),
        ..v1::PutRequest::default()
    })
    .await
    .unwrap();

    let captured: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured_srv = Arc::clone(&captured);
    let collector = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let raw = read_http_raw(&mut stream).await;
        let (head, body) = raw.split_once("\r\n\r\n").unwrap();
        let path = head
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .to_owned();
        let json: Value = serde_json::from_str(body).unwrap();
        captured_srv.lock().unwrap().push((path, json));
        let _ = stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
            .await;
    });

    let otlp_cfg = OtlpConfig {
        traces_endpoint: None,
        logs_endpoint: None,
        metrics_endpoint: Some(format!("http://{addr}/v1/metrics")),
        headers: Vec::new(),
        service_name: "strata-otlp-test".to_owned(),
        metric_export_interval: Duration::from_secs(60),
    };
    let mut handle =
        strata_server::observability::init_tracing(strata_server::LogFormat::Text, Some(otlp_cfg))
            .expect("otlp handle should be created");
    handle.attach_metrics(Arc::clone(node.context()));
    handle.shutdown().await;
    collector.await.unwrap();

    {
        let items = captured.lock().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].0, "/v1/metrics");
        let metrics = items[0].1["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
            .as_array()
            .unwrap();
        let write_hist = metrics
            .iter()
            .find(|m| m["name"] == "strata_write_duration_seconds")
            .expect("missing strata_write_duration_seconds in OTLP export");
        assert_eq!(write_hist["histogram"]["dataPoints"][0]["count"], "1");
    }

    node.shutdown().await.unwrap();
}

async fn read_http_raw(stream: &mut tokio::net::TcpStream) -> String {
    let mut buf = Vec::new();
    let mut tmp = [0_u8; 4096];
    let mut expected_total = None;
    loop {
        let n = stream.read(&mut tmp).await.unwrap();
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if expected_total.is_none()
            && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
        {
            let head = String::from_utf8_lossy(&buf[..pos]);
            let content_len = head
                .lines()
                .find_map(|line| {
                    let (k, v) = line.split_once(':')?;
                    k.eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            expected_total = Some(pos + 4 + content_len);
        }
        if let Some(total) = expected_total
            && buf.len() >= total
        {
            break;
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}
