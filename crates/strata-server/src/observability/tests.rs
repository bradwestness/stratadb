//! Unit and loopback OTLP/HTTP integration tests for server observability.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tracing_subscriber::prelude::*;

use super::metrics::{
    AtomicHistogram, AuthDenyReason, FailoverKind, MembershipAction, ObjectStoreOp, RpcMethod,
    ServerMetrics,
};
use super::otlp::{OtlpConfig, OtlpHandle, parse_otlp_headers};

#[test]
fn otlp_config_parses_standard_env_vars_and_clamps_interval() {
    let mut vars = BTreeMap::new();
    vars.insert(
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "http://127.0.0.1:4318/".to_owned(),
    );
    vars.insert(
        "OTEL_EXPORTER_OTLP_HEADERS",
        "x-otlp-api-key=secret123, x-tenant = prod ".to_owned(),
    );
    vars.insert("OTEL_SERVICE_NAME", "strata-prod".to_owned());
    vars.insert("OTEL_METRIC_EXPORT_INTERVAL", "200".to_owned());

    let cfg = OtlpConfig::from_lookup(|k| vars.get(k).cloned()).expect("config should parse");
    assert_eq!(
        cfg.traces_endpoint.as_deref(),
        Some("http://127.0.0.1:4318/v1/traces")
    );
    assert_eq!(
        cfg.metrics_endpoint.as_deref(),
        Some("http://127.0.0.1:4318/v1/metrics")
    );
    assert_eq!(cfg.service_name, "strata-prod");
    assert_eq!(cfg.metric_export_interval, Duration::from_millis(1_000));
    assert_eq!(
        cfg.headers,
        vec![
            ("x-otlp-api-key".to_owned(), "secret123".to_owned()),
            ("x-tenant".to_owned(), "prod".to_owned()),
        ]
    );
}

#[test]
fn otlp_config_returns_none_when_no_endpoints_set() {
    assert!(OtlpConfig::from_lookup(|_| None).is_none());
    assert_eq!(parse_otlp_headers("=bad,ok=1").len(), 1);
}

#[test]
fn atomic_histogram_and_server_metrics_track_buckets_and_transitions() {
    let hist = AtomicHistogram::default();
    hist.observe(Duration::from_micros(200));
    hist.observe(Duration::from_millis(15));
    hist.observe(Duration::from_secs(20));

    let snap = hist.snapshot();
    assert_eq!(snap.count, 3);
    assert_eq!(snap.bucket_counts[0], 1);
    assert_eq!(snap.bucket_counts[5], 1);
    assert_eq!(snap.bucket_counts[14], 1);
    assert!(snap.sum_secs > 20.015);

    let m = ServerMetrics::default();
    m.record_write(RpcMethod::Put, Duration::from_millis(3), true);
    m.record_read(RpcMethod::Get, Duration::from_millis(1), false);
    m.record_auth_denied(AuthDenyReason::PermissionDenied);
    m.record_failover(FailoverKind::ProtectedArchive);
    m.record_object_store_op(ObjectStoreOp::Put, Duration::from_millis(4), true);
    m.update_primary_partition(false, 1, 2, 10);
    m.update_primary_partition(true, 2, 1, 12);
    // Repeated updates while already degraded must not double-count shrink.
    m.update_primary_partition(true, 2, 1, 14);

    assert_eq!(m.rpc_count(RpcMethod::Put, true), 1);
    assert_eq!(m.rpc_count(RpcMethod::Get, false), 1);
    assert_eq!(m.auth_denied_count(AuthDenyReason::PermissionDenied), 1);
    assert_eq!(m.failover_count(FailoverKind::ProtectedArchive), 1);
    assert_eq!(m.membership_count(MembershipAction::ShrinkDegraded), 1);
    assert_eq!(m.object_store_count(ObjectStoreOp::Put, true), 1);
}

#[tokio::test]
async fn otlp_trace_layer_exports_strata_spans_with_headers_and_ignores_external_targets() {
    let captured: Arc<Mutex<Vec<(String, String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured_srv = Arc::clone(&captured);
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let req = read_http_request_raw(&mut stream).await;
        let (head, body) = req.split_once("\r\n\r\n").unwrap();
        let path = head
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .to_owned();
        let json: Value = serde_json::from_str(body).unwrap();
        captured_srv
            .lock()
            .unwrap()
            .push((path, head.to_owned(), json));
        let _ = stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
            .await;
    });

    let cfg = OtlpConfig {
        traces_endpoint: Some(format!("http://{addr}/v1/traces")),
        metrics_endpoint: None,
        headers: vec![("x-otlp-api-key".to_owned(), "secret-test-key".to_owned())],
        service_name: "strata-test".to_owned(),
        metric_export_interval: Duration::from_secs(15),
    };
    let (layer, handle) = OtlpHandle::start_traces(cfg);
    let subscriber = tracing_subscriber::registry().with(layer);
    let dispatch = tracing::Dispatch::new(subscriber);
    tracing::dispatcher::with_default(&dispatch, || {
        let parent =
            tracing::info_span!(target: "strata_server::rpc", "strata.rpc", method = "put");
        let _p = parent.enter();
        let child = tracing::info_span!(target: "strata_node::repl", "repl.commit");
        let _c = child.enter();
        let ignored = tracing::info_span!(target: "hyper_util::client", "http.request");
        let _i = ignored.enter();
    });

    handle.shutdown().await;
    server.await.unwrap();

    let items = captured.lock().unwrap();
    assert_eq!(items.len(), 1);
    let (path, head, payload) = &items[0];
    assert_eq!(path, "/v1/traces");
    assert!(
        head.to_ascii_lowercase()
            .contains("x-otlp-api-key: secret-test-key"),
        "missing auth header in:\n{head}"
    );
    let spans = payload["resourceSpans"][0]["scopeSpans"][0]["spans"]
        .as_array()
        .unwrap();
    assert_eq!(spans.len(), 2, "only strata_* spans should be exported");
    let child_span = spans.iter().find(|s| s["name"] == "repl.commit").unwrap();
    let parent_span = spans.iter().find(|s| s["name"] == "strata.rpc").unwrap();
    assert_eq!(child_span["traceId"], parent_span["traceId"]);
    assert_eq!(child_span["parentSpanId"], parent_span["spanId"]);
}

async fn read_http_request_raw(stream: &mut tokio::net::TcpStream) -> String {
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
