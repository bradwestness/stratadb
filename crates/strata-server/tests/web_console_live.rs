//! End-to-end integration tests for the built-in Web Observability Console,
//! `[network.web_ui]` mode gating (`observability`, `read-only`, `full`, `disabled`),
//! and RBAC-filtered `GET /v1/console/catalog`.

use std::collections::BTreeMap;

use serde_json::Value;
use strata_node::security::{AuthMode, JwtVerifier, OidcVerifierConfig, RbacPolicy};
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_server::grpc::auth::ServerAuth;
use strata_server::{RunningNode, WebUiMode, dev_config};
use tempfile::TempDir;

async fn start_node_with_mode(mode: WebUiMode) -> (RunningNode, TempDir) {
    strata_server::security::ensure_crypto_provider();
    let dir = TempDir::new().unwrap();
    let mut cfg = dev_config(
        "console-node".to_owned(),
        "us-west-2a".to_owned(),
        dir.path(),
        false,
    );
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());
    cfg.network.web_ui = mode;
    let node = RunningNode::start(cfg).await.unwrap();
    (node, dir)
}

async fn parse_json(resp: reqwest::Response) -> Value {
    let text = resp.text().await.unwrap();
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("invalid JSON ({e}): {text}"))
}

#[tokio::test]
async fn web_ui_disabled_returns_404_while_health_and_metrics_stay_active() {
    let (node, _dir) = start_node_with_mode(WebUiMode::Disabled).await;
    let base = node.http_base_url().unwrap();
    let client = reqwest::Client::new();

    let root = client.get(format!("{base}/")).send().await.unwrap();
    assert_eq!(root.status().as_u16(), 404);
    let root_json = parse_json(root).await;
    assert_eq!(root_json["reason"], "WEB_UI_DISABLED");

    let catalog = client
        .get(format!("{base}/v1/console/catalog"))
        .send()
        .await
        .unwrap();
    assert_eq!(catalog.status().as_u16(), 404);

    let metrics = client.get(format!("{base}/metrics")).send().await.unwrap();
    assert_eq!(metrics.status().as_u16(), 200);
    let readyz = client.get(format!("{base}/readyz")).send().await.unwrap();
    assert_eq!(readyz.status().as_u16(), 200);

    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn web_ui_observability_omits_explorer_and_write_controls() {
    let (node, _dir) = start_node_with_mode(WebUiMode::Observability).await;
    let base = node.http_base_url().unwrap();
    let resp = reqwest::Client::new()
        .get(format!("{base}/"))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.headers()
            .get("x-content-type-options")
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
    assert!(
        resp.headers()
            .get("content-security-policy")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains("frame-ancestors 'none'"))
    );
    let html = resp.text().await.unwrap();

    assert!(html.contains(r#"data-mode="observability""#));
    assert!(html.contains("StrataDB Inspector"));
    assert!(html.contains("Latency Distribution"));
    assert!(html.contains(r#"id="resCpuVal""#));
    assert!(html.contains(r#"id="resMemVal""#));
    assert!(html.contains(r#"id="resDiskVal""#));
    assert!(html.contains(r#"id="refreshSelect""#));
    assert!(!html.contains(r#"id="view-explorer""#));
    assert!(!html.contains(r#"id="navTree""#));
    assert!(!html.contains(r#"id="celField""#));
    assert!(!html.contains(r#"id="putSaveBtn""#));
    assert!(!html.contains("/strata.v1.StrataData/Scan"));
    assert!(!html.contains("/strata.v1.StrataData/Put"));

    // Verify /metrics exposes the cached host/process resource gauges.
    let metrics = reqwest::Client::new()
        .get(format!("{base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics.contains("strata_process_uptime_seconds{node_id=\"console-node\"}"));
    assert!(metrics.contains("strata_host_cpu_cores{node_id=\"console-node\"}"));
    #[cfg(target_os = "linux")]
    {
        assert!(metrics.contains("strata_host_cpu_percent{node_id=\"console-node\"}"));
        assert!(metrics.contains("strata_process_resident_memory_bytes{node_id=\"console-node\"}"));
        assert!(metrics.contains("strata_host_memory_total_bytes{node_id=\"console-node\"}"));
    }
    #[cfg(unix)]
    {
        assert!(metrics.contains("strata_host_disk_total_bytes{node_id=\"console-node\"}"));
        assert!(metrics.contains("strata_host_disk_available_bytes{node_id=\"console-node\"}"));
    }

    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn web_ui_read_only_serves_explorer_tree_without_write_controls() {
    let (node, _dir) = start_node_with_mode(WebUiMode::ReadOnly).await;
    let base = node.http_base_url().unwrap();
    let resp = reqwest::Client::new()
        .get(format!("{base}/"))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.headers()
            .get("x-content-type-options")
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
    assert!(
        resp.headers()
            .get("content-security-policy")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains("frame-ancestors 'none'"))
    );
    let html = resp.text().await.unwrap();

    assert!(html.contains(r#"data-mode="read-only""#));
    assert!(html.contains("Read-Only Explorer"));
    assert!(html.contains(r#"id="view-explorer""#));
    assert!(html.contains(r#"id="navTree""#));
    assert!(html.contains(r#"id="crumbBar""#));
    assert!(html.contains(r#"id="celField""#));
    assert!(html.contains(r#"id="copyJsonBtn""#));
    assert!(html.contains("highlightJson"));
    assert!(!html.contains(r#"id="putSaveBtn""#));
    assert!(!html.contains(r#"id="putKey""#));
    assert!(!html.contains(r#"id="putJson""#));

    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn web_ui_full_serves_explorer_and_put_editor() {
    let (node, _dir) = start_node_with_mode(WebUiMode::Full).await;
    let base = node.http_base_url().unwrap();
    let resp = reqwest::Client::new()
        .get(format!("{base}/"))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.headers()
            .get("x-content-type-options")
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
    assert!(
        resp.headers()
            .get("content-security-policy")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains("frame-ancestors 'none'"))
    );
    let html = resp.text().await.unwrap();

    assert!(html.contains(r#"data-mode="full""#));
    assert!(html.contains(r#"id="view-explorer""#));
    assert!(html.contains(r#"id="navTree""#));
    assert!(html.contains(r#"id="putSaveBtn""#));

    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn console_catalog_lists_multi_namespace_schemas_and_respects_rbac() {
    let (node, _dir) = start_node_with_mode(WebUiMode::ReadOnly).await;
    let base = node.http_base_url().unwrap();

    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .unwrap();
    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(v1::KeyspaceSpec {
                keyspace: Some(v1::KeyspaceRef {
                    namespace: "commerce".to_owned(),
                    keyspace: "catalog".to_owned(),
                }),
                tier_profile: v1::TierProfile::Full as i32,
                key_levels: vec![
                    v1::KeyLevelSpec {
                        name: "department".to_owned(),
                        level_type: v1::KeyLevelType::String as i32,
                    },
                    v1::KeyLevelSpec {
                        name: "sku".to_owned(),
                        level_type: v1::KeyLevelType::String as i32,
                    },
                ],
                ..v1::KeyspaceSpec::default()
            }),
            if_not_exists: true,
        })
        .await
        .unwrap();

    let client = reqwest::Client::new();
    let catalog = parse_json(
        client
            .get(format!("{base}/v1/console/catalog"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    let namespaces = catalog["namespaces"].as_array().unwrap();
    let commerce = namespaces
        .iter()
        .find(|ns| ns["name"] == "commerce")
        .expect("commerce namespace in catalog");
    let ks = commerce["keyspaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|k| k["name"] == "catalog")
        .expect("catalog keyspace in commerce namespace");
    assert_eq!(ks["key_levels"].as_array().unwrap().len(), 2);
    assert_eq!(ks["key_levels"][0]["name"], "department");

    // Enable OIDC RBAC enforcement: unauthenticated callers must not enumerate keyspaces.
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

    let filtered = parse_json(
        client
            .get(format!("{base}/v1/console/catalog"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(filtered["auth_required"], true);
    assert!(
        filtered["namespaces"].as_array().unwrap().is_empty(),
        "unauthenticated catalog request must not leak protected namespaces: {filtered}"
    );
    let metrics = client
        .get(format!("{base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics.contains("strata_auth_denied_total{reason=\"unauthenticated\"} 0"),
        "unauthenticated catalog poll must not trigger auth-denial alert storms:\n{metrics}"
    );

    node.shutdown().await.unwrap();
}
