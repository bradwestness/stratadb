//! Runnable entrypoint for `strata-rust-catalog`.
//!
//! Connects to `STRATA_ENDPOINT` (e.g. `http://127.0.0.1:7000`) when set, or boots an
//! embedded in-memory `strata-server` node automatically so `cargo run` works with zero setup.

use anyhow::{Context, Result};
use strata_server::healthcheck::wait_for_shutdown_signal;
use strata_server::{RunningNode, dev_config};
use stratadb_client::{ClientConfig, StrataClient};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

use strata_rust_catalog::catalog::CatalogService;
use strata_rust_catalog::feed_worker::spawn_feed_workers;
use strata_rust_catalog::web::{AppState, router};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3000);

    let (grpc_endpoint, inspector_url, embedded_node, _temp_dir) =
        if let Ok(endpoint) = std::env::var("STRATA_ENDPOINT") {
            let inspector = std::env::var("STRATA_INSPECTOR_URL").ok();
            (endpoint, inspector, None, None)
        } else {
            let dir = TempDir::new().context("create temp dir for embedded node")?;
            let mut cfg = dev_config(
                "rust-catalog-dev".to_owned(),
                "local".to_owned(),
                dir.path(),
                true,
            );
            "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
            cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());
            let node = RunningNode::start(cfg)
                .await
                .context("start embedded in-memory StrataDB node")?;
            let grpc = format!("http://{}", node.local_addr());
            let inspector = node.http_addr().map(|addr| format!("http://{addr}"));
            (grpc, inspector, Some(node), Some(dir))
        };

    let client = StrataClient::connect(ClientConfig::new(grpc_endpoint.clone()))
        .await
        .context("connect StrataClient")?;
    let catalog = CatalogService::new(client);
    catalog.bootstrap_schema().await?;
    catalog.seed_sample_products().await?;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let workers = spawn_feed_workers(catalog.clone(), shutdown_rx.clone()).await?;

    let listener = TcpListener::bind(("127.0.0.1", port))
        .await
        .with_context(|| format!("bind storefront on 127.0.0.1:{port}"))?;
    let bound = listener.local_addr()?;

    tracing::info!(
        storefront = %format!("http://{bound}"),
        grpc = %grpc_endpoint,
        inspector = ?inspector_url,
        "StrataDB Rust MASH Catalog ready"
    );

    let app = router(AppState {
        catalog,
        inspector_url,
    });
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = wait_for_shutdown_signal().await;
            let _ = shutdown_tx.send(true);
        })
        .await
        .context("serve HTTP storefront")?;

    for handle in workers {
        let _ = handle.await;
    }
    if let Some(node) = embedded_node {
        node.shutdown().await?;
    }
    Ok(())
}
