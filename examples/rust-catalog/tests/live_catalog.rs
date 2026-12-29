//! End-to-end integration tests for `strata-rust-catalog` against a live in-memory
//! `strata-server` node, asserting MASH/HTMX HTML output with `scraper` and real pull
//! change-feed stock refunds & low-stock alerts.

use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use scraper::{Html, Selector};
use strata_server::{RunningNode, dev_config};
use stratadb_client::{
    ClientConfig, FeedItemEvent, FeedStartMode, KeyspaceRef, OnPositionExpired, StrataClient,
};
use tempfile::TempDir;
use tokio::sync::watch;
use tower::ServiceExt;

use strata_rust_catalog::catalog::{
    CatalogService, HOLDS_KS, NAMESPACE, PRODUCTS_KS, ProductId, ReserveOutcome,
};
use strata_rust_catalog::feed_worker::{
    HOLD_CONSUMER_GROUP, PRODUCT_CONSUMER_GROUP, spawn_feed_workers,
};
use strata_rust_catalog::web::{AppState, router};

async fn body_text(resp: axum::response::Response) -> String {
    let bytes = resp.into_body().collect().await.expect("body").to_bytes();
    String::from_utf8(bytes.to_vec()).expect("utf8 html")
}

async fn poll_until<F, Fut>(deadline: Duration, mut pred: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let start = Instant::now();
    while start.elapsed() < deadline {
        if pred().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("predicate did not become true within {deadline:?}");
}

async fn assert_initial_page_and_skip_scan(app: &Router) {
    let resp = app
        .clone()
        .oneshot(Request::get("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let html = Html::parse_document(&body_text(resp).await);
    assert!(
        html.select(&Selector::parse("link[href='/assets/pico.min.css']").unwrap())
            .next()
            .is_some()
    );
    assert!(
        html.select(&Selector::parse("script[src='/assets/htmx.min.js']").unwrap())
            .next()
            .is_some()
    );
    assert_eq!(
        html.select(&Selector::parse("tr[data-sku]").unwrap())
            .count(),
        6
    );

    let resp = app
        .clone()
        .oneshot(
            Request::get("/partials/products?pattern=electronics:*:acoustix:*&max_price=250")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let filtered = Html::parse_fragment(&body_text(resp).await);
    let skus: Vec<_> = filtered
        .select(&Selector::parse("tr[data-sku]").unwrap())
        .filter_map(|el| el.value().attr("data-sku"))
        .collect();
    assert_eq!(skus, vec!["sku-201"]);
}

async fn assert_schema_admin_rpcs(catalog: &CatalogService) {
    let ks_list = catalog
        .client()
        .list_keyspaces("default")
        .await
        .expect("list keyspaces");
    assert!(ks_list.iter().any(|k| {
        k.keyspace
            .as_ref()
            .is_some_and(|r| r.keyspace == "products")
    }));
    let products_ref = stratadb_client::KeyspaceRef::new("default", "products");
    let consumers = catalog
        .client()
        .list_consumers(&products_ref)
        .await
        .expect("list consumers");
    assert!(
        consumers
            .iter()
            .any(|c| c.consumer_group == "catalog_low_stock")
    );
    let _advice = catalog
        .client()
        .get_index_advice(&products_ref)
        .await
        .expect("get index advice");
    let dropped = catalog
        .client()
        .drop_keyspace(&products_ref, Some(60))
        .await
        .expect("drop keyspace");
    assert!(dropped.dropped);
    assert!(
        catalog
            .client()
            .undrop_keyspace(&products_ref)
            .await
            .expect("undrop keyspace")
    );
}

#[tokio::test]
async fn catalog_skip_scan_atomic_reserve_and_feed_refund_end_to_end() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("cat-test".to_owned(), "local".to_owned(), dir.path(), true);
    cfg.network.listen_addr = "127.0.0.1:0".to_owned();
    cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());

    let node = RunningNode::start(cfg).await.expect("start node");
    let grpc = format!("http://{}", node.local_addr());
    let inspector_url = node.http_addr().map(|a| format!("http://{a}"));

    let client = StrataClient::connect(ClientConfig::new(grpc))
        .await
        .expect("connect");
    let catalog = CatalogService::new(client);
    catalog.bootstrap_schema().await.expect("bootstrap");
    catalog.seed_sample_products().await.expect("seed");

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let workers = spawn_feed_workers(catalog.clone(), shutdown_rx)
        .await
        .expect("spawn workers");

    let app = router(AppState {
        catalog: catalog.clone(),
        inspector_url,
    });

    assert_initial_page_and_skip_scan(&app).await;

    let reserve_uri = "/products/home/kitchen/brewco/sku-401/reserve";
    let first = app
        .clone()
        .oneshot(Request::post(reserve_uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(
        first
            .headers()
            .get("HX-Trigger")
            .and_then(|v| v.to_str().ok()),
        Some("catalog-updated")
    );

    let second = app
        .clone()
        .oneshot(Request::post(reserve_uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(second.status(), StatusCode::CONFLICT);
    assert!(body_text(second).await.contains("Out of stock"));

    let holds = catalog.list_holds().await.expect("list holds");
    assert_eq!(holds.len(), 1);
    let hold_id = holds[0].value.hold_id.clone();

    let cancel = app
        .clone()
        .oneshot(
            Request::delete(format!("/holds/{hold_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cancel.status(), StatusCode::OK);

    poll_until(Duration::from_secs(5), || {
        let cat = catalog.clone();
        async move {
            let stock = cat
                .get_product("home", "kitchen", "brewco", "sku-401")
                .await
                .ok()
                .flatten()
                .map(|d| d.value.stock);
            let alerts = cat.list_alerts().await.unwrap_or_default();
            stock == Some(1)
                && alerts.iter().any(|a| a.value.kind == "hold-released")
                && alerts.iter().any(|a| a.value.kind == "low-stock")
        }
    })
    .await;

    let _ = shutdown_tx.send(true);
    for w in workers {
        let _ = w.await;
    }

    assert_schema_admin_rpcs(&catalog).await;
    node.shutdown().await.expect("shutdown node");
}

async fn max_checkpoint_pos(catalog: &CatalogService, ks: &KeyspaceRef, group: &str) -> u64 {
    catalog
        .client()
        .get_checkpoints(ks, group)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|(_, _, pos)| pos)
        .max()
        .unwrap_or(0)
}

async fn reserve_and_cancel_hold(
    catalog: &CatalogService,
    id: ProductId<'_>,
    quantity: i64,
    customer: &str,
) {
    let ReserveOutcome::Reserved { hold, .. } = catalog
        .reserve_stock(id, quantity, 30, customer)
        .await
        .expect("reserve hold")
    else {
        panic!("expected {} reservation to succeed", id.sku);
    };
    assert!(catalog.cancel_hold(&hold.hold_id).await.expect("cancel"));
}

async fn assert_no_replayed_hold_changes(catalog: &CatalogService, holds_ks: &KeyspaceRef) {
    let mut probe = catalog
        .client()
        .subscribe(
            holds_ks,
            HOLD_CONSUMER_GROUP,
            FeedStartMode::FromCheckpoint,
            OnPositionExpired::RestartFromEarliest,
            64,
        )
        .await
        .expect("probe subscribe");
    let first_item = tokio::time::timeout(Duration::from_secs(3), probe.next_event())
        .await
        .expect("probe timeout")
        .expect("probe event");
    assert!(
        !matches!(first_item, Some(FeedItemEvent::Change(_))),
        "expected no replayed hold changes after checkpoint, got {first_item:?}"
    );
}

#[tokio::test]
async fn feed_workers_checkpoint_and_resume_across_restart() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("cat-cp".to_owned(), "local".to_owned(), dir.path(), true);
    cfg.network.listen_addr = "127.0.0.1:0".to_owned();
    let node = RunningNode::start(cfg).await.expect("start node");
    let client = StrataClient::connect(ClientConfig::new(format!("http://{}", node.local_addr())))
        .await
        .expect("connect");
    let catalog = CatalogService::new(client);
    catalog.bootstrap_schema().await.expect("bootstrap");
    catalog.seed_sample_products().await.expect("seed");

    let products_ks = KeyspaceRef::new(NAMESPACE, PRODUCTS_KS);
    let holds_ks = KeyspaceRef::new(NAMESPACE, HOLDS_KS);

    // Worker generation 1: process a hold reservation + cancellation and persist checkpoints.
    let (tx1, rx1) = watch::channel(false);
    let workers1 = spawn_feed_workers(catalog.clone(), rx1)
        .await
        .expect("spawn workers 1");
    reserve_and_cancel_hold(
        &catalog,
        ProductId {
            department: "home",
            category: "kitchen",
            brand: "brewco",
            sku: "sku-401",
        },
        1,
        "buyer-1",
    )
    .await;

    poll_until(Duration::from_secs(5), || {
        let cat = catalog.clone();
        let pks = products_ks.clone();
        let hks = holds_ks.clone();
        async move {
            let stock = cat
                .get_product("home", "kitchen", "brewco", "sku-401")
                .await
                .ok()
                .flatten()
                .map(|d| d.value.stock);
            let release_pos = cat
                .list_alerts()
                .await
                .unwrap_or_default()
                .into_iter()
                .find(|a| a.value.kind == "hold-released" && a.value.sku == "sku-401")
                .map(|a| a.value.position);
            stock == Some(1)
                && max_checkpoint_pos(&cat, &pks, PRODUCT_CONSUMER_GROUP).await > 0
                && release_pos.is_some_and(|pos| pos > 0)
                && max_checkpoint_pos(&cat, &hks, HOLD_CONSUMER_GROUP).await
                    >= release_pos.unwrap_or(u64::MAX)
        }
    })
    .await;

    let _ = tx1.send(true);
    for w in workers1 {
        let _ = w.await;
    }

    let hold_cp_after_first = max_checkpoint_pos(&catalog, &holds_ks, HOLD_CONSUMER_GROUP).await;
    assert!(
        hold_cp_after_first > 0,
        "expected persisted hold checkpoint"
    );
    assert_no_replayed_hold_changes(&catalog, &holds_ks).await;

    // Worker generation 2 (simulated restart): processes only new holds and advances checkpoint.
    let (tx2, rx2) = watch::channel(false);
    let workers2 = spawn_feed_workers(catalog.clone(), rx2)
        .await
        .expect("spawn workers 2");
    reserve_and_cancel_hold(
        &catalog,
        ProductId {
            department: "electronics",
            category: "audio",
            brand: "acoustix",
            sku: "sku-101",
        },
        2,
        "buyer-2",
    )
    .await;

    poll_until(Duration::from_secs(5), || {
        let cat = catalog.clone();
        let hks = holds_ks.clone();
        async move {
            let sku101 = cat
                .get_product("electronics", "audio", "acoustix", "sku-101")
                .await
                .ok()
                .flatten()
                .map(|d| d.value.stock);
            sku101 == Some(6)
                && max_checkpoint_pos(&cat, &hks, HOLD_CONSUMER_GROUP).await > hold_cp_after_first
        }
    })
    .await;

    let _ = tx2.send(true);
    for w in workers2 {
        let _ = w.await;
    }
    node.shutdown().await.expect("shutdown node");
}
