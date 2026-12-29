//! Regression integration tests for stock-reservation compensation (avoiding double refunds
//! on ambiguous hold commits) and multi-hold atomic batch deletes sharing one `LogPosition`.

use std::time::{Duration, Instant};

use strata_server::{RunningNode, dev_config};
use stratadb_client::{ClientConfig, KeyspaceRef, StrataClient};
use tempfile::TempDir;
use tokio::sync::watch;

use strata_rust_catalog::catalog::{
    CatalogService, HOLDS_KS, InventoryHold, NAMESPACE, ProductId, ReserveOutcome,
    refund_idempotency_key,
};
use strata_rust_catalog::feed_worker::{HOLD_CONSUMER_GROUP, spawn_feed_workers};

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

async fn reserve_hold(
    catalog: &CatalogService,
    id: ProductId<'_>,
    qty: i64,
    ttl_seconds: u64,
    customer: &str,
) -> InventoryHold {
    match catalog
        .reserve_stock(id, qty, ttl_seconds, customer)
        .await
        .expect("reserve stock")
    {
        ReserveOutcome::Reserved { hold, .. } => hold,
        ReserveOutcome::OutOfStock { message } => panic!("unexpected out of stock: {message}"),
    }
}

async fn product_stock(catalog: &CatalogService, id: ProductId<'_>) -> Option<i64> {
    catalog
        .get_product(id.department, id.category, id.brand, id.sku)
        .await
        .ok()
        .flatten()
        .map(|d| d.value.stock)
}

const SKU101: ProductId<'static> = ProductId {
    department: "electronics",
    category: "audio",
    brand: "acoustix",
    sku: "sku-101",
};
const SKU102: ProductId<'static> = ProductId {
    department: "electronics",
    category: "audio",
    brand: "soniq",
    sku: "sku-102",
};
const SKU401: ProductId<'static> = ProductId {
    department: "home",
    category: "kitchen",
    brand: "brewco",
    sku: "sku-401",
};

async fn assert_compensation_cases(catalog: &CatalogService) {
    // 1. Committed hold: compensate_failed_hold deletes the hold and relies on the single
    // feed-driven refund instead of double-refunding.
    let hold = reserve_hold(catalog, SKU101, 2, 30, "ambiguous-buyer").await;
    catalog.compensate_failed_hold(&hold, false).await;

    poll_until(Duration::from_secs(5), || {
        let cat = catalog.clone();
        async move {
            product_stock(&cat, SKU101).await == Some(6)
                && cat.list_holds().await.unwrap_or_default().is_empty()
        }
    })
    .await;

    // Unified idempotency key guarantees replaying refund_stock_idempotent never double-refunds.
    catalog
        .refund_stock_idempotent(&hold, &refund_idempotency_key(&hold.hold_id))
        .await
        .expect("idempotent replay");
    assert_eq!(
        product_stock(catalog, SKU101).await,
        Some(6),
        "stock must not be double-refunded"
    );

    // 2. Uncommitted hold: compensate_failed_hold sees deleted==false and directly refunds once.
    let missing_hold = InventoryHold {
        hold_id: "hold-never-written".to_owned(),
        department: "home".to_owned(),
        category: "kitchen".to_owned(),
        brand: "brewco".to_owned(),
        sku: "sku-401".to_owned(),
        quantity: 1,
        customer: "uncommitted".to_owned(),
    };
    catalog.compensate_failed_hold(&missing_hold, false).await;
    assert_eq!(product_stock(catalog, SKU401).await, Some(2));
}

async fn assert_multi_hold_expiry_sweep_batch(node: &RunningNode, catalog: &CatalogService) {
    let holds_ks = KeyspaceRef::new(NAMESPACE, HOLDS_KS);
    let h1 = reserve_hold(catalog, SKU101, 1, 1, "batch-1").await;
    let h2 = reserve_hold(catalog, SKU102, 2, 1, "batch-2").await;

    // Wait until both 1-second TTL holds expire, then run one sweep pass so expiry_sweeper
    // packs both tombstones into a single Batch log record sharing one LogPosition.
    poll_until(Duration::from_secs(5), || {
        let cat = catalog.clone();
        async move { cat.list_holds().await.is_ok_and(|h| h.is_empty()) }
    })
    .await;

    let swept = node
        .context()
        .run_expiry_sweep_all_once()
        .await
        .expect("expiry sweep");
    assert_eq!(
        swept, 2,
        "expected single sweep pass to tombstone both holds"
    );

    poll_until(Duration::from_secs(5), || {
        let cat = catalog.clone();
        let hks = holds_ks.clone();
        let id1 = h1.hold_id.clone();
        let id2 = h2.hold_id.clone();
        async move {
            let alerts = cat.list_alerts().await.unwrap_or_default();
            let pos1 = alerts
                .iter()
                .find(|a| a.value.kind == "hold-released" && a.value.message.contains(&id1))
                .map(|a| a.value.position);
            let pos2 = alerts
                .iter()
                .find(|a| a.value.kind == "hold-released" && a.value.message.contains(&id2))
                .map(|a| a.value.position);
            let max_cp = cat
                .client()
                .get_checkpoints(&hks, HOLD_CONSUMER_GROUP)
                .await
                .unwrap_or_default()
                .into_iter()
                .map(|(_, _, pos)| pos)
                .max()
                .unwrap_or(0);
            product_stock(&cat, SKU101).await == Some(6)
                && product_stock(&cat, SKU102).await == Some(12)
                && pos1.is_some()
                && pos1 == pos2
                && max_cp >= pos1.unwrap_or(u64::MAX)
        }
    })
    .await;
}

#[tokio::test]
async fn compensate_failed_hold_avoids_double_refund_and_multi_hold_batch_refunds_all() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("cat-comp".to_owned(), "local".to_owned(), dir.path(), true);
    cfg.network.listen_addr = "127.0.0.1:0".to_owned();
    let node = RunningNode::start(cfg).await.expect("start node");
    let client = StrataClient::connect(ClientConfig::new(format!("http://{}", node.local_addr())))
        .await
        .expect("connect");
    let catalog = CatalogService::new(client);
    catalog.bootstrap_schema().await.expect("bootstrap");
    catalog.seed_sample_products().await.expect("seed");

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let workers = spawn_feed_workers(catalog.clone(), shutdown_rx)
        .await
        .expect("spawn workers");

    assert_compensation_cases(&catalog).await;
    assert_multi_hold_expiry_sweep_batch(&node, &catalog).await;

    let _ = shutdown_tx.send(true);
    for w in workers {
        let _ = w.await;
    }
    node.shutdown().await.expect("shutdown node");
}
