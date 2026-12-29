//! StrataDB catalog data layer: schema bootstrap, hierarchical skip-scan queries,
//! atomic stock reservation via `Patch` + `precondition_cel`, and TTL inventory holds.

use anyhow::{Context, Result, bail};
use strata_keys::KeyElement;
use strata_proto::v1;
use stratadb_client::{
    ClientError, DeleteOptions, PatchOp, PatchOptions, PutOptions, ScanOptions, StrataClient,
    TypedDocument, TypedKeyspace,
};
use uuid::Uuid;

use crate::models::sample_products;
pub use crate::models::{
    ALERTS_KS, CatalogAlert, DEFAULT_HOLD_TTL_SECONDS, HOLDS_KS, InventoryHold,
    LOW_STOCK_THRESHOLD, NAMESPACE, PRODUCTS_KS, Product, ProductId, ProductQueryResult,
    ReserveOutcome, build_cel_filter, hold_key, normalize_pattern, product_key,
    refund_idempotency_key,
};

/// High-level service coordinating typed StrataDB keyspaces for the catalog example.
#[derive(Clone)]
pub struct CatalogService {
    client: StrataClient,
    products: TypedKeyspace<Product>,
    holds: TypedKeyspace<InventoryHold>,
    alerts: TypedKeyspace<CatalogAlert>,
}

impl CatalogService {
    /// Creates a [`CatalogService`] bound to `client`.
    #[must_use]
    pub fn new(client: StrataClient) -> Self {
        let products = client.keyspace::<Product>(PRODUCTS_KS);
        let holds = client.keyspace::<InventoryHold>(HOLDS_KS);
        let alerts = client.keyspace::<CatalogAlert>(ALERTS_KS);
        Self {
            client,
            products,
            holds,
            alerts,
        }
    }

    /// Returns the underlying [`StrataClient`].
    #[must_use]
    pub const fn client(&self) -> &StrataClient {
        &self.client
    }

    /// Idempotently creates the `products`, `holds`, and `alerts` keyspaces.
    pub async fn bootstrap_schema(&self) -> Result<()> {
        let specs = [
            keyspace_spec(
                PRODUCTS_KS,
                &["department", "category", "brand", "sku"],
                1,
                None,
            ),
            keyspace_spec(HOLDS_KS, &["hold_id"], 1, Some(DEFAULT_HOLD_TTL_SECONDS)),
            keyspace_spec(ALERTS_KS, &["kind", "id"], 1, None),
        ];
        for spec in specs {
            self.client
                .create_keyspace(spec, true)
                .await
                .context("create catalog keyspace")?;
        }
        Ok(())
    }

    /// Idempotently seeds sample products spanning multiple departments, categories, and brands.
    pub async fn seed_sample_products(&self) -> Result<()> {
        for product in sample_products() {
            let key = product_key(
                &product.department,
                &product.category,
                &product.brand,
                &product.sku,
            );
            let opts = PutOptions {
                if_not_exists: true,
                ..PutOptions::default()
            };
            match self.products.put(&key, &product, opts).await {
                Ok(_) | Err(ClientError::ConditionFailed { .. }) => {}
                Err(err) => return Err(err).context("seed sample product"),
            }
        }
        Ok(())
    }

    /// Runs a prefix or wildcard skip-scan over `products` with optional CEL price/stock filters.
    pub async fn list_products(
        &self,
        raw_pattern: &str,
        max_price_dollars: Option<i64>,
        in_stock_only: bool,
    ) -> Result<ProductQueryResult> {
        let pattern = normalize_pattern(raw_pattern);
        let cel_filter = build_cel_filter(max_price_dollars, in_stock_only);
        let opts = ScanOptions {
            filter_cel: cel_filter.clone(),
            limit: 100,
            populate_metrics: true,
            ..ScanOptions::default()
        };
        let page = self
            .products
            .scan_pattern(&pattern, opts)
            .await
            .with_context(|| format!("scan products pattern {pattern:?}"))?;
        Ok(ProductQueryResult {
            pattern,
            cel_filter,
            products: page.documents,
            metrics: page.metrics,
        })
    }

    /// Upserts a product document under `(department, category, brand, sku)`.
    pub async fn upsert_product(&self, product: &Product) -> Result<()> {
        let key = product_key(
            &product.department,
            &product.category,
            &product.brand,
            &product.sku,
        );
        self.products
            .put(&key, product, PutOptions::default())
            .await
            .context("upsert product")?;
        Ok(())
    }

    /// Atomically decrements stock using `Patch` + `precondition_cel` and records a TTL hold.
    pub async fn reserve_stock(
        &self,
        id: ProductId<'_>,
        quantity: i64,
        ttl_seconds: u64,
        customer: &str,
    ) -> Result<ReserveOutcome> {
        if quantity <= 0 {
            bail!("quantity must be positive");
        }
        let key = product_key(id.department, id.category, id.brand, id.sku);
        let ops = [PatchOp::IncrementInt {
            path: "/stock".to_owned(),
            delta: -quantity,
        }];
        let patch_opts = PatchOptions {
            precondition_cel: Some(format!("doc.stock >= {quantity}")),
            return_document: true,
            ..PatchOptions::default()
        };
        let outcome = match self.products.patch(&key, &ops, patch_opts).await {
            Ok(ok) => ok,
            Err(ClientError::ConditionFailed { message, .. }) => {
                return Ok(ReserveOutcome::OutOfStock { message });
            }
            Err(err) => return Err(err).context("patch product stock"),
        };

        let remaining = outcome
            .document
            .as_ref()
            .and_then(|doc| doc.deserialize::<Product>().ok())
            .map_or(0, |p| p.stock);

        let hold = InventoryHold {
            hold_id: format!("hold-{}", &Uuid::new_v4().simple().to_string()[..8]),
            department: id.department.to_owned(),
            category: id.category.to_owned(),
            brand: id.brand.to_owned(),
            sku: id.sku.to_owned(),
            quantity,
            customer: customer.to_owned(),
        };
        let hold_opts = PutOptions {
            ttl_seconds: Some(ttl_seconds.max(1)),
            ..PutOptions::default()
        };
        if let Err(err) = self
            .holds
            .put(&hold_key(&hold.hold_id), &hold, hold_opts)
            .await
        {
            let definitely_not_committed = !matches!(
                err,
                ClientError::Timeout {
                    outcome_unknown: true,
                    ..
                } | ClientError::Internal { .. }
            );
            self.compensate_failed_hold(&hold, definitely_not_committed)
                .await;
            return Err(err).context("create inventory hold");
        }
        Ok(ReserveOutcome::Reserved { hold, remaining })
    }

    /// Compensates a failed hold write without double-refunding ambiguous commits.
    pub async fn compensate_failed_hold(
        &self,
        hold: &InventoryHold,
        definitely_not_committed: bool,
    ) {
        let should_refund = match self
            .holds
            .delete(&hold_key(&hold.hold_id), DeleteOptions::default())
            .await
        {
            Ok(out) => !out.deleted,
            Err(_) => definitely_not_committed,
        };
        if should_refund {
            let _ = self
                .refund_stock_idempotent(hold, &refund_idempotency_key(&hold.hold_id))
                .await;
        }
    }

    /// Cancels an active hold by deleting it (emitting a tombstone with previous doc to the feed).
    pub async fn cancel_hold(&self, hold_id: &str) -> Result<bool> {
        let out = self
            .holds
            .delete(&hold_key(hold_id), DeleteOptions::default())
            .await
            .context("delete hold")?;
        Ok(out.deleted)
    }

    /// Refunds reserved stock back to a product using an idempotent `Patch` increment.
    pub async fn refund_stock_idempotent(
        &self,
        hold: &InventoryHold,
        idempotency_key: &str,
    ) -> Result<()> {
        let key = product_key(&hold.department, &hold.category, &hold.brand, &hold.sku);
        let ops = [PatchOp::IncrementInt {
            path: "/stock".to_owned(),
            delta: hold.quantity,
        }];
        let patch_options = PatchOptions {
            idempotency_key: Some(idempotency_key.to_owned()),
            ..PatchOptions::default()
        };
        self.products
            .patch(&key, &ops, patch_options)
            .await
            .context("refund product stock")?;
        Ok(())
    }

    /// Persists a change-feed alert into the `alerts` keyspace.
    pub async fn record_alert(&self, id: &str, alert: &CatalogAlert) -> Result<()> {
        let key = vec![
            KeyElement::String(alert.kind.clone()),
            KeyElement::String(id.to_owned()),
        ];
        self.alerts
            .put(&key, alert, PutOptions::default())
            .await
            .context("put catalog alert")?;
        Ok(())
    }

    /// Lists all active (non-expired) inventory holds.
    pub async fn list_holds(&self) -> Result<Vec<TypedDocument<InventoryHold>>> {
        let page = self
            .holds
            .scan_pattern(
                "*",
                ScanOptions {
                    limit: 100,
                    ..ScanOptions::default()
                },
            )
            .await
            .context("scan holds")?;
        Ok(page.documents)
    }

    /// Lists feed-driven catalog alerts (newest positions first).
    pub async fn list_alerts(&self) -> Result<Vec<TypedDocument<CatalogAlert>>> {
        let page = self
            .alerts
            .scan_pattern(
                "*:*",
                ScanOptions {
                    limit: 100,
                    ..ScanOptions::default()
                },
            )
            .await
            .context("scan alerts")?;
        let mut docs = page.documents;
        docs.sort_by_key(|a| std::cmp::Reverse(a.value.position));
        Ok(docs)
    }

    /// Fetches a single product by its 4-level hierarchical tuple key.
    pub async fn get_product(
        &self,
        department: &str,
        category: &str,
        brand: &str,
        sku: &str,
    ) -> Result<Option<TypedDocument<Product>>> {
        self.products
            .get(&product_key(department, category, brand, sku), None)
            .await
            .context("get product")
    }
}

fn keyspace_spec(
    name: &str,
    levels: &[&str],
    group_depth: u32,
    default_ttl_seconds: Option<u64>,
) -> v1::KeyspaceSpec {
    v1::KeyspaceSpec {
        keyspace: Some(v1::KeyspaceRef {
            namespace: NAMESPACE.to_owned(),
            keyspace: name.to_owned(),
        }),
        tier_profile: v1::TierProfile::Full as i32,
        key_levels: levels
            .iter()
            .map(|level| v1::KeyLevelSpec {
                name: (*level).to_owned(),
                level_type: v1::KeyLevelType::String as i32,
            })
            .collect(),
        group_depth,
        max_group_bytes: None,
        feed_images: v1::FeedImageMode::NewAndOld as i32,
        default_ttl_seconds,
        indexes: Vec::new(),
    }
}
