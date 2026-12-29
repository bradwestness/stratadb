//! Domain models, tuple-key builders, CEL filter builder, and sample seed data
//! for the StrataDB Rust MASH catalog example.

use serde::{Deserialize, Serialize};
use strata_keys::KeyElement;

pub const NAMESPACE: &str = "default";
pub const PRODUCTS_KS: &str = "products";
pub const HOLDS_KS: &str = "holds";
pub const ALERTS_KS: &str = "alerts";
pub const LOW_STOCK_THRESHOLD: i64 = 5;
pub const DEFAULT_HOLD_TTL_SECONDS: u64 = 30;

/// Product stored under hierarchical key `(department, category, brand, sku)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Product {
    pub department: String,
    pub category: String,
    pub brand: String,
    pub sku: String,
    pub title: String,
    pub price_cents: i64,
    pub stock: i64,
}

/// Short-lived inventory hold stored in `holds` with a TTL.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryHold {
    pub hold_id: String,
    pub department: String,
    pub category: String,
    pub brand: String,
    pub sku: String,
    pub quantity: i64,
    pub customer: String,
}

/// Feed-driven alert persisted in `alerts` by the background change-feed worker.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogAlert {
    pub kind: String,
    pub sku: String,
    pub message: String,
    pub position: u64,
}

/// Outcome of a skip-scan + CEL query over `products`.
#[derive(Clone, Debug)]
pub struct ProductQueryResult {
    pub pattern: String,
    pub cel_filter: Option<String>,
    pub products: Vec<stratadb_client::TypedDocument<Product>>,
    pub metrics: Option<stratadb_client::QueryMetricsSummary>,
}

/// 4-level hierarchical product key components.
#[derive(Clone, Copy, Debug)]
pub struct ProductId<'a> {
    pub department: &'a str,
    pub category: &'a str,
    pub brand: &'a str,
    pub sku: &'a str,
}

/// Outcome of attempting to reserve stock atomically.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReserveOutcome {
    Reserved { hold: InventoryHold, remaining: i64 },
    OutOfStock { message: String },
}

/// Builds a 4-level product tuple key `(department, category, brand, sku)`.
#[must_use]
pub fn product_key(department: &str, category: &str, brand: &str, sku: &str) -> Vec<KeyElement> {
    vec![
        KeyElement::String(department.to_owned()),
        KeyElement::String(category.to_owned()),
        KeyElement::String(brand.to_owned()),
        KeyElement::String(sku.to_owned()),
    ]
}

/// Builds a single-level hold key `(hold_id)`.
#[must_use]
pub fn hold_key(hold_id: &str) -> Vec<KeyElement> {
    vec![KeyElement::String(hold_id.to_owned())]
}

/// Canonical stock-refund idempotency key shared by compensation and change-feed refunds.
#[must_use]
pub fn refund_idempotency_key(hold_id: &str) -> String {
    format!("refund-{hold_id}")
}

/// Normalizes a user-provided key pattern to default to all 4 levels when empty.
#[must_use]
pub fn normalize_pattern(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        "*:*:*:*".to_owned()
    } else {
        trimmed.to_owned()
    }
}

/// Builds a safe CEL predicate string from validated numeric/boolean query inputs.
#[must_use]
pub fn build_cel_filter(max_price_dollars: Option<i64>, in_stock_only: bool) -> Option<String> {
    let mut clauses = Vec::new();
    if let Some(max_dollars) = max_price_dollars.filter(|&v| v > 0) {
        let cents = max_dollars.saturating_mul(100);
        clauses.push(format!("doc.price_cents <= {cents}"));
    }
    if in_stock_only {
        clauses.push("doc.stock > 0".to_owned());
    }
    if clauses.is_empty() {
        None
    } else {
        Some(clauses.join(" && "))
    }
}

/// Sample catalog products spanning multiple departments, categories, and brands.
#[must_use]
pub fn sample_products() -> Vec<Product> {
    vec![
        Product {
            department: "electronics".into(),
            category: "audio".into(),
            brand: "acoustix".into(),
            sku: "sku-101".into(),
            title: "Acoustix Studio Headphones".into(),
            price_cents: 29_900,
            stock: 6,
        },
        Product {
            department: "electronics".into(),
            category: "audio".into(),
            brand: "soniq".into(),
            sku: "sku-102".into(),
            title: "Soniq Pocket DAC".into(),
            price_cents: 14_900,
            stock: 12,
        },
        Product {
            department: "electronics".into(),
            category: "video".into(),
            brand: "acoustix".into(),
            sku: "sku-201".into(),
            title: "Acoustix 4K Capture Card".into(),
            price_cents: 19_900,
            stock: 2,
        },
        Product {
            department: "electronics".into(),
            category: "video".into(),
            brand: "lumina".into(),
            sku: "sku-202".into(),
            title: "Lumina OLED Desk Monitor".into(),
            price_cents: 64_900,
            stock: 4,
        },
        Product {
            department: "home".into(),
            category: "lighting".into(),
            brand: "acoustix".into(),
            sku: "sku-301".into(),
            title: "Acoustix Desk Light Bar".into(),
            price_cents: 8_900,
            stock: 9,
        },
        Product {
            department: "home".into(),
            category: "kitchen".into(),
            brand: "brewco".into(),
            sku: "sku-401".into(),
            title: "BrewCo Precision Kettle".into(),
            price_cents: 12_900,
            stock: 1,
        },
    ]
}
