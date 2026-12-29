//! Maud HTML templates for the MASH + Pico CSS + HTMX catalog storefront.

use maud::{DOCTYPE, Html, html};
use stratadb_client::TypedDocument;

use crate::catalog::{CatalogAlert, InventoryHold, Product, ProductQueryResult};

use super::icons;

const INLINE_CSS: &str = r"
.badge { display: inline-block; padding: 0.15rem 0.55rem; border-radius: 999px; font-size: 0.8rem; font-weight: 600; background: var(--pico-secondary-background); color: var(--pico-secondary-inverse); }
.badge-warn { background: #b45309; color: #fff; }
.badge-ok { background: #15803d; color: #fff; }
.preset-bar { display: flex; flex-wrap: wrap; gap: 0.5rem; margin-bottom: 1rem; }
.preset-bar button { width: auto; padding: 0.35rem 0.75rem; font-size: 0.85rem; margin: 0; }
.flash-ok { padding: 0.75rem 1rem; border-radius: var(--pico-border-radius); background: rgba(21,128,61,0.14); border: 1px solid #15803d; margin-bottom: 1rem; }
.flash-err { padding: 0.75rem 1rem; border-radius: var(--pico-border-radius); background: rgba(185,28,28,0.14); border: 1px solid #b91c1c; margin-bottom: 1rem; }
.metrics-line { font-size: 0.85rem; color: var(--pico-muted-color); margin-bottom: 0.75rem; }
.mono { font-family: var(--pico-font-family-monospace); font-size: 0.85rem; }
";

/// Renders the full storefront shell page.
#[must_use]
pub fn index_page(
    query: &ProductQueryResult,
    holds: &[TypedDocument<InventoryHold>],
    alerts: &[TypedDocument<CatalogAlert>],
    inspector_url: Option<&str>,
) -> Html {
    html! {
        (DOCTYPE)
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width, initial-scale=1";
                title { "StrataDB Catalog & Inventory Holds" }
                link rel="stylesheet" href="/assets/pico.min.css";
                script src="/assets/htmx.min.js" {}
                style { (Html::from_already_escaped_const(INLINE_CSS)) }
            }
            body {
                main class="container" {
                    header {
                        nav {
                            ul {
                                li { strong { (icons::layers()) "StrataDB Catalog" } }
                            }
                            ul {
                                @if let Some(url) = inspector_url {
                                    li {
                                        a href=(url) target="_blank" rel="noopener" role="button" class="outline" {
                                            (icons::external_link()) "Web Inspector"
                                        }
                                    }
                                }
                            }
                        }
                        p {
                            "Hierarchical tuple keys ("
                            code { "department:category:brand:sku" }
                            "), wildcard skip-scan + CEL filters, atomic "
                            code { "Patch" }
                            " preconditions, TTL holds, and a live pull change feed."
                        }
                    }

                    div id="flash" {}

                    section aria-label="Skip-scan search" {
                        h2 { (icons::search()) "Hierarchical Skip-Scan & CEL Filter" }
                        div class="preset-bar" {
                            (preset_button("All (*:*:*:*)", "*:*:*:*"))
                            (preset_button("Electronics Audio", "electronics:audio:*:*"))
                            (preset_button("All Acoustix (skip-scan)", "*:*:acoustix:*"))
                            (preset_button("Electronics Acoustix", "electronics:*:acoustix:*"))
                            (preset_button("Home", "home:*:*:*"))
                        }
                        form id="search-form" hx-get="/partials/products" hx-target="#catalog-results" hx-trigger="submit, change" {
                            div class="grid" {
                                label {
                                    "Key Pattern"
                                    input id="pattern-input" type="text" name="pattern" value=(query.pattern) placeholder="electronics:*:acoustix:*";
                                }
                                label {
                                    "Max Price ($)"
                                    input type="number" name="max_price" min="1" placeholder="e.g. 300";
                                }
                                label style="display:flex; align-items:center; gap:0.5rem; margin-top:1.75rem;" {
                                    input type="checkbox" name="in_stock" value="true";
                                    "In stock only"
                                }
                                div style="margin-top:1.5rem;" {
                                    button type="submit" { (icons::search()) "Query" }
                                }
                            }
                        }
                    }

                    section id="catalog-results" hx-get="/partials/products" hx-include="#search-form" hx-trigger="catalog-updated from:body" {
                        (products_partial(query))
                    }

                    section id="activity-panel" hx-get="/partials/activity" hx-trigger="every 2s, catalog-updated from:body" {
                        (activity_partial(holds, alerts))
                    }

                    details {
                        summary { (icons::plus()) "Add or Update Product" }
                        form hx-post="/products" hx-target="#flash" hx-swap="innerHTML" {
                            div class="grid" {
                                input type="text" name="department" placeholder="department (e.g. electronics)" required;
                                input type="text" name="category" placeholder="category (e.g. audio)" required;
                                input type="text" name="brand" placeholder="brand (e.g. acoustix)" required;
                                input type="text" name="sku" placeholder="sku (e.g. sku-900)" required;
                            }
                            div class="grid" {
                                input type="text" name="title" placeholder="Product title" required;
                                input type="number" name="price_dollars" min="1" placeholder="Price ($)" required;
                                input type="number" name="stock" min="0" placeholder="Stock" required;
                                button type="submit" { (icons::plus()) "Save Product" }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn preset_button(label: &str, pattern: &str) -> Html {
    let url = format!("/partials/products?pattern={pattern}");
    html! {
        button type="button" class="secondary outline"
            hx-get=(url) hx-target="#catalog-results" {
            (label)
        }
    }
}

/// Renders the product table + query metrics partial.
#[must_use]
pub fn products_partial(query: &ProductQueryResult) -> Html {
    html! {
        h3 { (icons::package()) "Catalog Results (" (query.products.len()) ")" }
        p class="metrics-line" {
            "Pattern: " code { (query.pattern) }
            @if let Some(ref cel) = query.cel_filter {
                " | CEL: " code { (cel) }
            }
            @if let Some(ref m) = query.metrics {
                " | Examined: " strong { (m.keys_examined) }
                " | Returned: " strong { (m.documents_returned) }
                " | Skip-seeks: " strong { (m.skip_seeks) }
            }
        }
        @if query.products.is_empty() {
            p { "No products matched this pattern and CEL filter." }
        } @else {
            figure {
                table {
                    thead {
                        tr {
                            th { "Hierarchical Key" }
                            th { "Title" }
                            th { "Price" }
                            th { "Stock" }
                            th { "Atomic Reserve" }
                        }
                    }
                    tbody {
                        @for doc in &query.products {
                            (product_row(&doc.value))
                        }
                    }
                }
            }
        }
    }
}

fn product_row(p: &Product) -> Html {
    let key_str = format!("{}:{}:{}:{}", p.department, p.category, p.brand, p.sku);
    let reserve_url = format!(
        "/products/{}/{}/{}/{}/reserve",
        p.department, p.category, p.brand, p.sku
    );
    let stock_class = if p.stock <= 5 {
        "badge badge-warn"
    } else {
        "badge badge-ok"
    };
    let dollars = p.price_cents / 100;
    let cents = (p.price_cents % 100).abs();
    html! {
        tr data-sku=(p.sku) {
            td class="mono" { (key_str) }
            td { (p.title) }
            td { "$" (dollars) "." (format!("{cents:02}")) }
            td { span class=(stock_class) { (p.stock) } }
            td {
                button type="button" class="outline"
                    hx-post=(reserve_url) hx-target="#flash" hx-swap="innerHTML" {
                    (icons::bookmark()) "Reserve 1 (30s TTL)"
                }
            }
        }
    }
}

/// Renders active TTL inventory holds and live change-feed alerts.
#[must_use]
pub fn activity_partial(
    holds: &[TypedDocument<InventoryHold>],
    alerts: &[TypedDocument<CatalogAlert>],
) -> Html {
    html! {
        div class="grid" {
            article {
                header { strong { (icons::bookmark()) "Active TTL Holds (" (holds.len()) ")" } }
                @if holds.is_empty() {
                    p { "No active holds. Reserve a product above to create a 30 s TTL hold." }
                } @else {
                    ul {
                        @for doc in holds {
                            @let h = &doc.value;
                            @let cancel_url = format!("/holds/{}", h.hold_id);
                            li data-hold=(h.hold_id) {
                                code { (h.hold_id) } " — " (h.sku) " (qty " (h.quantity) ", " (h.customer) ") "
                                button type="button" class="secondary outline"
                                    style="width:auto; padding:0.15rem 0.5rem; margin-left:0.5rem;"
                                    hx-delete=(cancel_url) hx-target="#flash" hx-swap="innerHTML" {
                                    (icons::trash()) "Cancel"
                                }
                            }
                        }
                    }
                }
            }
            article {
                header { strong { (icons::bell()) "Change-Feed Alerts (" (alerts.len()) ")" } }
                @if alerts.is_empty() {
                    p { "Waiting for change-feed events (low stock <= 5 or released holds)." }
                } @else {
                    ul {
                        @for doc in alerts.iter().take(12) {
                            @let a = &doc.value;
                            li data-alert-kind=(a.kind) {
                                span class="badge" { (a.kind) } " " (a.message)
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Renders a green confirmation banner.
#[must_use]
pub fn flash_ok(message: &str) -> Html {
    html! {
        div class="flash-ok" role="status" { (message) }
    }
}

/// Renders a conflict/error banner.
#[must_use]
pub fn flash_err(message: &str) -> Html {
    html! {
        div class="flash-err" role="alert" { (icons::alert_triangle()) (message) }
    }
}
