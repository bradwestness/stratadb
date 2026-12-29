//! Axum router and HTMX handlers for the StrataDB Rust MASH catalog example.

pub mod icons;
pub mod views;

use axum::Router;
use axum::extract::{Form, Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use serde::Deserialize;

use crate::catalog::{
    CatalogService, DEFAULT_HOLD_TTL_SECONDS, Product, ProductId, ReserveOutcome,
};

const PICO_CSS: &str = include_str!("../../assets/pico.min.css");
const HTMX_JS: &str = include_str!("../../assets/htmx.min.js");

/// Shared Axum state for the catalog web application.
#[derive(Clone)]
pub struct AppState {
    pub catalog: CatalogService,
    pub inspector_url: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub struct SearchParams {
    #[serde(default)]
    pub pattern: String,
    #[serde(default)]
    pub max_price: Option<String>,
    #[serde(default)]
    pub in_stock: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ProductForm {
    pub department: String,
    pub category: String,
    pub brand: String,
    pub sku: String,
    pub title: String,
    pub price_dollars: i64,
    pub stock: i64,
}

/// Builds the Axum router serving the MASH storefront, HTMX partials, and static assets.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/assets/pico.min.css", get(serve_pico_css))
        .route("/assets/htmx.min.js", get(serve_htmx_js))
        .route("/partials/products", get(products_partial))
        .route("/partials/activity", get(activity_partial))
        .route("/products", post(upsert_product))
        .route(
            "/products/{department}/{category}/{brand}/{sku}/reserve",
            post(reserve_product),
        )
        .route("/holds/{hold_id}", delete(cancel_hold))
        .with_state(state)
}

async fn serve_pico_css() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
        PICO_CSS,
    )
}

async fn serve_htmx_js() -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "application/javascript; charset=utf-8",
        )],
        HTMX_JS,
    )
}

async fn index(State(state): State<AppState>, Query(params): Query<SearchParams>) -> Response {
    let max_price = parse_optional_i64(params.max_price.as_deref());
    let in_stock = params.in_stock.as_deref() == Some("true");
    let query = match state
        .catalog
        .list_products(&params.pattern, max_price, in_stock)
        .await
    {
        Ok(q) => q,
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                views::flash_err(&format!("Failed to load products: {err}")),
            )
                .into_response();
        }
    };
    let holds = state.catalog.list_holds().await.unwrap_or_default();
    let alerts = state.catalog.list_alerts().await.unwrap_or_default();
    views::index_page(&query, &holds, &alerts, state.inspector_url.as_deref()).into_response()
}

async fn products_partial(
    State(state): State<AppState>,
    Query(params): Query<SearchParams>,
) -> Response {
    let max_price = parse_optional_i64(params.max_price.as_deref());
    let in_stock = params.in_stock.as_deref() == Some("true");
    match state
        .catalog
        .list_products(&params.pattern, max_price, in_stock)
        .await
    {
        Ok(q) => views::products_partial(&q).into_response(),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            views::flash_err(&format!("Query failed: {err}")),
        )
            .into_response(),
    }
}

async fn activity_partial(State(state): State<AppState>) -> Response {
    let holds = state.catalog.list_holds().await.unwrap_or_default();
    let alerts = state.catalog.list_alerts().await.unwrap_or_default();
    views::activity_partial(&holds, &alerts).into_response()
}

async fn upsert_product(State(state): State<AppState>, Form(form): Form<ProductForm>) -> Response {
    let product = Product {
        department: form.department.trim().to_owned(),
        category: form.category.trim().to_owned(),
        brand: form.brand.trim().to_owned(),
        sku: form.sku.trim().to_owned(),
        title: form.title.trim().to_owned(),
        price_cents: form.price_dollars.max(0).saturating_mul(100),
        stock: form.stock.max(0),
    };
    match state.catalog.upsert_product(&product).await {
        Ok(()) => with_refresh_trigger(
            StatusCode::OK,
            views::flash_ok(&format!("Saved {} ({})", product.title, product.sku)),
        ),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            views::flash_err(&format!("Save failed: {err}")),
        )
            .into_response(),
    }
}

async fn reserve_product(
    State(state): State<AppState>,
    Path((department, category, brand, sku)): Path<(String, String, String, String)>,
) -> Response {
    match state
        .catalog
        .reserve_stock(
            ProductId {
                department: &department,
                category: &category,
                brand: &brand,
                sku: &sku,
            },
            1,
            DEFAULT_HOLD_TTL_SECONDS,
            "web-demo",
        )
        .await
    {
        Ok(ReserveOutcome::Reserved { hold, remaining }) => with_refresh_trigger(
            StatusCode::OK,
            views::flash_ok(&format!(
                "Reserved 1 unit of {sku} (hold {}, {remaining} remaining; expires in {DEFAULT_HOLD_TTL_SECONDS}s)",
                hold.hold_id
            )),
        ),
        Ok(ReserveOutcome::OutOfStock { .. }) => (
            StatusCode::CONFLICT,
            views::flash_err(&format!(
                "Out of stock for {sku}: atomic CEL precondition (doc.stock >= 1) rejected the reservation."
            )),
        )
            .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            views::flash_err(&format!("Reservation failed: {err}")),
        )
            .into_response(),
    }
}

async fn cancel_hold(State(state): State<AppState>, Path(hold_id): Path<String>) -> Response {
    match state.catalog.cancel_hold(&hold_id).await {
        Ok(true) => with_refresh_trigger(
            StatusCode::OK,
            views::flash_ok(&format!(
                "Cancelled {hold_id}; change-feed worker will refund stock from the delete tombstone."
            )),
        ),
        Ok(false) => with_refresh_trigger(
            StatusCode::OK,
            views::flash_err(&format!("Hold {hold_id} already expired or was cancelled.")),
        ),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            views::flash_err(&format!("Cancel failed: {err}")),
        )
            .into_response(),
    }
}

fn with_refresh_trigger(status: StatusCode, body: impl IntoResponse) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert("HX-Trigger", HeaderValue::from_static("catalog-updated"));
    (status, headers, body).into_response()
}

fn parse_optional_i64(raw: Option<&str>) -> Option<i64> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|s| s.parse::<i64>().ok())
}
