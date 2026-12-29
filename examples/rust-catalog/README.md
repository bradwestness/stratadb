# StrataDB Rust Catalog Example (MASH Stack)

A self-contained retail catalog & inventory-hold storefront built with **Maud**, **Axum**, **HTMX**, vendored **Pico CSS**, inline **Lucide SVGs**, and `stratadb-client`.

## What It Showcases

- **Zero-container single-command boot:** Runs an embedded in-memory `strata-server` automatically when `STRATA_ENDPOINT` is unset, or connects to an existing `strata-node` / emulator container.
- **Hierarchical tuple keys & wildcard skip-scan:** Products live under `(department, category, brand, sku)` so prefix scans (`electronics:audio:*:*`) and wildcard skip-scans (`electronics:*:acoustix:*`) run with CEL filter pushdown (`doc.price_cents <= ... && doc.stock > 0`) and live query metrics.
- **Atomic JSON Patch preconditions:** Reserving stock uses `PatchOp::IncrementInt` with `precondition_cel: "doc.stock >= 1"` — returning `409 Conflict` cleanly on out-of-stock without read-modify-write races.
- **TTL holds & pull change feed:** Reservations create 30 s TTL documents in `holds`. Cancelling or letting a hold expire emits a tombstone containing the full previous document, which the background `FeedSubscription` worker consumes to atomically refund stock (with deterministic idempotency keys) and publish `low-stock` / `hold-released` alerts.

## Quick Start

```bash
# Zero-config embedded mode (starts an in-memory StrataDB node + Web Inspector automatically)
cargo run --manifest-path examples/rust-catalog/Cargo.toml

# Or connect to a running strata-node / emulator container
STRATA_ENDPOINT=http://127.0.0.1:7000 \
STRATA_INSPECTOR_URL=http://127.0.0.1:8080 \
  cargo run --manifest-path examples/rust-catalog/Cargo.toml
```

Open `http://127.0.0.1:3000` in your browser.

## Run Tests

```bash
cargo test --manifest-path examples/rust-catalog/Cargo.toml
```
