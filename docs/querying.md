# Querying, Patching, Change Feed & Schema as Code

Examples illustrating StrataDB's hierarchical key model using a familiar Northwind-style **commerce** domain: `orders` (colocating each order header with its order details), `products` (catalog by category and supplier), and ephemeral `carts` (TTL-backed).

## Schema as Code (`strata/schema.yaml`)

Keyspaces, key hierarchies, tier profiles, TTLs, and secondary indexes are declared declaratively and applied via `ApplySchema` (plan on PR, apply on merge):

```yaml
namespace: storefront

keyspaces:
  orders:
    tier_profile: full
    key_levels:
      - { name: region, type: string }
      - { name: customer_id, type: string }
      - { name: order_id, type: uuid }
      - { name: detail_id, type: string } # "header", "line-001", "line-002", ...
    group_depth: 3 # atomic batches & local indexes within (region, customer_id, order_id)
    feed_images: new_and_old
    indexes:
      by_status:
        scope: global
        key_levels:
          - { name: status, type: string, from: "$.status" }
          - { name: order_id, type: uuid, from: "$key.order_id" }
      by_product:
        scope: global
        key_levels:
          - { name: product_id, type: string, from: "$.product_id" }
          - { name: order_id, type: uuid, from: "$key.order_id" }

  products:
    tier_profile: memory-object
    key_levels:
      - { name: category, type: string }
      - { name: supplier, type: string }
      - { name: product_id, type: string }
    group_depth: 1 # per category
    feed_images: new_and_old

  carts:
    tier_profile: memory-object
    ttl_seconds: 604800 # 7-day abandoned-cart TTL
    key_levels:
      - { name: region, type: string }
      - { name: customer_id, type: string }
      - { name: cart_id, type: uuid }
    group_depth: 2
    feed_images: new_and_old
```

## Key Patterns & Skip-Scan

With `orders` keyed by `(region, customer_id, order_id, detail_id)`:

| Pattern | Execution Strategy | Partitions Touched |
|---|---|---|
| `("us-west", "cust-alfki", order_id, "header")` | Point `Get` (single order header) | 1 |
| `("us-west", "cust-alfki", order_id, *)` | Contiguous prefix `Scan` (order header + all order details) | 1 (same transaction group) |
| `("us-west", "cust-alfki", *, *)` | Contiguous prefix `Scan` (all orders & details for one customer) | Only partitions overlapping `us-west:cust-alfki` |
| `("us-west", *, *, "header")` | **Skip-scan** (jumps past `line-*` details via `enc(prefix) \|\| 0xFF`) | Partitions overlapping `us-west` |
| `(*, "exotic-liquids", *)` on `products` | **Skip-scan** (all products for one supplier across every category) | All partitions |

## Rust Client Examples (Target Phase 7 Ergonomics)

### Point Read, Atomic Order-Detail Batch & Guarded Inventory Patch

```rust
// Order header and its line items share transaction group (region, customer_id, order_id),
// so updating both is atomic in a single partition with zero distributed 2PC.
let header_key = Key::tuple(["us-west", "cust-alfki"])
    .push_uuid(order_id)
    .push_str("header");
let line_key = Key::tuple(["us-west", "cust-alfki"])
    .push_uuid(order_id)
    .push_str("line-001");

// Atomic server-side JSON Patch with CEL precondition (no read-modify-write loop)
let product_key = Key::tuple(["beverages", "exotic-liquids", "chai"]);
products
    .patch(&product_key)
    .increment("/units_in_stock", -2)
    .when("doc.units_in_stock >= 2 && !doc.discontinued")
    .send()
    .await?;

orders
    .patch(&header_key)
    .set("/status", "shipped")
    .set("/shipped_via", "speedy-express")
    .when("doc.status == 'paid'")
    .send()
    .await?;
```

### Skip-Scan with CEL Filter Pushdown and Query Metrics

```rust
// Fetch every open order header in us-west over $250 without reading order detail lines
let pattern = KeyPattern::new()
    .eq("us-west")
    .any()            // skip-scan across customers
    .any()            // skip-scan across orders
    .eq("header");

let page = orders
    .scan(pattern)
    .filter("doc.status == 'open' && doc.total_cents >= 25000")
    .with_metrics(true)
    .limit(100)
    .send()
    .await?;

// Inspect selectivity / index advice when tuning queries
if let Some(metrics) = &page.metrics {
    println!(
        "examined={}, returned={}, seeks={}",
        metrics.keys_examined, metrics.docs_returned, metrics.seeks
    );
}
```

### Pull Change Feed with Consumer Groups

```rust
let mut stream = orders
    .subscribe("invoicing-service")
    .from_beginning()
    .start()
    .await?;

while let Some(event) = stream.next().await? {
    match event.kind {
        ChangeKind::Upsert { old, new } => { /* emit invoice when status transitions to paid */ }
        ChangeKind::Delete { old, reason } => {
            // `old` is always present; `reason` distinguishes Explicit vs Expired (TTL)
        }
    }
    stream.checkpoint(event.position).await?;
}
```
