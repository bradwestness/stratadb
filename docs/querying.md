# Querying, Patching, Change Feed & Schema as Code

Examples illustrating StrataDB's hierarchical key model using a familiar **storefront** domain:
- **`products`** — a deep hierarchical catalog (`department:category:brand:model:sku`) showing natural prefix scans, skip-scans, hot-prefix splits, and concurrent field patches (pricing, warehouse stock, ratings)
- **`orders`** — customer orders and line items (`region:customer_id:order_id:line_id`) showing transaction groups for atomic multi-key writes and pull-model change feeds
- **`carts`** — ephemeral shopping carts showing automatic TTL expiry into the change feed

## Schema as Code (`strata/schema.yaml`)

Keyspaces, key hierarchies, tier profiles, TTLs, and secondary indexes are declared declaratively and applied via `ApplySchema` (plan on PR, apply on merge):

```yaml
namespace: storefront

keyspaces:
  products:
    tier_profile: full
    key_levels:
      - { name: department, type: string }
      - { name: category, type: string }
      - { name: brand, type: string }
      - { name: model, type: string }
      - { name: sku, type: string }
    group_depth: 2 # atomic batches & local indexes within (department, category)
    feed_images: new_and_old
    indexes:
      by_sku:
        scope: global
        key_levels:
          - { name: sku, type: string, from: "$key.sku" }
      by_status:
        scope: local # synchronous inside (department, category)
        key_levels:
          - { name: status, type: string, from: "$.status" }
          - { name: sku, type: string, from: "$key.sku" }

  orders:
    tier_profile: full
    key_levels:
      - { name: region, type: string }
      - { name: customer_id, type: string }
      - { name: order_id, type: uuid }
      - { name: line_id, type: string } # "summary", "item-001", "item-002", ...
    group_depth: 3 # order summary + line items stay atomic in one partition
    feed_images: new_and_old
    indexes:
      by_status:
        scope: global
        key_levels:
          - { name: status, type: string, from: "$.status" }
          - { name: order_id, type: uuid, from: "$key.order_id" }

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

With `products` keyed by `(department, category, brand, model, sku)`:

| Pattern | Execution Strategy | Partitions Touched |
|---|---|---|
| `("electronics", "audio", "acoustix", "pro-5", "sku-4821")` | Point `Get` | 1 |
| `("electronics", "audio", *, *, *)` | Contiguous prefix `Scan` (all audio products) | Only partitions overlapping `electronics:audio` |
| `("electronics", *, "acoustix", *, *)` | **Skip-scan** (jumps to next distinct `category` via `enc(prefix) \|\| 0xFF`) | Partitions overlapping `electronics` |
| `(*, *, "acoustix", *, *)` | Fan-out skip-scan (with optional `QueryMetrics` index advice) | All partitions |

And with `orders` keyed by `(region, customer_id, order_id, line_id)`:
- `("us-west", "cust-42", order_id, *)` fetches an entire order and all of its line items in a single partition scan (one transaction group).
- `("us-west", "cust-42", *, *)` fetches a customer's complete order history in one contiguous range.

## Rust Client Examples (Target Phase 7 Ergonomics)

### Concurrent Guarded JSON Patch (No Read-Modify-Write Loops)

Different services can patch independent fields of the same product document concurrently without overwriting each other:

```rust
let product_key = Key::tuple(["electronics", "audio", "acoustix", "pro-5", "sku-4821"]);

// Warehouse service reserves stock atomically with a CEL precondition
products
    .patch(&product_key)
    .increment("/inventory/us_west", -2)
    .when("doc.inventory.us_west >= 2 && doc.status == 'active'")
    .send()
    .await?;

// Pricing service updates price independently without contending with inventory updates
products
    .patch(&product_key)
    .set("/price_cents", 29900)
    .set("/promo_badge", "spring-sale")
    .send()
    .await?;
```

### Skip-Scan with CEL Filter Pushdown and Query Metrics

```rust
// Find all in-stock Acoustix electronics under $350 across every category
let pattern = KeyPattern::new()
    .eq("electronics")
    .any()            // skip-scan over categories
    .eq("acoustix")
    .any()
    .any();

let page = products
    .scan(pattern)
    .filter("doc.price_cents < 35000 && doc.inventory.us_west > 0")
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
// Search indexer, cache invalidator, and analytics warehouse each read at their own pace
let mut stream = products
    .subscribe("search-indexer")
    .from_beginning()
    .start()
    .await?;

while let Some(event) = stream.next().await? {
    match event.kind {
        ChangeKind::Upsert { old, new } => { /* update search document */ }
        ChangeKind::Delete { old, reason } => {
            // `old` is always present; `reason` distinguishes Explicit vs Expired (TTL)
        }
    }
    stream.checkpoint(event.position).await?;
}
```
