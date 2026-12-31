# Querying, Patching, Change Feed & Schema as Code

Examples illustrating StrataDB's hierarchical key model using a familiar **storefront** domain:
- **`products`** — a deep hierarchical catalog (`department:category:brand:model:sku`) showing natural prefix scans, skip-scans, hot-prefix splits, and concurrent field patches (pricing, warehouse stock, ratings)
- **`orders`** — customer orders and line items (`region:customer_id:order_id:line_id`) showing transaction groups for atomic multi-key writes and pull-model change feeds
- **`carts`** — ephemeral shopping carts showing automatic TTL expiry into the change feed

## Schema as Code (`strata/schema.yaml`)

Keyspaces, key hierarchies, tier profiles, TTLs, and secondary indexes are declared declaratively and applied via `ApplySchema` (plan on PR, apply on merge):

```yaml
namespace: storefront

access:
  read: ["storefront.reader"]
  write: ["storefront.writer"]
  admin: ["storefront.admin"] # validated against AC-05 self-lockout on ApplySchema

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

### Bounded Range Deletion (`DeleteRange`)

Delete up to `max_deletes` (default `256`, max `4,096`) live documents in a half-open key range `[start_key, end_key)` while atomically removing their local secondary index entries:

```rust
let mut start = Some(vec![KeyElement::str("electronics"), KeyElement::str("legacy")]);
let end = Some(vec![KeyElement::str("electronics"), KeyElement::str("legacy~")]);
loop {
    let res = client
        .delete_range(&products_ks, start.as_deref(), end.as_deref(), 500, None)
        .await?;
    if !res.has_more {
        break;
    }
    start = res.next_start_key_tuple;
}
```

### Pull Change Feed (`Subscribe`) vs. Brokerless Competing Consumers (`Consume`)

- Use **`CompetingFeedConsumer` (`StrataFeed::Consume`)** when you want **KEDA-friendly horizontal worker scaling beyond physical partition count (`N >> P`)** with zero external broker:
  - **`ConsumeMode::KeySticky` (default):** Strict per-key ordering while fanning out distinct keys across all workers.
  - **`ConsumeMode::Unordered`:** Maximum concurrency even on a single hot key for idempotent handlers.
  - Graceful `drain()` on `SIGTERM` immediately releases in-flight leases and refunds delivery attempts so scale-in never triggers false poison DLQ entries.
- Use **`Subscribe` + `LiveFeedProcessor`** when you need strict cross-key per-partition commit ordering (`<= P` workers via `{ks}.leases.{consumer}`).

```rust
// Brokerless competing consumer: 50 KEDA pods can process a 1-partition keyspace concurrently
let mut consumer = CompetingFeedConsumer::new(
    client.clone(),
    orders_ks.clone(),
    "fulfillment-workers",
    "pod-fulfillment-7f9b",
    CompetingConsumerConfig::default(), // ConsumeMode::KeySticky, 30s lease, 5 max attempts
);

let outcome = consumer
    .poll_and_process(16, |ev| async move {
        // Process ev.change; returning Ok(()) acks, Err(msg) nacks/requeues (DLQ after max attempts)
        handle_order_event(&ev.change).await
    })
    .await?;

// On Kubernetes SIGTERM / preStop: release in-flight leases with attempt refund
consumer.drain().await?;
```

```rust
// Strict per-partition ordered pull stream (Subscribe)
let mut stream = client
    .subscribe(
        &products_ks,
        "search-indexer",
        FeedStartMode::Beginning,
        OnPositionExpired::Stop,
        128,
    )
    .await?;

while let Some(item) = stream.next_event().await? {
    if let FeedItemEvent::Change(ev) = item {
        // ev.old_json is always populated on deletes; ev.is_delete distinguishes deletes
    }
}
```

## Live Queries (`Watch`), Time-Travel (`History` / `as_of`), and Aggregate Pushdown

### Live Queries (`StrataFeed::Watch`)

`Watch` subscribes to membership transitions (`ENTERED`, `UPDATED`, `LEFT`) for any hierarchical `KeyPattern` plus optional `filter_cel`:
- Setting `include_initial: true` streams all currently matching documents from a consistent linearizable snapshot cut as `ENTERED`, emits `initial_sync_complete: true`, and then tails live transitions strictly after the snapshot position with zero gaps or duplicates.
- When a document's fields change so `filter_cel` flips from `false` to `true`, `Watch` emits `ENTERED`; updates that remain matching emit `UPDATED`; updates that stop matching (as well as explicit deletes and TTL expirations) emit `LEFT`.
- Over HTTP, `POST /strata.v1.StrataFeed/Watch` returns a bounded JSON batch by default, or streams continuous Server-Sent Events (`event: watch`, `event: initial_sync_complete`, `event: heartbeat`) when `Accept: text/event-stream` is sent.

```rust
let mut watch = client
    .watch(
        &ks,
        &KeyPattern::new().eq(KeyElement::str("electronics")).any(),
        WatchOptions {
            filter_cel: Some("doc.stock <= 5".into()),
            partition_id: "p0".into(),
            include_initial: true,
            max_batch_size: 100,
        },
    )
    .await?;

while let Some(item) = watch.next_item().await? {
    match item {
        WatchItemEvent::Event(ev) => println!("{:?} {:?}", ev.transition, ev.key),
        WatchItemEvent::InitialSyncComplete => println!("initial snapshot complete"),
        _ => {}
    }
}
```

### Time-Travel Reads (`Get(as_of_micros)` and `History`)

Every partition's commit log and archived object-store segments retain ordered historical versions and delete tombstones (including before-images):
- `StrataData::History` returns chronologically ordered versions and tombstones for an exact key with optional `since_micros`, `as_of_micros`, `limit` (default 100, max 1000), and `reverse` ordering.
- `StrataData::Get` accepts an optional `as_of_micros` UTC microsecond timestamp (`client.get_as_of(...)`) to resolve the exact document state at that point in time (returning `None` before creation or after deletion).

### Server-Side Aggregate Pushdown (`StrataData::Aggregate`)

`StrataData::Aggregate` computes `COUNT`, `SUM`, `MIN`, `MAX`, and `AVG` on the server over a `KeyPattern` + optional `filter_cel`, with optional `GROUP BY` dimensions referencing tuple key levels (`"key[0]"`) or JSON document paths (`"/brand"` or `"doc.brand"`). Memory is strictly bounded (`MAX_AGGREGATE_GROUPS = 10_000` distinct buckets, max 8 `group_by` fields, max 16 metrics) and results are returned in deterministic lexicographic bucket order.

```rust
let agg = client
    .aggregate(
        &ks,
        &KeyPattern::new().eq(KeyElement::str("electronics")).any(),
        AggregateOptions {
            filter_cel: Some("doc.stock > 0".into()),
            group_by: vec!["key[0]".into(), "doc.brand".into()],
            metrics: vec![
                AggregateSpec { alias: "count".into(), op: AggregateOp::Count, field_path: String::new() },
                AggregateSpec { alias: "avg_price".into(), op: AggregateOp::Avg, field_path: "/price".into() },
            ],
            consistency: Some(ReadMode::Linearizable),
            include_metrics: true,
        },
    )
    .await?;
```
