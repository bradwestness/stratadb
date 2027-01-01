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

## Rust Client Examples (`stratadb-client`)

### Concurrent Guarded JSON Patch (No Read-Modify-Write Loops)

Different services can patch independent fields of the same product document concurrently without overwriting each other:

```rust
let ks = KeyspaceRef::new("default", "products");
let product_key = [
    KeyElement::str("electronics"),
    KeyElement::str("audio"),
    KeyElement::str("acoustix"),
    KeyElement::str("pro-5"),
    KeyElement::str("sku-4821"),
];

// Warehouse service reserves stock atomically with a CEL precondition
client
    .patch(
        &ks,
        &product_key,
        &[PatchOp::IncrementInt {
            path: "/inventory/us_west".to_owned(),
            delta: -2,
        }],
        PatchOptions {
            precondition_cel: Some(
                "doc.inventory.us_west >= 2 && doc.status == 'active'".to_owned(),
            ),
            ..PatchOptions::default()
        },
    )
    .await?;

// Pricing service updates price independently without contending with inventory updates
client
    .patch(
        &ks,
        &product_key,
        &[
            PatchOp::Set {
                path: "/price_cents".to_owned(),
                json_value: Bytes::from_static(b"29900"),
            },
            PatchOp::Set {
                path: "/promo_badge".to_owned(),
                json_value: Bytes::from_static(br#""spring-sale""#),
            },
        ],
        PatchOptions::default(),
    )
    .await?;
```

### Skip-Scan with CEL Filter Pushdown and Query Metrics

```rust
// Find all in-stock Acoustix electronics under $350 across every category
let pattern = KeyPattern::new()
    .eq(KeyElement::str("electronics"))
    .any()            // skip-scan over categories
    .eq(KeyElement::str("acoustix"))
    .any()
    .any();

let page = client
    .scan_all_partitions_with_metrics(
        &ks,
        &pattern,
        ScanOptions {
            filter_cel: Some(
                "doc.price_cents < 35000 && doc.inventory.us_west > 0".to_owned(),
            ),
            populate_metrics: true,
            limit: 100,
            ..ScanOptions::default()
        },
    )
    .await?;

// Inspect selectivity / index advice when tuning queries
if let Some(metrics) = &page.metrics {
    println!(
        "examined={}, returned={}, seeks={}",
        metrics.keys_examined, metrics.documents_returned, metrics.skip_seeks
    );
}
```

### Bounded Range Deletion (`DeleteRange`)

Delete up to `max_deletes` (default `256`, max `4,096`) live documents in a half-open key range `[start_key, end_key)` while atomically removing their local secondary index entries:

```rust
let start = [KeyElement::str("electronics"), KeyElement::str("legacy")];
let end = [KeyElement::str("electronics"), KeyElement::str("legacy~")];
let mut res = client
    .delete_range(&products_ks, Some(&start), Some(&end), 500, None)
    .await?;
while res.has_more {
    res = client
        .delete_range_from_cursor(&products_ks, res.next_start_key, Some(&end), 500, None)
        .await?;
}
```

### Change-Feed Workers (`CompetingFeedConsumer`)

For event-driven workers, webhooks, and projections, use **`CompetingFeedConsumer` (`StrataFeed::Consume`)** with its default settings. Out of the box, it preserves **strict per-key FIFO ordering** (`KEY_STICKY`) while fanning out distinct keys across an arbitrary number of workers (`N >> P`) with zero external broker, zero rebalance storms, automatic visibility leases (`30 s`), poison-record DLQ isolation (`5` attempts), and graceful `drain()` on `SIGTERM` (releasing in-flight leases with delivery-attempt refund):

```rust
// Default competing consumer: 50 KEDA pods can process a 1-partition keyspace concurrently
// while preserving strict per-key FIFO ordering (30s lease, 5 max attempts).
let cfg = CompetingConsumerConfig::new("fulfillment-workers", "pod-fulfillment-7f9b")
    .with_max_in_flight(16);
let mut consumer = CompetingFeedConsumer::new(client.clone(), orders_ks.clone(), cfg);

if let Some(batch) = consumer.next_batch().await? {
    for ev in &batch {
        match handle_order_event(&ev.change).await {
            Ok(()) => consumer.ack(&ev.partition_id, vec![ev.delivery_id]).await?,
            Err(msg) => consumer.nack(&ev.partition_id, ev.delivery_id, msg, false).await?,
        }
    }
}

// On Kubernetes SIGTERM / preStop: release in-flight leases with attempt refund
consumer.drain().await;
```

#### Advanced Escape Hatches (`Subscribe` & `UNORDERED`)

You rarely need to leave default `CompetingFeedConsumer`, except in two specific cases:

- **Single hot-key bottleneck with a strictly idempotent handler:** Pass `.with_mode(ConsumeMode::Unordered)` on `CompetingConsumerConfig` to allow concurrent processing of repeated writes to the same key.
- **Cross-key commit order or external offset management:** Use the low-level **`Subscribe`** stream (or `LiveFeedProcessor`, capped at `<= P` workers via `{ks}.leases.{consumer}`) for ordered ledgers, log replay, continuous exports, and CDC connectors that manage their own cursors:

```rust
// Low-level per-partition ordered pull stream (Subscribe)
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
