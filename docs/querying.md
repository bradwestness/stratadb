# Querying, Patching, Change Feed & Schema as Code

Examples illustrating StrataDB's hierarchical key model using a cloud/IoT **device fleet** keyspace (`devices`) and an ephemeral **alerts** keyspace (`alerts`).

## Schema as Code (`strata/schema.yaml`)

Keyspaces, key hierarchies, tier profiles, TTLs, and secondary indexes are declared declaratively and applied via `ApplySchema` (plan on PR, apply on merge):

```yaml
namespace: fleet

keyspaces:
  devices:
    tier_profile: full
    key_levels:
      - { name: region, type: string }
      - { name: site, type: string }
      - { name: zone, type: string }
      - { name: kind, type: string }
      - { name: device_id, type: uuid }
    group_depth: 2 # atomic batches & local indexes within (region, site)
    feed_images: new_and_old
    indexes:
      by_firmware:
        scope: global
        key_levels:
          - { name: firmware, type: string, from: "$.firmware" }
          - { name: device_id, type: uuid, from: "$key.device_id" }
      by_status:
        scope: local # synchronous inside (region, site)
        key_levels:
          - { name: status, type: string, from: "$.status" }
          - { name: device_id, type: uuid, from: "$key.device_id" }

  alerts:
    tier_profile: memory-object
    ttl_seconds: 604800 # 7-day default TTL
    key_levels:
      - { name: region, type: string }
      - { name: severity, type: string }
      - { name: alert_id, type: uuid }
    group_depth: 1
    feed_images: new_and_old
```

## Key Patterns & Skip-Scan

With `devices` keyed by `(region, site, zone, kind, device_id)`:

| Pattern | Execution Strategy | Partitions Touched |
|---|---|---|
| `("us-west", "dc-01", "rack-04", "sensor", dev_id)` | Point `Get` | 1 |
| `("us-west", "dc-01", *, *, *)` | Contiguous prefix `Scan` | Only partitions overlapping `us-west:dc-01` |
| `("us-west", *, "rack-04", "sensor", *)` | **Skip-scan** (jumps to next distinct `site` via `enc(prefix) \|\| 0xFF`) | Partitions overlapping `us-west` |
| `(*, *, *, "sensor", *)` | Fan-out skip-scan (with optional `QueryMetrics` advice) | All partitions |

## Rust Client Examples (Target Phase 7 Ergonomics)

### Point Read, Atomic Patch & Optimistic Concurrency

```rust
let key = Key::tuple(["us-west", "dc-01", "rack-04", "sensor"])
    .push_uuid(device_id);

// Atomic server-side JSON Patch with CEL precondition (no read-modify-write loop)
devices
    .patch(&key)
    .set("/firmware", "2.5.0")
    .increment("/metrics/restarts", 1)
    .set("/status", "healthy")
    .when("doc.status != 'decommissioned'")
    .send()
    .await?;
```

### Prefix & Skip-Scan with CEL Filter Pushdown and Query Metrics

```rust
let pattern = KeyPattern::new()
    .eq("us-west")
    .any()            // skip-scan over all sites
    .eq("rack-04")
    .eq("sensor")
    .any();

let page = devices
    .scan(pattern)
    .filter("doc.metrics.temp_c > 75.0 && doc.status == 'degraded'")
    .with_metrics(true)
    .limit(100)
    .send()
    .await?;

// Inspect selectivity / index advice when tuning queries
if let Some(metrics) = &page.metrics {
    println!("examined={}, returned={}, seeks={}",
        metrics.keys_examined, metrics.docs_returned, metrics.seeks);
}
```

### Pull Change Feed with Consumer Groups

```rust
let mut stream = devices
    .subscribe("alerting-pipeline")
    .from_beginning()
    .start()
    .await?;

while let Some(event) = stream.next().await? {
    match event.kind {
        ChangeKind::Upsert { old, new } => { /* alert on status transition */ }
        ChangeKind::Delete { old, reason } => {
            // `old` is always present; `reason` distinguishes Explicit vs Expired (TTL)
        }
    }
    stream.checkpoint(event.position).await?;
}
```
