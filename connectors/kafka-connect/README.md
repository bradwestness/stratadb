# StrataDB Kafka Connect Plugin

Apache Kafka Connect **Source** and **Sink** connectors for StrataDB, built on the zero-dependency Java 21+ JVM SDK (`sdks/jvm`).

## Connectors

- **`io.stratadb.connect.StrataSourceConnector`** (`StrataSourceTask`):
  - Discovers active keyspace partitions via `StrataAdmin/GetRouting` and balances them across `tasks.max`.
  - Gap-free `snapshot_handoff` bootstrap (preserving page-1 `snapshot_position` across multi-page snapshots) into continuous `StrataFeed/Subscribe` streaming.
  - Integrates with Kafka Connect's offset store **and** commits durable StrataDB `StrataFeed/Checkpoint` cursors in `commitRecord` / `commit` only after Kafka broker acknowledgement.
  - Emits either full CDC JSON envelopes (`strata.emit.envelope=true`) or raw document JSON with null tombstones on deletes (`strata.emit.envelope=false`), plus `strata.*` Kafka headers.

- **`io.stratadb.connect.StrataSinkConnector`** (`StrataSinkTask`):
  - Writes Kafka records (JSON strings, UTF-8 JSON bytes, `Map`, or schemaful Connect `Struct`) into StrataDB via atomic `Batch` / `Put` / `Delete` RPCs.
  - Supports Kafka null tombstones (`strata.delete.on.null=true`), dotted `strata.key.fields` extraction or Kafka record key tuples, optional `strata.ttl.seconds`, and Kafka-offset-scoped idempotency keys (`kafka:{topic}:{partition}:{offset}`).

## Build & Install (`plugin.path`)

```bash
# Install the local JVM SDK artifact first
mvn -f sdks/jvm/pom.xml install -DskipTests

# Package the Kafka Connect plugin + runtime dependencies
mvn -f connectors/kafka-connect/pom.xml package

# Copy target/stratadb-kafka-connect-*.jar and target/plugin/*.jar into your Kafka Connect plugin.path
```

## Example Configurations

- [`examples/strata-source.json`](examples/strata-source.json) — Stream StrataDB `storefront/orders` CDC to Kafka topic `strata.storefront.orders`.
- [`examples/strata-sink.json`](examples/strata-sink.json) — Sink Kafka topic `orders.events` into StrataDB `storefront/orders` with tombstone deletes and 30-day TTL.
