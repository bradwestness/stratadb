# StrataDB Redpanda Connect (Benthos) Plugin

Official Go input and output plugins (`stratadb`) for [Redpanda Connect](https://docs.redpanda.com/redpanda-connect/) (Benthos v4), built on [`sdks/go`](../../sdks/go). Unlocks 200+ downstream destinations and upstream sources (Kafka, Redpanda, NATS, SQS, ClickHouse, Snowflake, Elasticsearch, Postgres, S3, and HTTP webhooks).

## Capabilities

- **`stratadb` Input:** Gap-free `snapshot_handoff` bootstrap (`Snapshot` → `Subscribe`) or `checkpoint`/`earliest` CDC streaming across all discovered partitions (`GetRouting`), committing durable `Checkpoint` cursors strictly on downstream `Ack`.
- **`stratadb` Output:** Automatic `put`/`delete` dispatch (`operation: auto`), Bloblang-interpolated hierarchical tuple keys (`key_components`), deterministic SHA-256 idempotency keys, TTL support (`ttl_seconds`), and atomic `Batch` flushes.
- **Metadata emitted on every input message:** `strata_namespace`, `strata_keyspace`, `strata_partition_id`, `strata_key` (JSON array), `strata_op` (`snapshot` | `upsert` | `delete`), `strata_epoch`, `strata_position`, `strata_committed_at_micros`, `strata_delete_reason`.

## Build & Run

```bash
cd connectors/redpanda-connect
go test -v ./...
go build -o stratadb-connect ./cmd/stratadb-connect
./stratadb-connect -c ./examples/strata-to-http.yaml
```

## Example Pipelines

- [`examples/cdc-to-kafka.yaml`](examples/cdc-to-kafka.yaml) — Stream StrataDB snapshot + live CDC to Kafka / Redpanda.
- [`examples/kafka-to-strata.yaml`](examples/kafka-to-strata.yaml) — Ingest Kafka topics into StrataDB with Bloblang key mapping and atomic batching.
- [`examples/strata-to-http.yaml`](examples/strata-to-http.yaml) — Fan out StrataDB changes to an HTTP webhook.
