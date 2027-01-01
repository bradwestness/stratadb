# StrataDB Roadmap

Strictly forward-looking plan organized in **Now / Next / Later** order for an iterative, simulation-first build. Completed milestones move to [CHANGELOG.md](CHANGELOG.md). Authoritative engineering contracts live in [specs/](specs/README.md).

## Now - Zero-Egress Lakehouse Export

- **Connector Ecosystem (Phase 2 — Zero-Egress Lakehouse Export):**
  - Pure-Rust **Parquet / Apache Iceberg exporter** writing analytics tables from StrataDB change feeds & snapshots directly into the same S3/GCS/Azure object-store bucket (zero cloud egress, instant DuckDB / Trino / Spark queries).

## Next - Self-Hosted Connector Runtime

- **Connector Ecosystem (Phase 3 — Self-Hosted `strata-connect` Runtime):**
  - Dedicated pure-Rust sidecar (`strata-connect`) storing connector configs, leases, checkpoints, and dead-letter records in StrataDB system keyspaces (`_connect.*`) with built-in CEL transforms, native Rust connectors (Webhooks, Kafka/Redpanda, NATS, Meilisearch/OpenSearch, Postgres `pgoutput` migration source), pluggable gRPC/WASM plugin protocol, and a Connectors view in the Web Console.
