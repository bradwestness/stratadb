# StrataDB Roadmap

Strictly forward-looking plan organized in **Now / Next / Later** order for an iterative, simulation-first build. Completed milestones move to [CHANGELOG.md](CHANGELOG.md). Authoritative engineering contracts live in [specs/](specs/README.md).

## Now - Self-Hosted Connector Runtime

- **Connector Ecosystem (Phase 3 — Self-Hosted `strata-connect` Runtime):**
  - Dedicated pure-Rust sidecar (`strata-connect`) storing connector configs, leases, checkpoints, and dead-letter records in StrataDB system keyspaces (`_connect.*`) with built-in CEL transforms, native Rust connectors (Webhooks, Kafka/Redpanda, NATS, Meilisearch/OpenSearch, Postgres `pgoutput` migration source), pluggable gRPC/WASM plugin protocol, and a Connectors view in the Web Console.
