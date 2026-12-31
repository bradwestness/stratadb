# StrataDB Roadmap

Strictly forward-looking plan organized in **Now / Next / Later** order for an iterative, simulation-first build. Completed milestones move to [CHANGELOG.md](CHANGELOG.md). Authoritative engineering contracts live in [specs/](specs/README.md).

## Now - Ecosystem & Multi-Region Extensions

- Cloud KMS provider adapter crates (AWS KMS, GCP Cloud KMS, Azure Key Vault, HashiCorp Vault) implementing `strata_node::security::KeyManagementService`.
- Active-passive automated DR failover orchestration and cross-region read replicas.

## Next - Connectors, Lakehouse Export & Multi-Tenant Demos

- **Connector Ecosystem (Phase 1 — Third-Party Ecosystem Plugins):**
  - **Redpanda Connect (Benthos) Go plugin** (`stratadb` input & output built on `sdks/go`, unlocking 200+ destinations including Kafka, NATS, SQS, ClickHouse, Snowflake, Elasticsearch, and HTTP webhooks).
  - **Kafka Connect JVM plugin** (`StrataSourceConnector` via `SnapshotWithHandoff` + `Subscribe(FromCheckpoint)` and `StrataSinkConnector` via idempotent `Batch`/`Put`/`Delete` built on `sdks/jvm`).
  - **Python ELT connector** (`dlt` / Airbyte source built on `sdks/python`).
- **Connector Ecosystem (Phase 2 — Zero-Egress Lakehouse Export):**
  - Pure-Rust **Parquet / Apache Iceberg exporter** writing analytics tables from StrataDB change feeds & snapshots directly into the same S3/GCS/Azure object-store bucket (zero cloud egress, instant DuckDB / Trino / Spark queries).
- **Focused YouTube Demo Series (Next — Security & Polyglot):**
  - *Multi-Tenant Security & 6-Language Polyglot Interop*: Namespace OIDC/JWT RBAC with automatic token refresh, client-side AES-256-GCM `FieldEncryptor`, and live cross-language reads/writes across Rust, TypeScript, Python, Go, C#/.NET, and Java/Kotlin.

## Later - Self-Hosted Connector Runtime & Deep-Dive Systems Demos

- **Connector Ecosystem (Phase 3 — Self-Hosted `strata-connect` Runtime):**
  - Dedicated pure-Rust sidecar (`strata-connect`) storing connector configs, leases, checkpoints, and dead-letter records in StrataDB system keyspaces (`_connect.*`) with built-in CEL transforms, native Rust connectors (Webhooks, Kafka/Redpanda, NATS, Meilisearch/OpenSearch, Postgres `pgoutput` migration source), pluggable gRPC/WASM plugin protocol, and a Connectors view in the Web Console.
- **Focused YouTube Demo Series (Later — Simulation & Internals):**
  - *Under the Hood: Deterministic Simulation Testing (`strata-sim`)*: Reproducibly injecting torn writes, object-store faults (`OS1`–`OS12`), clock skew, and network partitions on a single seed to verify invariants `I1`–`I9` deterministically in milliseconds.
