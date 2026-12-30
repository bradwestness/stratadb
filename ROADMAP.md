# StrataDB Roadmap

Strictly forward-looking plan organized in **Now / Next / Later** order for an iterative, simulation-first build. Completed milestones move to [CHANGELOG.md](CHANGELOG.md). Authoritative engineering contracts live in [specs/](specs/README.md).

## Now - Ecosystem, Multi-Region Extensions & Developer Video Series

- Cloud KMS provider adapter crates (AWS KMS, GCP Cloud KMS, Azure Key Vault, HashiCorp Vault) implementing `strata_node::security::KeyManagementService`.
- Active-passive automated DR failover orchestration and cross-region read replicas.
- **Focused YouTube Demo Series (Now — Core Quickstart & Differentiators):**
  - *Zero-to-App in 3 Minutes*: Local `strata-node dev`, built-in Observability Portal & Read-Only Document Explorer (Namespace/Keyspace/Prefix tree, CEL filter builder, syntax-highlighted JSON), and `examples/rust-catalog` + `examples/aspire-catalog` (Testcontainers & .NET Aspire).
  - *Hierarchical Tuple Keys, Skip-Scan & Atomic Inventory Holds*: Modeling `(department, category, brand, sku)` tuples, wildcard skip-scans + CEL filters with `QueryMetrics`, acting on live `GetIndexAdvice`, and atomic `Patch` preconditions + TTL holds + change-feed stock refunds.
  - *Surviving Crashes, Disk Loss & Split-Brain*: Live 3-node S3 container chaos (`scripts/run-cluster-integration.sh --mode container`) demonstrating RF=3 zero-seed bootstrap, primary `SIGKILL` failover, local journal wipe + cold S3 recovery, `DrainNode` + `SplitPartition`, RF=2 shrink/regrow, bridge network-partition fencing, and `strata-bench verify-chaos` RPO 0 proof.
  - *One Commit Log for Everything*: Live `Watch` queries (`ENTERED`/`UPDATED`/`LEFT`), `LiveChangeFeedProcessor` + dead-letter replay, key version `History`, point-in-time `Get(as_of_micros)`, and server-side `Aggregate` pushdown.

## Next - Operations, Performance & Multi-Tenant Demos

- **Focused YouTube Demo Series (Next — Production Ops, Cost & Security):**
  - *Production Observability Out of the Box*: Production-safe `--web-ui observability` portal (2 s cached CPU/RAM/disk meters, latency histograms, sibling Cluster Nodes), bundled `deploy/observability/` Prometheus alerts + Grafana dashboard, and correlated OTLP `/v1/traces`, `/v1/logs` (`traceId`/`spanId`), and `/v1/metrics` export (Datadog, Splunk, Grafana, Aspire).
  - *Scale-to-Zero vs. Full Tier*: Comparing `object`, `memory-object`, and `full` live with `strata-bench` (`oltp`, `query`, `stream`), stateless cold-start & `STFN` takeover, and object-store request cost trade-offs.
  - *Multi-Tenant Security & 6-Language Polyglot Interop*: Namespace OIDC/JWT RBAC with automatic token refresh, client-side AES-256-GCM `FieldEncryptor`, and live cross-language reads/writes across Rust, TypeScript, Python, Go, C#/.NET, and Java/Kotlin.

## Later - Deep-Dive Systems Demos

- **Focused YouTube Demo Series (Later — Simulation & Internals):**
  - *Under the Hood: Deterministic Simulation Testing (`strata-sim`)*: Reproducibly injecting torn writes, object-store faults (`OS1`–`OS12`), clock skew, and network partitions on a single seed to verify invariants `I1`–`I9` deterministically in milliseconds.
