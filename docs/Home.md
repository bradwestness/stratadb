# StrataDB

**A horizontally scaling, hierarchical-key document database built on pluggable cloud object storage — whose per-partition commit log is also its change feed.**

StrataDB is a cloud-agnostic Rust database engineered around a simple thesis: you do not need to maintain Raft or a monolithic cluster controller to get horizontal writes, millisecond commits, RPO 0 failover, and a Cosmos-style pull change feed. Single-writer partitions replicate a fenced append-only log across two availability zones (or write directly to object storage in stateless profiles), while **any cloud's PaaS object storage** (AWS S3, Azure Blob Storage, Google Cloud Storage, Cloudflare R2, MinIO/S3-compatible, or a local directory) acts as the configuration master, cold tier, and durable archive.

## Key Capabilities

- **Hierarchical tuple keys, range-partitioned:** Arbitrary-depth ordered keys (`Department:Category:Brand:Model:Sku`) with contiguous prefix scans, automatic hot-prefix splits, and wildcard skip-scan.
- **Pluggable PaaS object storage:** Four minimal seam traits (`ObjectStore`, `LogDevice`, `Transport`, `Clock`) certified by an executable conformance suite (`OS1`–`OS11`, `LD1`–`LD4`, `CK1`–`CK3`).
- **Composable tier profiles:** Choose `object` (stateless, zero local disk), `memory-object` (stateless + in-memory cache/warm followers), or `full` (two-zone RF-2 replicated log for ~1–3 ms commits with RPO 0 failover).
- **The commit log *is* the change feed:** Unlimited pull consumers with zero per-consumer server state, transparent split lineage, and every delete emitting a tombstone with the previous document.
- **Atomic JSON Patch & TTL:** Guarded partial updates with optional CEL preconditions applied in log order, plus immediate TTL expiry swept into the change feed.
- **Deterministic simulation from day one:** Engine crates are generic over `Env` with zero ambient clocks or OS randomness for exact bit-for-bit fault replay in `strata-sim`.

## Documentation

- **[[Installation & Deployment|deployment]]** — Zero-config `strata-node dev`, `STRATA_STORE_URL`, `strata-cli init`, VMs/Tailscale, serverless, and Kubernetes deployment.
- **[[Architecture|architecture]]** — System diagrams, storage tiers (`L1`/`L2`/`L3`), write/read/failover/split flows, and workspace layout.
- **[[Design|design]]** — Detailed protocol, fenced log replication, tier profiles, secondary indexing, and security design.
- **[[Querying, Patch & Change Feed|querying]]** — Storefront examples (`products`, `orders`, `carts`), skip-scan, CEL filters, atomic JSON Patch, pull change feed, TTL, and schema as code.
- **[[Zero-Egress Lakehouse Export|lakehouse-export]]** — Pure-Rust Parquet & Apache Iceberg v2 export directly into your object-store bucket (`strata-cli export`, DuckDB, Trino, Spark, PyIceberg).
- **[[Pluggable Substrates|substrates]]** — AWS S3, Azure Blob, GCS, Cloudflare R2, MinIO, local filesystem, and the `OS1`–`OS12` capability contract.
- **[[Operations Guide|operations]]** — Failure modes (RPO/RTO), graduated backpressure, rolling upgrades, live tier-profile migrations, PITR, cross-cloud DR, and observability.
- **[[Deterministic Simulation|simulation]]** — Virtual seams, seeded fault injection, and named safety/liveness invariants.
- **[[Testing & Benchmarking|testing-and-benchmarking]]** — Load/soak benchmarking (`strata-bench`), 3-node RF=3 + S3 chaos verification, and emulator certification.
- **[[Glossary & Naming|glossary]]** — Canonical StrataDB vocabulary, naming conventions, and terms we avoid.
