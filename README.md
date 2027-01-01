[![StrataDB Logo](https://raw.githubusercontent.com/bradwestness/stratadb/main/assets/icon.png)](https://stratadb.westness.cc)

# StrataDB

[![CI](https://github.com/bradwestness/stratadb/actions/workflows/ci.yml/badge.svg)](https://github.com/bradwestness/stratadb/actions/workflows/ci.yml)
[![Rust](https://img.shields.io/badge/Rust-2024-DEA584)](https://www.rust-lang.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://github.com/bradwestness/stratadb/blob/main/LICENSE)

**A horizontally scaling, hierarchical-key document database built on pluggable cloud object storage — whose per-partition commit log is also its change feed.**

[Website](https://stratadb.westness.cc) · [Rust API Docs](https://stratadb.westness.cc/api/) · [Wiki](https://github.com/bradwestness/stratadb/wiki) · [Deployment Guide](https://github.com/bradwestness/stratadb/wiki/deployment) · [Roadmap](https://github.com/bradwestness/stratadb/blob/main/ROADMAP.md) · [Changelog](https://github.com/bradwestness/stratadb/blob/main/CHANGELOG.md)

StrataDB is a cloud-agnostic Rust database built around **opt-in storage layers** over **any PaaS object store** (AWS S3, Azure Blob Storage, Google Cloud Storage, Cloudflare R2, MinIO/S3-compatible, or a local directory). Start with just a bucket — zero local disks, scale-to-zero, and **RPO 0** — then opt into warm memory caches or a two-zone replicated disk log **per keyspace** only where latency justifies it, without Raft, cluster controllers, or data migration.

## Highlights

- **Hierarchical tuple keys, range-partitioned.** Keys are typed tuples such as `Department:Category:Brand:Model:Sku` (`electronics:audio:acoustix:pro-5:sku-4821`). A prefix (`electronics:audio:*`) is one contiguous range, hot prefixes split deeper automatically, and wildcard queries (`electronics:*:acoustix:*:*`) use skip-scan instead of full table scans.
- **Pluggable PaaS object storage across every major cloud.** All storage sits behind four minimal traits (`ObjectStore`, `LogDevice`, `Transport`, `Clock`) with an executable conformance suite (`OS1`–`OS11`, `LD1`–`LD4`, `TR1`–`TR3`, `CK1`–`CK3`). Plug in AWS S3 / S3 Express One Zone, Azure Blob Storage (Hot/Premium ZRS), Google Cloud Storage, Cloudflare R2, MinIO / Ceph RGW / VersityGW, or zero-container local `filesystem` storage.
- **Opt-in storage layers (`object` → `memory-object` → `full`).** Start on object storage alone and stack faster layers per keyspace only when latency justifies the cost — all with the exact same API, **RPO 0**, and live promotion/demotion via `ApplySchema` with zero migration:
  - **Base layer (`object`):** Just a bucket + stateless compute (or embedded in-process via `EmbeddedClient`). Zero disks, `$0` scale-to-zero, ~25–60 ms commits.
  - **+ Layer 1 (`memory-object`):** Opt into in-memory SST caches and stateless warm followers for sub-ms reads and low-latency feed tailing — still zero local disks.
  - **+ Layer 2 (`full`):** Opt into a two-zone RF-2 replicated disk log (NVMe or block volumes) for ~1–3 ms writes; if a replica or zone fails, the surviving owner shrinks to RF 1 via one conditional object-store CAS write and falls back to upload-before-ack so **RPO stays 0**.
- **The commit log *is* the change feed.** Unlimited pull consumers track their own cursors with zero server-side replication-slot overhead, or scale out `N >> partitions` via brokerless competing consumers (`StrataFeed::Consume` + KEDA) with key-sticky FIFO or unordered dispatch. Partition splits are transparent to consumers via log lineage, and **every delete of an existing document emits a tombstone with the previous document**.
- **Atomic JSON Patch & TTL.** Partial updates (`set`, `add`, `remove`, `replace`, `increment`, `move`) with optional CEL preconditions apply in log order on the partition owner without read-modify-write contention. Per-keyspace and per-write TTL hides expired docs immediately and sweeps them into the change feed (`reason = EXPIRED`).
- **Engine-maintained secondary indexes & query advice.** Synchronous local indexes inside a transaction group, async feed-driven global indexes with online backfill, CEL filter pushdown, and opt-in query metrics that surface concrete index advice without creating indexes behind your back.
- **Deterministic simulation from day one.** Every engine crate is generic over `Env` with zero ambient clocks, OS randomness, or direct I/O, allowing `strata-sim` to run thousands of seeded fault-injection schedules (crashes, asymmetric partitions, torn writes, slow disks, object-store outages, clock skew) with exact bit-for-bit replay.

## How StrataDB Differs

| | PostgreSQL | Cosmos DB / DynamoDB | CockroachDB / YugabyteDB | StrataDB |
|---|---|---|---|---|
| **Horizontal write scale** | Single primary writer | Yes | Yes | Yes (range-partitioned single-writer partitions) |
| **Key model** | Flat relational tables & B-trees | Hashed partition key (+ 1 sort key / 3-level hash) | Relational SQL / range-sharded KV | Arbitrary-depth ordered tuple keys (`Dept:Cat:Brand:Model:Sku`) with skip-scan |
| **Change feed** | Replication slots (server state per consumer) | Pull cursors (Cosmos) / 24 h shard streams (DynamoDB) | Push to Kafka / sink per stream | Pull-model cursors directly over the commit log; zero per-consumer server state |
| **Deletes in feed** | Only full row with `REPLICA IDENTITY FULL` | Optional / limited window | With `diff` option | Always includes the previous document + tombstone |
| **Partial updates** | SQL `UPDATE` | JSON Patch / UpdateExpression | SQL `UPDATE` | Atomic JSON Patch with CEL preconditions in log order |
| **Replication & ops** | Streaming / Patroni | Managed cloud-only | Raft consensus (3+ nodes) | Object-store-coordinated RF-2 log (no Raft/controller), or stateless `object` profile |
| **Cloud portability** | Self-host anywhere | Locked to Azure / AWS | Multi-cloud | Any PaaS object store (S3, Azure Blob, GCS, R2, MinIO, local FS) |

## Architecture — Start with a Bucket, Stack Layers for Speed

One StrataDB cluster can mix profiles per keyspace over the exact same object-store foundation (and promote or demote any keyspace live via `ApplySchema`):

```mermaid
flowchart TB
    API["Same SDK & API (Put · Patch · Scan · Watch · Consume · ApplySchema)"]
    API --> KS1
    API --> KS2
    API --> KS3

    subgraph KS1["audit_events · profile: object"]
        O0["Stateless compute only<br/>Zero disks · $0 scale-to-zero<br/>~25-60 ms writes · RPO 0"]
    end

    subgraph KS2["catalog · profile: memory-object"]
        M1["+ Layer 1: Warm Memory & Followers<br/>Zero disks · sub-ms reads<br/>~25-60 ms writes · RPO 0"]
    end

    subgraph KS3["orders · profile: full"]
        F2["+ Layer 2: 2-Zone RF-2 Disk Log<br/>~1-3 ms writes · RPO 0"]
        F1["+ Layer 1: Warm Memory & Memtable<br/>sub-ms reads · group commit"]
        F2 --> F1
    end

    O0 --> L3
    M1 --> L3
    F1 --> L3

    L3[("Base Layer (Always On): Any PaaS Object Store (L3)<br/>AWS S3 · Azure Blob · GCS · R2 · MinIO · Local FS<br/>heads · routing · segments · SSTs · manifests")]
    L3 -.->|"opt-in DR layer"| DR[("Secondary Object Store<br/>paired region or second cloud")]
```

## Workspace layout

| Crate | Role |
|---|---|
| `crates/strata-substrate` | Four seam traits (`ObjectStore`, `LogDevice`, `Transport`, `Clock`), `Env`, `VersionToken`, `PutMode`, in-memory adapters, and the `testkit` capability conformance suite (`OS1`–`OS11`, `LD1`–`LD4`, `CK1`–`CK3`) |
| `crates/strata-keys` | Order-preserving hierarchical tuple encoding, range/exclusive-end helpers, transaction-group prefixes, and wildcard skip-scan range planner |
| `crates/strata-proto` | Pure-Rust (`protox` + `tonic-prost`) gRPC and protobuf contracts for `strata.peer.v1` (`PeerReplication`) and `strata.v1` (`StrataData`, `StrataFeed`, `StrataAdmin`) from `proto/`, plus strict wire-boundary validators |
| `crates/strata-host` | Host-local adapters: `FilesystemObjectStore` (atomic create-only & CAS updates on local disk), `SystemClock`, and `FormattedJournal` (CRC32C group-commit journal) |
| `crates/strata-cloud` | Multi-cloud PaaS object-store adapters over `object_store` behind cargo features (`s3`, `azure`, `gcs`, `s3-compatible`) — strictly isolated from engine crates |
| `crates/strata-kms` | Cloud KMS adapters (`aws`, `gcp`, `azure`, `vault`) with automatic credential/token refresh and exponential-backoff retries for `STEN` AES-256-GCM envelope encryption |
| `crates/strata-node` | Cloud-agnostic, deterministic database engine library generic over `E: Env` |
| `crates/strata-sim` | Deterministic simulation harness, virtual seams, fault injector, and invariant checkers (never links `strata-host` or `strata-cloud`) |
| `crates/strata-server` | Thin composition-root binary (`strata-node`) wiring TOML-selected adapters, gRPC services, and the Connect/HTTP-JSON + SSE gateway & built-in Web Inspector into `strata-node` |
| `crates/strata-client` | First-class async Rust SDK (`StrataClient`), `ChangeFeedProcessor`, `FieldEncryptor`, and embedded in-process `object`-profile mode (`EmbeddedClient`) |
| `crates/strata-conformance` | Cross-language SDK conformance harness, fault-injecting proxy (`FaultProxy`), stdio JSON-lines runner protocol, and YAML scenario suite (`conformance/scenarios/`) |
| `crates/strata-cli` | Engineering & operator CLI (`strata-cli check-substrate`, `strata-cli local up/status/down`, and NDJSON `strata-cli inspect`) |
| `sdks/` | Multi-language SDKs (`typescript` via zero-Node Deno, `python`, `go`, `dotnet`, `jvm`, and pure-Terrane Z3-verified `terrane` Plate) sharing byte-identical `strata-keys` encoding and live 7-language conformance runners |
| `examples/` | End-to-end catalog & inventory-hold examples in Rust (`examples/rust-catalog`, MASH + HTMX + Pico CSS, zero-container embedded boot) and .NET Aspire (`examples/aspire-catalog`, emulator container + Testcontainers) |

## Quick start

```bash
# 1. Start a zero-config local dev node, emulator container, or multi-node cluster
cargo run -p stratadb-server -- dev
docker run --rm -p 8080:8080 -p 7000:7000 ghcr.io/bradwestness/stratadb-emulator:latest
cargo run -p stratadb-cli -- local up --nodes 2 --dir /tmp/strata-local

# 2. Certify any local directory or cloud bucket against OS1–OS11 and generate strata.toml
cargo run -p stratadb-cli -- init --store file:///tmp/strata-demo --output /tmp/strata.toml
cargo run -p stratadb-server -- start --config /tmp/strata.toml

# 3. Or point directly at any cloud object store via URL (build with --features all-clouds)
STRATA_STORE_URL="s3://my-bucket?region=us-west-2" cargo run -p stratadb-server --features all-clouds -- start

# 4. Run full local verification gates
./scripts/check-code-quality.sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

## Documentation

- [ROADMAP.md](ROADMAP.md) — Forward-looking build phases (**Now / Next / Later**)
- [docs/deployment.md](docs/deployment.md) — Zero-config dev, `STRATA_STORE_URL` setup, `strata-cli init`, VMs, serverless & Kubernetes deployment
- [docs/architecture.md](docs/architecture.md) — System diagrams, storage tiers, write/read/failover/split flows
- [docs/design.md](docs/design.md) — Detailed protocol, storage, tier profiles, indexing, and security design
- [docs/substrates.md](docs/substrates.md) — Pluggable PaaS object-store guide (AWS S3, Azure Blob, GCS, Cloudflare R2, MinIO, local FS) and `OS1`–`OS12` contract
- [docs/simulation.md](docs/simulation.md) — Deterministic simulation architecture, fault model, and named invariants
- [docs/querying.md](docs/querying.md) — Hierarchical key queries, skip-scan, CEL filters, patch, change feed, TTL, and schema as code
- [docs/testing-and-benchmarking.md](docs/testing-and-benchmarking.md) — Load/soak benchmarking (`strata-bench`), 3-node RF=3 + S3 chaos harness, and emulator certification
- [AGENTS.md](AGENTS.md) — Engineering invariants and verification commands

## License

MIT — see [LICENSE](LICENSE).
