# StrataDB Roadmap

Strictly forward-looking plan organized in **Now / Next / Later** order for an iterative, simulation-first build. Completed milestones move to [CHANGELOG.md](CHANGELOG.md).

## Now — Phase 0 & Phase 1: Durable Single-Partition Core + Deterministic Simulation

- **Substrate certification across real PaaS emulators**
  - Add CI / local integration runs of `OS1`–`OS11` against MinIO / VersityGW (`s3-compatible`), Azurite (`azure-blob`), and `fake-gcs-server` (`gcs`), including 64 MiB multipart create-only puts (`OS11`).
  - Add `strata-host` `FormattedJournal` (`local-file` / `volume-file`) with CRC32C framing, group-commit `fdatasync` batching, and torn-tail recovery (`LD1`–`LD4`).
- **Deterministic simulation runtime (`strata-sim`)**
  - Expand `SimObjectStore`, `SimFile`, `SimTransport`, and `SimClock` with full fault scheduling (process crashes, symmetric/asymmetric network partitions, zone cuts, slow disks, torn unsynced tails, object-store throttling/outages, ambiguous writes, and clock drift).
  - Implement core online/offline invariant checkers (`A1`–`A6`, `I1`–`I6`, `I13`–`I14`, `L1`–`L2`) with seeded failure replay artifacts.
- **Single-partition replicated log (RF 2) & failover**
  - Define gRPC peer (`strata.peer.v1`) and client (`strata.v1`) protobuf contracts.
  - Implement liveness records, head records with epochs, fenced takeover, and the storm guard in `strata-node`.
  - Implement replica append/log-matching/truncation, owner group commit, read-index owner reads, and epoch recovery with barrier entries.
  - Implement automatic shrink to RF 1 with upload-before-acknowledge (`RPO 0`), learner catch-up, promotion regrow back to RF 2, and archive takeover after survivor loss.
- **Document writes, Patch, Deletes & Idempotency**
  - Implement owner write path (`Get`, `Put`, `Delete` returning previous document, `Batch` within a transaction group, `if_version` optimistic concurrency).
  - Implement lazy UTF-8 JSON splicing for `Patch` (`set`, `add`, `remove`, `replace`, `increment`, `move`) and in-flight/durable idempotency keys.

## Next — Phase 2, 3 & 4: Tiered Storage, Multi-Partition Splits & Change Feed

- **Tiered storage & SST base store (Phase 2)**
  - Implement node-wide segment archiving with dense sequence numbers, catalogs, upload fencing, and `ArchiveReader`.
  - Implement LSM SST flush, manifests with conditional `current` pointers, tombstones, block/SST local disk cache, and eventual reads.
  - Implement upload-lag backpressure, retention classes, and document TTL (read-time hiding + background sweeper emitting `EXPIRED` feed records).
  - Implement stateless tier profiles (`object` and `memory-object`) using create-only node-wide object-store log objects and warm followers.
- **Many partitions, routing, scans & splits (Phase 3)**
  - Implement cluster routing tables, `CreateKeyspace`, `GetRouting`, and `Moved`/`NotOwner` client redirection.
  - Implement multi-partition `Scan` with `strata-keys` skip-scan seek loops over memtables and SSTs.
  - Implement metadata-only `Split` (`pre-flush → pause → seal → child manifests & heads → routing n + 1`) with crash-safe roll-forward verified under `strata-sim` (`I7`).
- **Pull-model change feed (Phase 4)**
  - Implement `Subscribe` tailing from replica logs and archived segments with old/new document images and delete before-images.
  - Implement transparent split lineage (`Sealed` items → child partition continuation) and initial `Snapshot` handoff.
  - Implement platform-stored consumer group cursors and automatic idle consumer cleanup.

## Later — Phase 5, 6 & 7: Indexes, Multi-Cloud Operations & Ecosystem

- **Secondary indexes, CEL & query ergonomics (Phase 5)**
  - Implement CEL filter pushdown in `Scan` and `Patch` preconditions with referenced-path extraction.
  - Implement engine-maintained global indexes (online `building` → backfill → `active` state machine) and synchronous local indexes inside transaction groups.
  - Implement opt-in `QueryMetrics` and keyspace-level `GetIndexAdvice` recommendations.
  - Implement declarative schema-as-code (`ApplySchema` dry-run plan/apply) and live tier-profile migrations (`object` ↔ `memory-object` ↔ `full`).
  - Explore live queries (`Watch` with `ENTERED`/`UPDATED`/`LEFT` transitions), time-travel reads, and aggregate pushdown.
- **Local & developer ergonomics**
  - Add one-command local multi-node cluster orchestration (`strata-cli local up --nodes 2`) over a shared local directory for testing failover, shrink, regrow, and splits without Docker.
  - Expose an embedded Rust library mode for running a single-node `object`-profile instance in-process over any `ObjectStore`.
- **Multi-cloud operations & security (Phase 6)**
  - Implement zero-seed peer discovery via `advertise_addr` in object-store liveness records (works identically on VMs, Tailscale, Fly.io, ECS, Nomad, and Kubernetes).
  - Implement decentralized rebalancing, automated replica repair, and RF 3 three-zone option.
  - Implement pluggable OIDC/JWT namespace authorization, mTLS peer transport, and engine envelope encryption (plus opt-in client-side field encryption).
  - Implement opt-in cross-region / cross-cloud dual upload (e.g., AWS S3 primary + GCS or R2 secondary) and cold restore.
  - Ship prebuilt static binaries (GitHub Releases with `all-clouds` compiled in), a distroless OCI image, Docker Compose (`deploy/compose/`), a generic `systemd` unit, a cloud-agnostic Kubernetes Helm chart, OpenTelemetry + Prometheus dashboards, and TLA+ protocol specs.
- **SDKs & developer tooling (Phase 7)**
  - Expose Connect / gRPC-Web (and an HTTP/JSON + SSE gateway) alongside HTTP/2 gRPC on `strata-server` for edge, browser, and polyglot access without native addons.
  - Build first-class **Rust**, **TypeScript** (Node, Deno, Bun, and edge runtimes), **Go**, **Python**, **C# (.NET)**, and **Java / Kotlin (JVM)** SDKs verified against a cross-language conformance harness (tuple key encoding, routing-table caching & redirects, idempotency retries, and transparent split-lineage change feeds).
  - Expand `strata-cli` with JSON-lines output, cluster inspector, and interactive query/feed-tail commands.
  - Build a lightweight web inspector or editor extension backed by `strata-cli` for browsing keyspaces, running queries with metrics, and previewing schema diffs.
