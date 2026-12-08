# StrataDB Roadmap

Strictly forward-looking plan organized in **Now / Next / Later** order for an iterative, simulation-first build. Completed milestones move to [CHANGELOG.md](CHANGELOG.md). Authoritative engineering contracts live in [specs/](specs/README.md).

## Now — Pre-Phase-2 Engine & Wire Harmonization

Align the completed Phase 1 core (`strata-keys`, `strata-node`, `strata-proto`, `strata-host`, `strata-server`) with the full specifications before building Phase 2's tiered storage and multi-partition layers:

1. **Coordination JSON forward-compatibility & rich head/liveness metadata** ([specs/formats.md](specs/formats.md#5-coordination-records--object-store-path-map), [specs/protocol.md](specs/protocol.md#12-configuration-rules))
   - Remove `#[serde(deny_unknown_fields)]` from coordination JSON records (`PartitionHead`, `NodeLiveness`, manifests, catalogs) so mixed-version rolling upgrades stay forward-compatible (keeping strict `deny_unknown_fields` on TOML config files).
   - Align `PartitionHead` with `head_version`, `joint_replicas`, `standby`, `fresh_members` (stamped with `node_epoch`), `followers`, `tier_profile`, `retention_class`, `state` (`active`/`split`/`dropped`), `range`, and structured `owner_history` (`partition_epoch`, `node_id`, `node_epoch`, `first_position`, `last_position`).
   - Extend `NodeLiveness` with `capabilities` (`log_device`, `memory_bytes`, `profiles`), `degraded_owned` / `oblog_owned` (capped at 1,000 + truncation flag), and monotonic `updated_at_ms = max(prev + 1, wall_clock_ms)` so CAS writes always change bytes.
2. **Bounded HLC & zero-re-encode binary `STLE` peer replication framing** ([specs/formats.md](specs/formats.md#31-log-entry-frame-stle), [specs/protocol.md](specs/protocol.md#3-bounded-hlc--clock-safety))
   - Implement `500 ms` peer/store-bounded HLC (`peer_max_wall_us` from heartbeats, liveness, and object-store responses) and verify under `strata-sim` clock-skew tests (`H1`).
   - Carry canonical binary `STLE` frames end-to-end across `FormattedJournal`, `strata.peer.v1.PeerReplication` (`Append`/`AppendStream`/`FetchLog`), and archive uploads without re-encoding, adding `HeadChanged` hints and `FetchMode` (`FETCH_MODE_COMMITTED = 0`).
3. **Key encoding (`keyspace_id` prefix, canonical FDB tags & `0xFE` reserved namespace)** ([specs/formats.md](specs/formats.md#2-order-preserving-key-encoding-strata-keys))
   - Prepend the 4-byte big-endian `keyspace_id` to stored keys and align tuple element tags to canonical FDB tags (`0x00` null, `0x01` bytes, `0x02` string, `0x0C..0x1C` int64, `0x21` float64, `0x26`/`0x27` bool, `0x30` RFC 9562 UUID).
   - Reserve `0xFE` (`group_prefix || 0xFE 0x01 || idempotency_key` and `0xFE 0x10` index checkpoints) for durable group-local idempotency and internal metadata that moves cleanly across splits.
4. **`strata.v1` proto alignment & strict JSON document validation** ([specs/proto.md](specs/proto.md#22-documents--json-validation), [specs/proto.md](specs/proto.md#6-status-codes-errorinfo--retry-contract))
   - Add `proto/strata/v1/errors.proto` with typed `google.rpc.Status` + `ErrorInfo` details (`Moved`, `NotOwner`, `VersionConflict`, `ConditionFailed`, `PatchFailed`, `Unavailable`, `RetryAfter`, `LimitExceeded`, `PositionExpired`, `SplitInProgress`) and verify `*_UNSPECIFIED = 0` on every `strata.v1` enum.
   - Enforce root-object-only and **no duplicate JSON member names** at any nesting level on `Put` / `Patch` / `Batch` ingress; preserve `request_fingerprint` `IDEMPOTENCY_CONFLICT` protection across retries.

---

## Next — Substrate Certification & Phase 2: Tiered Storage & Base Store

- **Substrate certification across real PaaS emulators** ([docs/substrates.md](docs/substrates.md))
  - Add CI / local integration runs of `OS1`–`OS11` against MinIO / VersityGW (`s3-compatible`), Azurite (`azure-blob`), and `fake-gcs-server` (`gcs`), including 64 MiB multipart create-only puts (`OS11`).
- **Phase 2.1 — Node-wide segment archiving, catalogs & `ARCHIVED` durability** ([specs/formats.md](specs/formats.md#33-archived-log-segments-stsg--segment-fences-stfn), [specs/protocol.md](specs/protocol.md#21-owner-pipeline-full-profile-rf-2--rf-3))
  - Implement shared per-retention-class `STSG` segment uploaders with dense sequence numbers (`PutMode::Create`), `upload_epoch` activation trust rules, UTC-minute catalogs, `ArchiveReader`, and `Durability::Archived` (`10 s` bounded wait), verified by `I2`.
- **Phase 2.2 — LSM SST base store, manifests, local caches & `EVENTUAL` reads** ([specs/formats.md](specs/formats.md#4-base-store-sstables--manifests), [specs/protocol.md](specs/protocol.md#23-linearizable-owner-reads--eventual-reads))
  - Implement memtable fold (`5 min` / `64 MiB`), zstd-compressed `64 KiB`-block `STST` SSTables with 10-bit/7-probe Bloom filters, immutable manifests with epoch-fenced `current` pointers, block/SST caches, and `Consistency::Eventual` reads, verified by `I9`.
- **Phase 2.3 — Shared `NodeJournal`, oldest-first trimming, compaction/GC & backpressure** ([specs/formats.md](specs/formats.md#32-node-wide-local-journal-formattedjournal--nodejournal), [docs/operations.md](docs/operations.md#2-graduated-backpressure))
  - Upgrade local journal to node-wide shared `NodeJournal` with `STJC` control records (`Reset`/`Truncate`), `STJX` sealed segment index trailers, atomic `bases.bin`, and oldest-first trimming past archive + fold + 5-minute idempotency window.
  - Implement SST compaction, two-scan `1 h` grace garbage collection (`I10`), and graduated `RetryAfter` backpressure across upload lag, fold lag, replica lag, memtable memory, and retained journal disk (`I12`).
- **Phase 2.4 — Opt-in cross-region / cross-cloud dual upload mirroring** ([specs/formats.md](specs/formats.md#54-secondary-store-dual-upload-mirroring), [docs/operations.md](docs/operations.md#5-point-in-time-recovery-pitr--cross-cloud-dr))
  - Mirror immutable segments, SSTs, manifests, routing versions, and `head/v-{head_version}` / `schema/v-*` records asynchronously to a secondary `ObjectStore` (e.g., AWS S3 + GCS/R2).
- **Phase 2.5 — Stateless `object` & `memory-object` profiles** ([specs/protocol.md](specs/protocol.md#6-stateless-object-store-log-object--memory-object-profiles))
  - Implement shared `oblog` writers (`25 ms` tick, up to 4 concurrent `16 MiB` puts, contiguous `seq` prefix commit, first-gap `STFN` fencing) and `Follow` streams for `memory-object` warm followers, verified by `O1`/`O2`.
- **Phase 2.6 — Document TTL, expiry sweeper & `DeleteRange`** ([specs/formats.md](specs/formats.md#41-sstable-binary-layout-stst), [specs/proto.md](specs/proto.md#24-per-write-options--ttl))
  - Bump write payload and SST format to v2 (`min_expires_at_us` per block), implement immediate read/scan hiding, `IfNotExists` over expired docs, and background sweeper emitting `EXPIRED` feed tombstones with before-images (`T1`).

---

## Later — Phases 3–7: Multi-Partition Splits, Feeds, Indexes, Operations & SDKs

- **Phase 3 — Keyspaces, routing, scans & metadata-only splits** ([specs/protocol.md](specs/protocol.md#7-partition-splits-metadata-only-zero-data-copy), [specs/proto.md](specs/proto.md#3-stratadata-service))
  - Implement keyspace ID claims, schema records, versioned routing tables (`GetRouting` with `min_version` / `version`), `Moved`/`NotOwner` redirects, and per-group size caps.
  - Implement single-partition `Scan`, `Explain`, and wildcard skip-scan seek loops over memtables + SSTs (`S1`).
  - Implement metadata-only `Split` (`pre-flush → pause → Seal → zero-copy child manifests & heads → routing v+1`) with crash-safe roll-forward (`I7`) and graceful partition handoff.
- **Phase 4 — Pull-model change feed, `Snapshot` handoff & consumer groups** ([specs/proto.md](specs/proto.md#4-stratafeed-service), [specs/client-behavior.md](specs/client-behavior.md#5-change-feed-cursors-lineage--snapshot-handoff))
  - Implement `StrataFeed.Subscribe` from live logs and archived segments (`1 s` heartbeats, `PositionExpired`, delete before-images, `LineageEvent` transitions `I8`).
  - Implement `StrataData.Snapshot` for gap-free `Snapshot → Subscribe` handoff (`CursorSet.handoff`).
  - Implement `EnsureConsumer`, `ListConsumers`, `DropConsumer`, `{ks}.leases.{consumer}` checkpoint/balancing processor, `OnPositionExpired` opt-in restart policies, and automatic idle consumer-group cleanup (`consumer_group_ttl`).
- **Phase 5 — Secondary indexes, CEL pushdown, metrics, schema-as-code & live profile switches** ([specs/proto.md](specs/proto.md#5-strataadmin-service), [specs/protocol.md](specs/protocol.md#82-live-tier-profile-change-object--memory-object--full))
  - Implement `GetMany` streaming RPC, CEL filter pushdown (`doc`, `key`, `filter_errors`, `S2`), and query planner.
  - Implement synchronous local indexes inside transaction groups and asynchronous global indexes (`building` → backfill → `active`, `sourceVersion` verification, dead markers, `I11`/`X1`).
  - Implement opt-in `QueryMetrics`, client-side recommendations, and cluster-wide `GetIndexAdvice`.
  - Implement declarative `ApplySchema` (`dry_run` plan/apply, soft `DropKeyspace`/`UndropKeyspace` with grace period) and in-place live tier-profile migrations (`ProfileSeal`, `object` ↔ `memory-object` ↔ `full`, `R1`).
  - Explore live queries (`Watch` with `ENTERED`/`UPDATED`/`LEFT`), time-travel `as_of` / `History` reads, and aggregate pushdown.
- **Phase 6 — Decentralized operations, security, TLA+ & multi-cloud packaging** ([docs/operations.md](docs/operations.md), [specs/simulation.md](specs/simulation.md#5-tiered-ci-simulation-profiles))
  - Implement zero-seed peer discovery via liveness `advertise_addr`, decentralized placement/rebalancing, relaxed same-zone regrow, auto-splits, and optional RF 3 three-zone mode.
  - Implement operator admin RPCs (`DrainNode`, `Scrub`, `RestoreToPoint`, `RestoreCluster`, `UnsafeRecover`), object-storage-aware rolling-upgrade gate pause, and `audit/` logging.
  - Implement cloud-neutral OIDC/JWT namespace RBAC (`access:` roles/scopes, `Strata.Cluster.Admin`), mTLS peer transport, and KMS-agnostic envelope encryption.
  - Add tiered nightly `strata-sim` CI profiles (`storage`, `split`, `profile_switch`, `skew`, `nightly_fuzz`), TLA+ protocol specs (`spec/`), and `strata-bench` CI regression budgets.
  - Ship static `all-clouds` binaries, distroless OCI image, Docker Compose, `systemd` unit, cloud-agnostic Helm chart, and OpenTelemetry + Prometheus dashboards.
- **Phase 7 — Multi-language SDKs, conformance harness & developer tooling** ([specs/client-behavior.md](specs/client-behavior.md), [specs/conformance.md](specs/conformance.md))
  - Build the Rust conformance orchestrator, fault-injecting gRPC proxy, `TestControl` (`test-hooks`), and `KY`–`TP` YAML scenarios.
  - Ship first-class **Rust** (`strata-client`), **TypeScript** (Node/Deno/Bun/edge), **Go**, **Python**, **C# (.NET)**, and **Java/Kotlin** SDKs with full processor, `PoisonChange`/dead-letter replay, and opt-in client-side field encryption, verified against the conformance suite.
  - Expose Connect / gRPC-Web (plus HTTP/JSON + SSE gateway) on `strata-server`, one-command local multi-node orchestration (`strata-cli local up --nodes 2`), embedded in-process `object`-profile Rust mode, JSON-lines `strata-cli` inspector, and an optional lightweight web/editor inspector.
