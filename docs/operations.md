# StrataDB Operations Guide

Day-2 operational runbook for running StrataDB clusters across any cloud or on-premises environment (VMs, `systemd`, Docker Compose, or Kubernetes).

## 1. Failure Modes, RPO & RTO

StrataDB is designed for **RPO 0** across every single-node, single-zone, and degraded-survivor failure without requiring manual intervention.

| Failure Scenario | Automatic Engine Response | RPO | Expected RTO |
|---|---|---|---|
| **Single peer replica crashes (`full`, RF 2)** | Owner waits `2 s` (`replica_ack_timeout`), uploads committed prefix, shrinks head to degraded RF 1, switches to upload-before-acknowledge. | **0** | ~2–4 s write pause |
| **Partition owner crashes (`full`, RF 2)** | Surviving replica detects `15 s` monotonic liveness expiry (or `15 s` isolation), takes over at `epoch + 1` as degraded RF 1, activates, and serves writes. | **0** | ~15–20 s |
| **Entire availability zone fails (`full`, RF 2)** | Surviving zone shrinks owned partitions (`2 s`) and takes over partitions owned in the failed zone (`15 s`). After `60 s`, regrows onto relaxed same-zone peers if available. | **0** | ~2–20 s |
| **Degraded RF-1 survivor crashes or loses disk** | Any live node discovers partition via `degraded_owned`, places create-only `STFN` archive fence, replays trusted segments, and takes over. | **0** | ~15–25 s |
| **Owner crashes (`object` / `memory-object`)** | Warm follower (or capable peer) bumps `node_epoch`, places first-gap `STFN` fences, replays trusted segments, and activates. | **0** | ~15–20 s |
| **Primary object store unreachable** | RF 2/3 `full` partitions continue committing locally (~1–3 ms) while queuing archive uploads (backpressure past `2 s` soft / `10 s` hard; degraded RF-1 partitions fail fast with `NO_QUORUM` after `2 s`). Takeover storm guard suppresses expiry takeovers for `60 s` once store access resumes. | **0** (while RF ≥ 2) | Automatic on recovery |
| **Both RF-2 disks permanently destroyed before archive upload** | Cannot be repaired automatically (entries unuploaded are lost). Operator runs audited `strata-cli unsafe-recover` from the latest archive horizon. | Bounded by upload lag (typically < 1 s) | Operator-driven |
| **Entire region / primary cloud provider lost** | Promote secondary cross-region / cross-cloud `ObjectStore` (if dual upload enabled) via `strata-cli restore-cluster`, incrementing `cluster_generation`. | Bounded by async mirror lag (seconds) | Minutes |

---

### Shared Journal for Full-Profile Nodes

Set `substrate.log.adapter = "shared-local-file"` for local storage or `"shared-volume-file"` for a persistent volume. The same choices are available through `--log-adapter` when supplying `--log-dir`. A path override from `--log-dir` or `STRATA_LOG_DIR` keeps the configured adapter unless `--log-adapter` is supplied. A path override with no adapter configured defaults to `local-file`.

Use a dedicated journal directory on Linux with procfs, inotify, and a filesystem that supports durable directory sync, hard links, and the [shared journal crash guarantees](https://github.com/bradwestness/stratadb/blob/main/specs/formats.md#active-segment-confirmed-end). Startup locks the journal directory before syncing its ancestry, including the directories needed to resolve any symlinks. It watches the pinned directories and symlinks for moves and verifies that those paths still lead to the locked journal before publishing a binding or starting the writer. Keep the configured path and its aliases stable while the journal is open. Leave `.journal.lock` in place while any process has the journal open. The lock entry must be a regular file.

The shared adapter binds the configured partition name to its numeric journal slot on first use. Reuse that name on restart. Restore the journal directory as a unit, including its bindings, segments, confirmed-end marker and `promises` directory with its per-slot files. Startup rejects a bound journal with missing segments or a missing promise directory, and rejects confirmed partition history beyond first-promise bootstrap if its promise file is missing. Existing `local-file` and `volume-file` directories use the formatted journal backend. To adopt a shared adapter, provision a fresh journal directory for a replica that can catch up from its peers or from the configured protected archive.

Keep `bases.bin` and the `trimmed` marker together when restoring a reclaimed journal. With a filesystem primary store, a full-profile server serving as a legacy degraded owner checks the oldest sealed segment after confirmed segment rolls and every 10 seconds and drains eligible backlogs in batches. Before reclaiming a segment, the server verifies the exact published fold, archived prefix, and a retained committed mutation beyond the five-minute retry window. The live uploader must also have resumed and archived through the cut. The filesystem store serializes cut publication with head, fence, and boot updates. Reclaimed startup verifies the persisted cut against those durable records before serving traffic. Keep the referenced manifests, SSTs, and archive objects available for recovery.

A legacy quorum owner can reclaim a segment that ends before its current activation barrier. The journal archive and published legacy A5 uploads must both reproduce the cut so the owner can still shrink if its peer goes offline. With `protected_archive` configured for legacy A5, the archive proof also follows the configured historical retention classes. Reclaimed owner startup checks protection for the current head generation and retention class. The worker rechecks archive and fold object versions under the filesystem write reservation. On a cloud primary store, set `cloud_journal_reclaim = "enabled"` under `[network]` to enable the same earlier-epoch cuts. The worker pins the verified replay context to the observed quorum head, rechecks object versions, and verifies the installed pin and owner boot before publishing the local cut.

A quorum owner can enable `staged_a5` on a journal with an earlier legacy worker cut. Before reserving a boot, startup verifies the protected archive under the configured historical retention classes and the legacy A5 uploads through the cut. After quorum activation, the uploader resumes from the verified base and can provide receipts during shrink.

On a quorum owner running with `staged_a5`, set `staged_a5_journal_reclaim = "enabled"` to reclaim earlier epochs while retaining the current activation barrier. The protected archive, published legacy A5 uploads, and running uploader must all cover the cut. For cloud primary stores, also enable `cloud_journal_reclaim`.

A shared-only owner can use the same opt-in after regrowing to a quorum, including for cuts beyond published legacy A5 coverage. The worker verifies protected retention and any surviving legacy A5 uploads through the earlier cut, rejects unexpected degraded uploads for the active quorum epoch, and keeps the current quorum barrier. Reclamation waits for the active uploader to archive through the retained tip and checks that the replay budget has room for the shrink barrier and terminal slot. The journal writer defers the cut if the tip advances before publication.

Set `staged_a5_journal_reclaim = "enabled"` under `[network]` to enable reclamation for protected staged and shared-only A5 owners. On cloud primary stores, also set `cloud_journal_reclaim = "enabled"`. A staged owner on a filesystem primary store can reclaim its current activation barrier after the attached uploader confirms coverage. The worker verifies the protected archive and fold, then checks their object versions in parallel batches under a single filesystem write reservation. The worker has five seconds to acquire the reservation, check the versions, and confirm publication authority. Reservation acquisition, individual batches, and the final authority check each have a two-second limit within that window. Filesystem object writes wait while the reservation is held. After the scan, the worker confirms the current head and boot under the same reservation and defers reclamation if the local owner is busy. A staged owner on a cloud primary store can reclaim its current activation barrier after it pins the exact verified cut and rechecks archive and fold object versions. The worker uses the observed head revision for the pin and confirms the installed pin and owner boot before journal publication. Shared-only owners can reclaim archived segments ending strictly before their current activation barrier.

When a staged owner's restored journal base covers its activation barrier, startup verifies that barrier and the exact replay cut against the configured protected archive before reserving a new boot. The same proof is required when restarting for shared-only cutover. A controller rebuilt in the same boot can resume with the running uploader when the replica has adopted the verified cut and the queue covers it.

Set `cloud_journal_reclaim = "enabled"` under `[network]` to enable cloud reclamation for legacy degraded owners using a shared journal. Upgrade eligible nodes and head readers before enabling cloud reclamation so they understand archived cut references, checked boot fencing, and journal recovery. Before local deletion, the server pins the immutable replay context in the partition head. Shared-only A5 owners also verify the archive and fold object versions after pinning. Keep those cut records and the manifests, SSTs, and archive objects they reference available for recovery. The worker uses the same segment-roll and periodic schedule as filesystem reclamation.

Set `cloud_journal_reclaim_authority_timeout_secs` under `[network]` to tune the deadline for a cloud pin, a durable head refresh, or the final publication check. The default is 15 seconds. Shared-only A5 bulk evidence verification applies the same deadline to each object request and runs without the owner mutex. Pinning, refreshing the head, and checking publication authority hold the owner mutex during their cloud metadata requests. Local authority acquisition and journal writer admission have their own deadlines.

Legacy archive verification bounds each listing traversal to 65,536 pages and 262,144 object paths. Protected takeover checks historical overlaps in bounded position windows and separately accounts for the retained suffix and physical archive reads.

Filesystem store handles lock `.store-objects@lock` in the resolved object directory and retain `.store.lock` in the store root for rolling upgrades. Keep both files in place while the store is open. During a mixed-version rollout, use a single resolved store root for each object directory until all writers support the object-directory lock.

## 2. Graduated Backpressure

StrataDB applies smooth, per-partition graduated admission control (`RESOURCE_EXHAUSTED` with `RetryAfter(delay_ms, signal)`) instead of allowing unbounded memory or disk growth:

| Signal | Soft Threshold (throttle / shed) | Hard Threshold (reject writes) |
|---|---|---|
| **Archive upload lag** | `2 s` | `10 s` |
| **Fold (memtable flush) lag** | flush age (`5 min`) + `60 s` | flush age + `10 min` |
| **Replica lag** | `1 s` | `10 s` |
| **Memtable memory** | `50%` of node budget | `80%` of node budget |
| **Unuploaded local journal disk** | `50%` of disk budget | `80%` of disk budget |

SDKs honor `RetryAfter` automatically with `×[1.0, 1.2]` jitter. Sustained hard-threshold hits should trigger operator alerts.

Set `require_degraded_archive = true` under `[network]` to require the shared segment uploader's confirmation before acknowledging degraded full-profile mutations. Before shared-only cutover, this setting also keeps the synchronous legacy A5 copy. The server admits up to eight in-flight full-profile mutations per partition so requests that trigger shrink or replay earlier A5 commits can wait for confirmation.

A mutation can commit before its segment lands. A two-second confirmation timeout returns `UNAVAILABLE` with `NO_QUORUM`. An A5 position that stays uncovered for two seconds pauses new degraded writes until the uploader catches up. Retry an ambiguous result with the original idempotency key.

For automatic takeover of the configured degraded full-profile partition, enable protected recovery on eligible nodes after they support the checked fence, sealed claim, and journal checkpoint formats. At the object store, verify continuous protection against deletion and replacement for every selected physical stream since its creation. Protection covers any other partitions sharing those streams and lasts through recovery and replay.

With protected recovery enabled, any `--store-url` or `STRATA_STORE_URL` value must match `substrate.primary` in the TOML file, and any `--partition-id` or `STRATA_PARTITION_ID` value must match `network.partition_id`.

```toml
[network.protected_archive]
generation = 1
retention_classes = ["standard"]
```

Use the authoritative head's generation and list the classes that meet that protection requirement. A unique catalog hint can select a historical class. To specify classes for a historical activation whose catalogs are missing or ambiguous, add a `[[network.protected_archive.historical]]` entry with its `epoch` and `retention_classes`. The final activation uses the head's retention class.

Set `staged_a5 = true` under `[network]` to require a shared segment before a live owner publishes an A5 watermark or activates a shrink to RF 1. Upgrade eligible nodes and archive readers to support the staged STLE flag and the staged A5 head revision before enabling it. Fresh RF-1 bootstrap, verified RF-1 owner restarts, and protected takeover start the shared uploader before publishing the new barrier, then keep that worker for live archiving. Restarts reuse published archive entries that match the durable journal. A reclaimed dual-write owner verifies its serving fold and the published legacy uploads covering the cut. It prepares the uploader before publishing liveness. The uploader starts at the cut and can reuse matching archived bytes from the retained suffix.

Ordinary startup recovery of an interrupted claim with a complete local journal can use the legacy copy for activation. Staged activation and writes also retain a legacy copy for recovery. The shared receipt has a two-second budget. A timed-out startup can keep uploading under the same boot while readiness stays false. A timed-out mutation leaves its local journal entry pending so a retry with the same idempotency key can reconcile it.

If a peer takes ownership during reclaimed staged startup, the superseded node can serve eventual reads as a replica. A retained barrier or covering fold must prove the local commit floor when opening under the peer's head. The node retires any superseded startup uploader. A standby with a verified reclaimed checkpoint can take over an owner that still uses the legacy A5 archive and start staging from that checkpoint.

Set `shared_only_a5 = true` under `[network]` after all eligible nodes and archive readers support the shared A5 head format. This setting enables staging and requires the same `protected_archive` policy. An activated degraded owner can switch modes after reclaiming an earlier journal epoch if it retains its activation barrier and the protected archive proves the cut. The first staged degraded activation writes a legacy copy before the owner publishes the cutover. The shared receipt then serves as the synchronous A5 path, and a replacement boot recovers the degraded prefix from protected seals. The partition keeps the cutover across quorum regrow and restart. Nodes that serve a partition after cutover need either `shared_only_a5` or `staged_a5`, along with the matching protection policy.

After a shared-only owner regrows, quorum startup can reuse an earlier reclaimed journal cut if the protected archive under the configured retention policy reproduces the cut and the journal retains the quorum barrier. Startup verifies both before reserving a boot, including after an interrupted quorum restart.

An already shared-only degraded owner can restart from a verified cut before its retained activation barrier. Startup verifies the archived cut and barrier before publishing the new boot. The new boot can seal the prior stream once durable liveness confirms that the prior uploader is superseded. If the restart is interrupted after publishing a sealed claim, the next boot verifies the claim's checkpoint before completing protected recovery.

A reclaimed shared A5 standby can take over using confirmed seals or retire an expired shared-only uploader and seal its unsealed stream within the bounded takeover replay limits. If a racing segment lands at the observed gap before sealing completes, the standby re-checks the replay budget before sealing any later slot.

The standby waits for owner expiry, checks the head after the preference delay, and installs the recovered document store before serving owner traffic. With legacy activation, shared archiving begins after the document store opens. A terminal failure of a required staged uploader stops liveness renewal so an eligible standby can recover ownership. Protected recovery checkpoints in the formatted journal require Unix directory sync.

---

## 3. Rolling Upgrades & Upgrade Gate Safety

1. **Zone-by-zone rolling restarts:** Upgrade one availability zone at a time so RF-2 partitions always keep a healthy peer in the other zone.
2. **Drain before stop:** Run `strata-cli drain <node_id>` (or graceful `SIGTERM`) so owned partitions hand off cleanly (`~100 ms–1 s` pause) instead of waiting `15 s` for liveness expiry.
3. **Rolling-upgrade automation gate (`SetUpgradeGate` / `GetUpgradeGate`):** Before starting a rolling upgrade, pause automated background membership reconciliation, auto-splitting, and partition rebalancing via `StrataAdmin::SetUpgradeGate(paused = true, target_version, reason)` (or `POST /strata.v1.StrataAdmin/SetUpgradeGate`). While paused, nodes continue publishing `degraded_owned` liveness and serving normal traffic without triggering churn; clear the gate (`paused = false`) once all zones are upgraded. The gate **MUST NOT** advance rolling restarts while object storage is unhealthy (liveness renewals failing or `< 60 s` since `store_resumed_at`).
4. **Forward compatibility:** Coordination JSON records ignore unknown fields, allowing mixed old/new node versions during a rolling upgrade.

---

## 4. Live Tier-Profile Migrations (`object` ↔ `memory-object` ↔ `full`)

Keyspaces can migrate live between stateless and replicated profiles without data export or downtime:

- **Upgrade (`object` / `memory-object` → `full`):**
  1. Add nodes with local NVMe (`local-file`) or persistent block volumes (`volume-file`) across at least `target_rf` zones (stateless and volume-backed nodes run side by side in the same cluster).
  2. Update `tier_profile: full` in the declarative schema file and run `ApplySchema` (`dry_run` shows partitions to switch, handoffs from stateless nodes, and per-partition pause estimate; fails closed if a zone lacks log-device nodes).
  3. Partitions switch `1` at a time per node (handing off to a log-device node if needed, brief `ProfileSeal` pause, starting at RF 1, then automatically regrowing to RF 2). Monitor progress via `GetKeyspace` / `strata-cli status`.
  4. Once no partitions remain on stateless nodes, drain and scale them down if desired.
- **Downgrade (`full` → `object` / `memory-object`):** Reverse order — update `tier_profile` via `ApplySchema` first, wait for rollout completion, then drain and retire volume-backed nodes.

---

## 5. Cost, Sizing & Physical Purge Notes

- **Choosing `object` vs. `full` for steady trickle traffic:** Stateless `object` / `memory-object` profiles emit zero `PUT`s when idle (`$0` scale-to-zero), and default to a cost-conscious `100 ms` flush tick (tunable `25 ms`–`1000 ms`). Under continuous low-volume trickle traffic (e.g., 20 writes/s all month), a tight `25 ms` tick can generate ~50–100M object-store `PUT`s/month/node; prefer a wider flush tick (`250–1000 ms`) or the `full` profile (which batches archive uploads over seconds/MiB) to keep object-store request costs minimal.
- **Coalesced `Owner` reads in RF-1 / `object` / `memory-object`:** Concurrent linearizable `Owner` reads on a node share a single in-flight liveness `GET` round rather than issuing one `GET` per request. For sub-millisecond read paths on stateless nodes, use `memory-object` with `Consistency::Eventual`.
- **`DropKeyspace` physical erasure vs. retention classes:** After a dropped keyspace's grace period (`purge_after_ms`), cluster-wide lineage-aware GC deletes its SSTs and manifests immediately, while node-wide archived segments age out with their retention class. Assign workloads with strict erasure SLAs to a short or dedicated `retention_class`.

---

## 6. Point-in-Time Recovery (PITR), Cross-Region Read Replicas & Active-Passive DR Failover

- **PITR:** Hourly checkpoints (`pitr/`) plus immutable archived segments and `owner_history` overflow checkpoints allow restoring a keyspace or partition to any past timestamp within `pitr_window_s` (default `7 d`) via `RestoreToPoint`, into a new keyspace or replacement generation.
- **Event-driven cross-region / cross-cloud DR mirroring (`[substrate.secondary]`):** Active nodes observe eligible primary object-store writes (`MirrorObservedStore`) and push immutable segments, history checkpoints, SSTs, manifests, routing tables, and versioned head/schema snapshots to a secondary cloud/region bucket (e.g., AWS S3 primary + GCS or Cloudflare R2 secondary) via debounced event-driven flushes with zero hot-path bucket `LIST` calls, backed by a periodic `dr.mirror_reconcile_interval_secs` (default `60 s`) reconciliation safety net. Ephemeral cluster liveness, leases, and consumer registries are excluded.
- **Cross-region read replicas (`[dr].role = "read-replica"`):** Deploy strictly read-only standby nodes pointed at the mirrored secondary bucket (requiring only read-only object-store credentials — zero bucket writes, no local journal, no liveness publication). Replicas serve local low-latency `EVENTUAL` `Get`, `GetMany`, and `Scan` queries with optional bounded staleness (`dr.default_max_staleness_ms`, failing closed with `REPLICA_STALE`) and reject all mutations and `LINEARIZABLE` reads with `FAILED_PRECONDITION` (`READ_ONLY_REPLICA`) carrying `dr.active_region_endpoint`.
- **Planned RPO-0 switchover & manual failover (`strata-cli dr`):**
  - `strata-cli dr status --endpoint <addr>` inspects role, generation, freeze gate, mirror backlog, and replica lag.
  - `strata-cli dr freeze --endpoint <primary> --reason "..."` fences writes (`REGION_FROZEN`, persisted at `dr/state.json`) and flushes all pending DR mirrors synchronously.
  - `strata-cli dr promote --endpoint <standby> --new-owner <node> --reason "..." [--dry-run]` advances `gen-{g} -> gen-{g+1}`, materializes clean bootstrap `STSG` segments, `SstManifest` bases, schemas, and promoted partition heads, and records immutable audit entries.
  - `strata-cli dr switchover --primary-endpoint <A> --standby-endpoint <B> --new-owner <node> --reason "..."` automates the full planned RPO-0 sequence (`freeze -> drain -> settle -> promote`). Reversing `[substrate.secondary]` on the promoted region mirrors `gen-{g+1}` back to the demoted region without path collisions.
- **Split-brain-free automated DR failover (`[dr.witness]`):** Configure an optional 3rd-region `ObjectStore` witness hosting `dr/lease.json` via CAS (`OS1`–`OS3`). Active nodes renew the witness lease on `renew_interval_ms` (default `5 s`, TTL `30 s`) and compute a local monotonic pre-expiry fence deadline **before** submitting each CAS (`ttl - safety_margin_ms`). If witness connectivity fails or stalls, the active primary automatically self-fences (`REGION_FROZEN`) strictly before any standby can take over. Standby `read-replica` nodes with `auto_promote = true` monitor `dr/lease.json`; after `expires_at + takeover_grace_ms`, competing standbys race via strict `PutMode::Update` CAS so at most one winner advances `gen-{g} -> gen-{g+1}` and promotes its bucket.
- **Cold restore (`RestoreCluster`):** Boot a fresh cluster pointed at the secondary store with `cluster_generation + 1`, verify via `strata-cli scrub`, and redirect clients.

---

## 7. Access Control & Consumer Lifecycle Operations

- **OIDC/JWT namespace access:** Map namespace `read`, `write`, and `admin` permissions to identity-provider `roles` or `scp` claims inside the namespace schema block (`access:`). Cluster operators hold `Strata.Cluster.Admin` (configurable). `PERMISSION_DENIED` errors name both the namespace and required level.
- **Consumer groups:** Any principal with namespace `read` can create/run a consumer group (`EnsureConsumer`), which stores checkpoints inside `{keyspace}.leases.{consumer}` and dead letters in `{keyspace}.deadletter.{consumer}`.
- **Automatic idle cleanup:** Groups inactive longer than the namespace's `consumer_group_ttl` (default `7 d`; `0` disables) surface `drop_pending = true` at `80%` of TTL and are cleaned up automatically every `10 min` under the `consumer-cleanup` lease (emitting an audit record and a 30-day drop marker so a recreated group logs a warning). Operators can also run `DropConsumer` (requires namespace `admin`; requires `--force` if active within `10 min` or holding dead letters).

---

## 8. Observability & Health Endpoints

- **Health & readiness (`/healthz`, `/readyz`, `StrataAdmin.Health`):** Report node state, `node_id`, `zone`, readiness, and draining status strictly from local memory — never blocking on external network calls.
- **Structured logging (`stderr`):** Controlled via `RUST_LOG` and `--log-format text|json` (or `STRATA_LOG_FORMAT=json` for newline-delimited JSON logs in production log pipelines).
- **Prometheus scrape endpoint (`GET /metrics`):** Lock-free Prometheus `0.0.4` exposition covering the bootstrap partition and every dynamically mounted catalog/split partition:
  - **Node, host, DR & capacity gauges:** `strata_node_ready`, `strata_node_draining`, `strata_auth_enabled`, `strata_in_flight_rpcs`, `strata_cluster_live_nodes`, `strata_upload_lag_ms`, `strata_archive_upload_lag_seconds`, `strata_retained_journal_bytes`, `strata_dr_role`, `strata_dr_frozen`, `strata_dr_mirror_pending_items`, `strata_dr_mirror_flushes_total{trigger}`, `strata_replica_lag_seconds`, `strata_replica_applied_position`, `strata_replica_applied_epoch`, `strata_dr_witness_configured`, `strata_dr_witness_lease_held`, `strata_dr_witness_lease_remaining_seconds`, `strata_dr_witness_auto_promotions_total`, plus 2-second TTL-cached host/process gauges (`strata_process_uptime_seconds`, `strata_host_cpu_cores`, `strata_host_cpu_percent`, `strata_process_cpu_percent`, `strata_process_resident_memory_bytes`, `strata_host_memory_total_bytes`, `strata_host_memory_used_bytes`, `strata_host_disk_total_bytes`, `strata_host_disk_available_bytes` — refreshed lazily only on scrape with zero background polling threads and cgroup v2 memory awareness).
  - **Per-partition & KEDA host-scaling gauges:** `strata_memtable_bytes`, `strata_partition_degraded`, `strata_partition_epoch`, `strata_partition_replicas`, `strata_fold_lag_entries`, `strata_partition_write_qps{partition_id}`, `strata_owned_partitions`, `strata_clock_skew_clamps_total{partition_id}`.
  - **KEDA competing-consumer metrics (`StrataFeed::Consume`, scale-from-zero safe):** `strata_consumer_lag_entries{namespace,keyspace,consumer_group,partition_id}`, `strata_consumer_in_flight{namespace,keyspace,consumer_group,partition_id}`, `strata_consumer_dlq_total{namespace,keyspace,consumer_group,partition_id}`.
  - **Latency histograms:** `strata_write_duration_seconds`, `strata_read_duration_seconds`, `strata_object_store_duration_seconds`.
  - **Reliability & security counters:** `strata_rpc_requests_total{method,status}`, `strata_auth_denied_total{reason}`, `strata_failover_takeovers_total{kind}`, `strata_membership_transitions_total{action}`, `strata_backpressure_events_total{decision}`, `strata_routing_moved_total`, `strata_no_quorum_total`, `strata_object_store_ops_total{op,status}`.
  - Ready-to-use alert rules and a Grafana dashboard aligned to these exact series live under `deploy/observability/prometheus-alerts.yml` and `deploy/observability/grafana-dashboard.json`.
- **OpenTelemetry OTLP/HTTP export (traces, logs & metrics):** Enabled automatically when `OTEL_EXPORTER_OTLP_ENDPOINT` (or per-signal `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` / `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` / `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`) is set; individual signals can be opted out with `OTEL_{TRACES,LOGS,METRICS}_EXPORTER=none`. Exports `strata_*` tracing spans (`POST /v1/traces`), trace-correlated structured log records (`POST /v1/logs`, automatically stamped with the active `traceId`/`spanId` and OTel severity), and periodic/shutdown metrics snapshots (`POST /v1/metrics`) in standard OTLP/HTTP JSON format with `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_SERVICE_NAME`, and `OTEL_METRIC_EXPORT_INTERVAL` support (compatible with OpenTelemetry Collector, Datadog, Splunk, Grafana Alloy/Tempo/Loki/Mimir, Jaeger, Honeycomb, and the .NET Aspire Dashboard).

### Built-in Observability Console & Document Explorer (`GET /`)

When `network.http_listen_addr` (or `--http-addr`) is enabled, `strata-node` serves a zero-dependency Web Console at `GET /` with four access modes controlled by `[network.web_ui]`, `--web-ui`, or `STRATA_WEB_UI`:

| Mode | Default for | Capabilities |
|---|---|---|
| `observability` | Production `strata-node start` | Read-only live telemetry portal (KPI cards, 2 s cached CPU/RAM/disk/uptime host & process meters, write/read latency histograms, RPC throughput, reliability counters, hosted partition health, `GetIndexAdvice`, and live **Cluster Nodes** sibling topology from zero-seed discovery) with configurable auto-refresh (`2s` / `5s` / `15s` / `Paused`, pausing automatically when the browser tab is hidden). Zero document browsing or write UI/scripts are served. |
| `read-only` | Opt-in (`--web-ui read-only`) | Observability portal plus a read-only **Document Explorer** with a hierarchical `Namespace -> Keyspace -> Prefix` navigation tree, schema `key_levels` breadcrumbs, schema-aware CEL filter builder & quick-filter chips, `QueryMetrics`, and syntax-highlighted JSON inspection with one-click copy. No write controls are rendered. |
| `full` | Local `strata-node dev` | Observability portal plus the read/write Document Explorer (`Scan` and `Put`). |
| `disabled` | Opt-in (`--web-ui disabled`) | `GET /`, `GET /v1/console/catalog`, and `GET /v1/console/cluster` return `404 Not Found`. `/healthz`, `/readyz`, and `/metrics` remain active. |

When OIDC/RBAC is enabled on the node, `GET /v1/console/catalog` filters returned namespaces and keyspaces by the caller's read permissions, `GET /v1/console/cluster` redacts sibling node `advertise_addr` values for unauthenticated callers, and the console header exposes an in-memory Bearer token drawer for authenticated inspection. Deep links support `?tab=explorer&ns=<namespace>&ks=<keyspace>&prefix=<a,b>` and `?theme=dark|light`.

**Observability Portal:**

![StrataDB Built-in Observability Portal](https://raw.githubusercontent.com/bradwestness/stratadb/main/assets/console-observability.png)

**Read-Only Document Explorer (Namespace / Keyspace / Hierarchical Prefix Tree):**

![StrataDB Read-Only Document Explorer](https://raw.githubusercontent.com/bradwestness/stratadb/main/assets/console-explorer.png)

For low-level wire and protocol rules behind these procedures, see the repository specifications: [protocol.md](https://github.com/bradwestness/stratadb/blob/main/specs/protocol.md) and [formats.md](https://github.com/bradwestness/stratadb/blob/main/specs/formats.md).
