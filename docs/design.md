# StrataDB Design

Core architecture and protocol specification for StrataDB — a cloud-agnostic, hierarchical-key document database built over pluggable object storage.

## Design Goals

1. **Horizontal write scale** via range-partitioned single-writer partitions.
2. **Pull-model change feed** backed directly by the partition commit log: arbitrary consumer groups with independent cursors and zero per-consumer server replication slots.
3. **Zero cloud lock-in**: run on AWS, Azure, GCP, Cloudflare R2, on-premises S3-compatible stores, or a laptop filesystem through four minimal traits.
4. **No Raft / no central controller**: epochs, ownership, failover, splits, and rebalancing are coordinated through conditional object-store writes (Vertical Paxos style).
5. **Deterministic simulation first**: every engine crate runs identically inside an in-memory deterministic simulator with injectable faults and exact seed replay.

## Keys, Keyspaces & Documents

- **Namespaces & keyspaces.** A cluster hosts one or more namespaces (`default` out of the box), each containing named keyspaces (e.g. `storefront/products`, `storefront/orders`, `storefront/carts`).
- **Hierarchical tuple keys.** Each keyspace declares an ordered list of key levels and their types (`string`, `int64`, `uint64`, `float64`, `bool`, `bytes`, `uuid`, `timestamp`), for example:
  ```text
  keyspace: products
  levels:   (department: string, category: string, brand: string, model: string, sku: string)
  group:    depth 2  -> (department, category)
  ```
- **Order-preserving binary encoding (`strata-keys`).** Tuples encode to lexicographically comparable byte strings so tuple order equals unsigned byte order. A prefix (`electronics:audio:*`) maps directly to one contiguous byte range `[enc(prefix), exclusive_end(prefix))`.
- **Transaction groups.** A keyspace sets a `group_depth` prefix (for example `(region, customer_id, order_id)` on `orders`). Splits never cut across a transaction group, so an order and all of its line items live together and support atomic multi-key `Batch` operations and synchronous local secondary indexes without distributed 2PC.
- **Documents.** UTF-8 JSON bytes carried end to end as `Bytes` without unnecessary transcoding. Maximum document size defaults to 2 MiB; key tuple max 1 KiB.

## Partitions, Liveness & Epochs

- **Equal nodes, no controller.** Every node periodically renews a small liveness record in object storage (`cluster/nodes/{node_id}`) via conditional update (`PutMode::Update`).
- **Partition head records.** Each partition's authoritative state lives in a single JSON head record (`partitions/{pid}/head`) containing:
  - `epoch`: strictly monotonic `u64` fencing token
  - `owner`: current owner node ID
  - `replicas`: active data configuration (RF 2 across two zones by default; RF 1 while degraded; RF 3 optional)
  - `learners`: catch-up nodes preparing for promotion
  - `degraded`: whether the partition currently requires upload-before-acknowledge
  - `activated`: whether the current epoch has committed its epoch-start barrier
  - `owner_history`: bounded map of `(epoch -> owner)` for archive/restore verification
- **Fencing.** Replicas persist `promised_epoch` durably before answering an owner. Any `Append` with `epoch < promised_epoch` is rejected, and object-store segment uploads fence stale owners via create-only dense sequence numbers (`PutMode::Create`).

## Replicated Log Protocol (RF 2 with Shrink & Regrow)

1. **Normal writes (RF 2):** The owner assigns `(epoch, seq)`, batches incoming writes per group-commit tick, and writes to its local `LogDevice` while streaming `Append` to the peer replica in a second zone. Once both replicas `fdatasync`, the batch commits (~1–3 ms) and applies to the owner's memtable.
2. **Replica/zone loss (Shrink → Degraded RF 1):** If the peer replica fails to acknowledge within 2 s, the owner freezes commits, uploads its committed prefix to object storage, executes a conditional update on the partition head record (`epoch + 1`, `rf = 1`, `degraded = true`), uploads the epoch-start barrier, and activates `epoch + 1`. While degraded, every write commits only after its segment is durably uploaded to multi-AZ object storage (`RPO 0`).
3. **Owner loss (Takeover):** Peers observe the owner's liveness record unchanged past the expiry window (15 s), stagger takeover attempts in preference order, and race a conditional update on the head record to claim `epoch + 1` as degraded RF 1. A storm guard halts automated takeovers during an object-store outage.
4. **Survivor loss while degraded (Archive Takeover):** If the lone RF-1 survivor loses its disk or dies, another live node places a create-only fence object at the survivor's next archive sequence number, takes over the head record, and recovers cleanly from archived segments (`RPO 0`).
5. **Healing (Learner → Promotion Regrow):** Once a healthy node exists in the missing zone, the owner registers it as a learner, streams log catch-up (from archive + active log), promotes it to RF 2 at `epoch + 2`, activates, and returns to millisecond commits.

## Tiered Storage (L1 / L2 / L3) & Tier Profiles

- **L1 (Memory):** Group-commit buffer, pending view (uncommitted in-flight mutations), active memtable, immutable flushing memtables, and hot block cache.
- **L2 (Durable Log):**
  - In `full` profile: `NodeJournal` on local NVMe (`shared-local-file`) or persistent block volumes (`shared-volume-file`), with replicas across zones. Existing per-partition `FormattedJournal` deployments use `local-file` or `volume-file`.
  - In `object` and `memory-object` profiles: the same unified node-wide segment uploader writing create-only `STSG` segments on a configurable idle-silent flush tick (default `100 ms`, tunable `25 ms`–`1000 ms`) to object storage (AWS S3 / S3 Express One Zone, Azure Blob, GCS, Cloudflare R2, or S3-compatible).
- **L3 (Cold Base Store & Archive):** Immutable archived log segments, catalogs, LSM SST files (zstd-compressed blocks with Bloom filters and earliest-expiry stats), and versioned manifests with a conditional `current` pointer.

| Profile | Local Disk Required | Commit Latency | Read Path | Best For |
|---|---|---|---|---|
| `object` | None (stateless) | ~25–150 ms (configurable tick) | Object store + small cache (`Owner` reads coalesced) | Scale-to-zero, dev, cost-sensitive / batchable workloads |
| `memory-object` | None (stateless) | ~25–150 ms (configurable tick) | Sub-ms `Eventual` from warm memtables; coalesced `Owner` reads | Read-heavy / feed-heavy services without stateful disks |
| `full` | NVMe or block volume | ~1–3 ms | In-memory + local SST cache | Write-heavy, low-latency, or steady-trickle workloads (lowest object-store PUT cost) |

## Patch, Deletes, Idempotency & TTL

- **Patch:** JSON-path operations (`set`, `add`, `remove`, `replace`, `increment`, `move`) with optional CEL preconditions apply atomically in log order on the owner via lazy UTF-8 JSON splicing.
- **Deletes:** Deleting an existing document records both a tombstone and the full previous document so downstream change-feed consumers always know what was removed.
- **Idempotency:** Clients attach a UUID idempotency key per logical mutation. The owner deduplicates retries across group commits, restarts, failovers, and splits via an in-memory + log-backed idempotency window.
- **TTL:** Keyspace default TTL plus optional per-write override measured from last write time. Expired documents are hidden immediately on read and swept through the delete path so feed consumers receive `reason = EXPIRED` records.

## Change Feed & Secondary Indexes

- **Change feed:** `Subscribe` tails committed entries from partition replicas (falling back to archived segments for historical positions). Consumer groups checkpoint cursors inside an internal StrataDB keyspace; idle groups expire automatically.
- **Local indexes:** Colocated in the same transaction group and updated synchronously in the same log entry.
- **Global indexes:** Stored as internal keyspaces maintained asynchronously from the source keyspace's change feed with per-entry `sourceVersion` guards and dead markers. New indexes added to live keyspaces transition `building` → backfill → `active` without blocking writes.

## Security & Tenancy

- **Cloud-neutral authentication:** Pluggable auth supporting generic OIDC/JWT bearer tokens (`iss`, `sub`, role/scope claims), mTLS client certificates, or disabled auth for local development.
- **Namespace RBAC & quotas:** Read/write/admin permissions and resource limits scoped per namespace.
- **Transport & data-at-rest:** Mutual TLS between nodes and clients in production; opt-in engine envelope encryption (KMS-backed or static wrapping key) plus opt-in client-side field encryption for sensitive fields.
- **Opt-in cross-cloud DR:** Dual-upload mode mirrors immutable archives and versioned coordination records to a secondary `ObjectStore` in another region or cloud provider.

## Invariants

Every protocol and storage change must uphold the named invariants checked by `strata-sim` (see [docs/simulation.md](simulation.md) and the full engineering specifications in [specs/](https://github.com/bradwestness/stratadb/blob/main/specs/README.md)):

- **I1 (Durability):** No acknowledged write is ever lost across single-node, single-zone, or degraded-survivor failure.
- **I2 (Archive completeness):** Every entry below the archived horizon is readable from object storage.
- **I3 (Epoch monotonicity & prefix matching):** Committed logs never diverge across replicas or epochs.
- **I4 (Single active owner per epoch):** Two nodes never commit different entries at the same `(epoch, seq)`.
- **I5 (Linearizable owner reads):** Owner reads reflect all previously acknowledged writes.
- **I6 (Idempotency):** Replaying a write with the same idempotency key never applies twice, even across failover or split; mismatched payloads return `IDEMPOTENCY_CONFLICT`.
- **I7 (Split atomicity):** Partition splits neither lose nor duplicate keys, even when crashing at any step after `Seal`.
- **I8 (Feed completeness & order):** Consumers observe every committed mutation per key in log order across splits, including delete before-images.
- **I9 (SST / base-store fidelity):** Reading through memtable + SST manifests equals replaying the logical log.
- **I10 (Compaction & GC safety):** Compaction and garbage collection never drop live keys, split-child SST references, or active PITR/snapshot data.
- **I11 (Secondary index convergence):** Active global and local secondary indexes converge to match the source keyspace.
- **I12 (Backpressure & resource bounds):** Under sustained overload or slow storage, memory and retained journal disk stay bounded via `RetryAfter` admission control.
- **I13 (JSON Patch fidelity):** Lazy UTF-8 JSON splicing matches a reference parsed-DOM evaluator on every patch and error case.
- **I14 (Delete before-images):** Every delete of an existing key records the exact pre-delete document; missing-key deletes write no log entry.
