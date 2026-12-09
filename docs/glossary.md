# StrataDB Glossary & Naming Conventions

Canonical vocabulary used across StrataDB code, configuration, specifications, and documentation. Consistent terminology prevents confusion across storage, replication, and client layers.

## Core Concepts

| Term | Meaning |
|---|---|
| **Namespace** | Administrative and access-control boundary containing keyspaces (e.g., `storefront`, `analytics`, or `default` in a single-namespace cluster). Carries `access` RBAC rules and `consumer_group_ttl`. |
| **Keyspace** | Named collection of JSON documents sharing one hierarchical tuple key schema, `group_depth`, `field_naming`, `tier_profile`, `retention_class`, and optional secondary indexes (qualified as `{namespace}/{keyspace}`, e.g., `storefront/products`). |
| **Internal keyspace** | Engine-managed keyspace nested under a user keyspace using a dot suffix: `{ks}.{index}` (secondary index), `{ks}.leases.{consumer}` (consumer group checkpoints), or `{ks}.deadletter.{consumer}` (parked poison records). |
| **Transaction group** | All keys sharing the first `group_depth` key levels of a keyspace (e.g., `(region, customer_id, order_id)` in `storefront/orders`). Partition splits never cut through a transaction group, enabling atomic single-partition `Batch` writes and synchronous local indexes. |
| **Partition** | Contiguous byte-range slice `[min_key, max_key)` of a keyspace owned by a single writer (`owner`) at a time and identified by a `u64` `partition_id`. |
| **Partition head (`head.json`)** | Authoritative coordination record in object storage holding a partition's `epoch`, `owner`, `replicas`, `joint_replicas`, `standby`, `fresh_members`, `followers`, `owner_history`, `tier_profile`, and `state`. |
| **Epoch (`partition_epoch`)** | Strictly monotonic `u64` fencing token incremented on every takeover, shrink, promotion, or profile switch. |
| **Node epoch (`node_epoch`)** | Strictly monotonic `u64` per node incremented on every process restart and bumped by peers during takeover, cleanly orphaning stale ownership and separating archive segment prefixes. |
| **Activation** | Same-epoch CAS update on `head.json` clearing `joint_replicas` and recording `first_position` after a new epoch's `Barrier` commits. Unactivated epochs cannot acknowledge client writes or publish `archived_hwm`. |
| **Data configuration** | The set of replicas holding every previously committed entry (`joint_replicas` while unactivated, else `replicas`). |
| **Standby** | A former replica removed during an RF shrink (`head.standby`); prioritized for takeover and regrow once healthy again. |
| **Learner** | A catch-up node listed in `head.fresh_members` during regrow. Streams archive + active log without participating in write quorums until promoted. |
| **Warm follower** | A non-quorum subscriber (`head.followers`) in the `memory-object` profile that tails committed entries for low-latency `EVENTUAL` reads and fast failover. |
| **Tier profile** | Storage and replication profile of a keyspace: **`object`** (stateless, object-store log only), **`memory-object`** (stateless + in-memory cache and warm followers), or **`full`** (replicated local/volume journal across zones + object-store cold tier). |
| **Object-store log (`oblog`)** | Stateless write mode in `object` and `memory-object` profiles that commits directly through the unified node-wide segment uploader (`gen-{g}/segments/...`) using configurable flush ticks and contiguous prefix commits. |
| **Segment (`STSG`) & Fence (`STFN`)** | Immutable node-wide archived log segments uploaded with dense sequence numbers (`PutMode::Create`), and create-only fence records placed at the next sequence number (or first gap) to stop a deposed one-member owner. |
| **Fold** | Flushing a partition's active memtable into an immutable zstd-compressed SSTable (`STST`) and advancing the partition manifest. |
| **Consumer group** | A named pull change-feed consumer (`consumer`) whose participating instances balance partition leases and persist durable checkpoints inside `{ks}.leases.{consumer}`. |
| **Poison record** | A change-feed record that deterministically fails deserialization (`1` attempt), carries an unknown operation (`1` attempt), or exhausts handler retries (`5` attempts), routed to `{ks}.deadletter.{consumer}` by default. |
| **Pending view** | Owner-side overlay of uncommitted sequenced writes on top of the committed memtable, allowing pipelined `Patch` and conditional mutations to evaluate in strict log order without waiting for `fdatasync`. |
| **Substrate** | The four minimal pluggable traits in `strata-substrate`: `ObjectStore`, `LogDevice`, `Transport`, and `Clock`. |

## Words We Deliberately Avoid

To keep terminology unambiguous across cloud providers and distributed-systems literature:

| Avoid | Use Instead | Why |
|---|---|---|
| *Leader* / *Raft* | **Owner** / **Fenced log** | StrataDB does not run Raft or leader election; ownership is coordinated via conditional object-store writes. |
| *Table* / *Collection* / *Container* | **Keyspace** | Reflects StrataDB's hierarchical range-partitioned key space rather than relational tables or Cosmos containers. |
| *Partition key* | **Transaction group** (prefix of length `group_depth`) | Partitions are dynamic range splits, whereas transaction groups define atomic co-location boundaries. |
| *Blob* / *Bucket* / *S3* (in engine code or profiles) | **Object store** (`ObjectStore`), **`object`** / **`memory-object`** / **`full`** profiles | StrataDB is cloud-agnostic across AWS S3, Azure Blob, GCS, Cloudflare R2, MinIO, and local filesystems. |
| *ETag* / *HTTP 412* (in engine code) | **`VersionToken`** / **`AlreadyExists`** / **`Precondition`** / **`Indeterminate`** | Keeps engine crates completely decoupled from HTTP and cloud SDK internals. |
| *Standby* (for `memory-object` caches) | **Warm follower** | Reserves **standby** strictly for shrunk RF members in `head.standby`. |
| *Shard* | **Partition** | One term across storage, routing, feeds, and admin APIs. |
| *WAL* (when meaning archived segments) | **Local journal (`NodeJournal`)** vs. **Archived segment (`STSG`)** | Distinguishes mutable local disk rotation from immutable object-store history. |

## Naming & Formatting Rules

- **Keyspace & namespace segments:** lowercase ASCII `[a-z][a-z0-9_]{0,62}`, qualified as `{namespace}/{keyspace}`.
- **Object-store paths:** lowercase ASCII `[a-z0-9_.-]` only; user keys are never embedded in object paths.
- **Units:** binary sizes (`KiB`, `MiB`, `GiB`) everywhere; timestamps explicitly suffixed `_ms` (Unix milliseconds) or `_us` (microseconds / HLC).
- **Wire enums (`strata.v1`):** every public protobuf enum starts with `*_UNSPECIFIED = 0` (omitted from high-level SDK enums).
