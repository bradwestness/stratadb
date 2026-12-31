# StrataDB Architecture

Visual overview of StrataDB's components, storage tiers, replication and failover flows, metadata-only splits, and pluggable multi-cloud substrates.

## System Context

```mermaid
flowchart LR
    Rust["Rust services<br/>strata-client"] -->|gRPC| Cluster
    SDKs["TypeScript · Go · Python · C# · JVM<br/>typed SDKs"] -->|gRPC / Connect| Cluster
    CLI["strata-cli<br/>admin, inspect, check-substrate"] -->|gRPC / Direct Store| Cluster

    subgraph Cluster["StrataDB Cluster (Equal Nodes across 2+ AZs, No Controller)"]
        direction TB
        N1["Node A (Zone 1)<br/>L1 Memory + L2 Log + SST Cache"]
        N2["Node B (Zone 2)<br/>L1 Memory + L2 Log + SST Cache"]
        N1 <-->|"gRPC Peer Transport<br/>Append, Heartbeat, FetchLog"| N2
    end

    N1 --> L3
    N2 --> L3
    L3[("Primary Object Store (L3)<br/>AWS S3 · Azure Blob ZRS · GCS · R2 · MinIO · FS<br/>Heads · Routing · Segments · SSTs · Manifests")]
    L3 -.->|"opt-in dual upload"| DR[("Secondary Object Store<br/>paired region or another cloud")]
    Cluster -->|"pull change feed"| Consumers["Alerting · Search · Analytics · Warehouses"]
```

## Storage Tiers & Composable Tier Profiles

Every keyspace selects a tier profile matching its latency and cost target. One cluster can host mixed profiles.

```mermaid
flowchart TB
    subgraph Profiles["Tier Profiles per Keyspace"]
        direction LR
        P1["object<br/>Stateless compute<br/>L3 object-store log only<br/>~25-60 ms commits, RPO 0"]
        P2["memory-object<br/>Stateless compute + RAM cache<br/>Fast reads & warm followers<br/>~25-60 ms commits, RPO 0"]
        P3["full<br/>L1 RAM + L2 RF-2 disk log + L3 store<br/>~1-3 ms commits, RPO 0"]
    end

    subgraph Seams["Pluggable Storage Seams"]
        L1["L1: Process Memory<br/>group commit, pending view, memtable"]
        L2A["L2 (full): LogDevice + Transport<br/>local NVMe or block volume (EBS / Hyperdisk / SSD v2)"]
        L2B["L2 (object profiles): ObjectStore (log_objects)<br/>S3 Express / S3 / Premium Blob / GCS / R2"]
        L3["L3 (all profiles): ObjectStore (primary)<br/>multi-AZ object storage"]
    end

    P3 --> L1 --> L2A --> L3
    P2 --> L1 --> L2B --> L3
    P1 --> L2B --> L3
```

## Write Path (Full Profile, RF 2)

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Partition Owner (Zone 1)
    participant R as Replica (Zone 2)
    participant S as Primary Object Store (L3)

    C->>O: Put / Patch / Delete (key, doc, idempotency_key)
    Note over O: Assign (epoch, seq), update pending view
    par Parallel group-commit batch
        O->>O: Append & fdatasync local journal
    and
        O->>R: Peer Append(epoch, prev_seq, entries)
        R->>R: Verify epoch >= promised, fdatasync journal
        R-->>O: AppendAck(epoch, matched_seq)
    end
    Note over O: Quorum reached (2/2), apply to memtable
    O-->>C: Ok(version)
    Note over O,S: Async background archive (every 1 s or 4 MiB)
    O->>S: Put(Create) node-wide segment + catalog
```

## Failover, Shrink & Regrow (RPO 0)

When a non-owner replica or its zone disappears, StrataDB shrinks the replica set via a single conditional object-store write and switches the surviving owner to **upload-before-acknowledge** until a replacement replica catches up.

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Owner (Zone 1)
    participant R as Replica (Zone 2)
    participant S as Object Store (L3)
    participant N as Replacement Node (Zone 2)

    O-xR: Append times out (2 s ack timeout)
    Note over O: Freeze commits, flush committed prefix to L3
    O->>S: Put(Update(token)) head: epoch+1, rf=1, degraded=true
    O->>S: Put(Create) epoch-start barrier segment
    O->>S: Put(Update(token)) head: activate epoch+1
    Note over O: Degraded mode: ack writes only after L3 segment upload (RPO 0)
    C->>O: Write
    O->>S: Put(Create) segment containing write
    O-->>C: Ok (RPO 0 preserved)
    N->>S: Register liveness in Zone 2
    O->>S: Put(Update) head: add N as learner
    O->>N: Catch up via Archive + Append stream
    O->>S: Put(Update) head: epoch+2, promote N, rf=2
    Note over O: Activate epoch+2 -> back to ~1-3 ms RF-2 commits
```

## Metadata-Only Partition Split

```mermaid
sequenceDiagram
    participant O as Parent Owner
    participant R as Replica
    participant S as Object Store (L3)

    Note over O: Pre-flush memtable to SSTs
    Note over O: Pause writes briefly, append Seal(split_key) at pos N
    O->>R: Replicate Seal(N)
    O->>S: Flush remaining tail through N to SSTs
    O->>S: Put(Create) child-L & child-R manifests referencing shared SSTs
    O->>S: Put(Create) child-L & child-R head records
    O->>S: Put(Create) routing/v{n+1} + Update routing/current
    Note over O: Child partitions serve traffic immediately (zero SST copying)
```

## Consumer Modes & Trade-Offs (Zero External Broker)

StrataDB decouples horizontal consumer concurrency from physical partition count without running Kafka, RabbitMQ, or Service Bus. Choose the mode matching your ordering and latency needs:

| Mode | Ordering Guarantee | Max Parallel Workers | Hot-Key Behavior | Rebalance / Lease Contention | Scale-to-Zero (`0 -> N -> 0`) | Best For |
|---|---|---|---|---|---|---|
| **`Consume(KEY_STICKY)`** *(default competing)* | **Strict per-key** (at most 1 in-flight record per key across all workers) | **Unlimited** (`N >> P`, decoupled from physical partitions) | Serializes updates to the same hot key; distinct keys fan out freely | **None** — server-side credit pull + bounded ack bitmap (`4,096` window) | **Yes** (KEDA on `strata_consumer_lag_entries`; `Drain` refunds attempts) | General event-driven workers, KEDA autoscaling, projections, webhooks |
| **`Consume(UNORDERED)`** | None (at-least-once) | **Unlimited** (`N >> P` even on a single hot key) | Maximum concurrency across repeated writes to the same key | **None** — credit pull + bounded ack bitmap | **Yes** (KEDA on `strata_consumer_lag_entries`) | Idempotent/commutative workloads (search indexing, cache busting, fan-out notifications) |
| **`Subscribe` + `LiveFeedProcessor`** | **Strict per-partition** (cross-key commit order within a partition) | `<= P` (1 active owner per partition via `{ks}.leases.{consumer}`) | Same as partition limit | Low (`10 s` renew, max 1 steal/tick, instant release on `stop()`) | Possible with `minReplicaCount: 0` (scales up to `P`) | Cross-key transactional projections, ordered ledgers, CDC sinks requiring partition order |
| **`Watch`** | Live state transitions (`ENTERED` / `UPDATED` / `LEFT`) | Per-subscriber (independent) | Coalesced into live state transitions | None (stateless subscription) | Client-managed | Live UI queries, cache sync, alerting on CEL predicate membership |

## Host Scaling Profiles & Trade-Offs (`strata-node` Compute)

Every keyspace selects one of three storage profiles. Stateless (`object` / `memory-object`) and disk-backed (`full`) pods can run side by side in the same cluster and migrate live via `ApplySchema`:

| Profile | K8s Workload | Write Latency | Read Latency (`EVENTUAL` / `LINEARIZABLE`) | Elastic Host Scaling (KEDA) | Scale-to-Zero | Memory Bounds | Failover (RPO / RTO) |
|---|---|---|---|---|---|---|---|
| **`object`** | Stateless `Deployment` (no PVCs) | ~25–60 ms (object-store commit, idle-silent) | Cold SST + bounded LRU / coalesced liveness `GET` | **Fast** — auto-split (`2,000` QPS/30 s) + `~50 ms` zero-fence handoff on `DrainNode` | **Yes (`$0` idle PUTs)** | Bounded LRU SST cache + overlay fold | `RPO 0` / ~15–20 s crash, `~50 ms` drain |
| **`memory-object`** | Stateless `Deployment` (no PVCs) | ~25–60 ms (object-store commit, idle-silent) | **Sub-ms same-zone** via remote warm followers (`Follow`) / coalesced liveness `GET` | **Fast** — new pods attach as warm followers immediately to absorb read spikes, then adopt split partitions | **Yes (`$0` idle PUTs)** | Bounded LRU + warm overlay pruned after fold | `RPO 0` / prioritized warm-follower takeover |
| **`full`** | `StatefulSet` (NVMe / block PVC per pod) | **~1–3 ms** (RF-2/RF-3 disk quorum + async L3 archive) | **Sub-ms same-zone** from local/peer replica / quorum `ReadIndex` | Planned scale-out (PVCs + learner catch-up; `15–60 s` regrow hysteresis) | No (persistent journal volumes) | Bounded memtable (`50%` soft / `80%` hard backpressure) | `RPO 0` / `2 s` shrink, ~15–20 s owner loss |

## Change Feed Across Splits

1. Consumers stream committed entries directly from partition owners/replicas (or archived segments for older cursors) via `Subscribe` (strict partition order) or `Consume` (brokerless competing consumers with `KEY_STICKY` or `UNORDERED` dispatch).
2. Deletes of existing documents always include the previous document image and a tombstone marker.
3. When a partition splits at `Seal(N)`, `Subscribe` emits `Sealed { children: [child_L, child_R], split_at: N }` and `Consume` emits `PartitionSealed` once all pre-seal deliveries are acked or dead-lettered.
4. SDKs seamlessly expand cursors and worker sessions to both children starting at `N + 1`, preserving ordering without duplicating or dropping records.
