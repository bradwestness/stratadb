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

## Opt-In Storage Layers (Per Keyspace)

Every keyspace starts on the same durable **Base Layer** (your PaaS object store) with **RPO 0** and the exact same SDK/API. You only stack faster layers on the keyspaces whose latency justifies them — and you can promote or demote any keyspace live via `ApplySchema` with zero data migration or application code changes. One cluster can freely mix all three profiles side by side:

```mermaid
flowchart TB
    API["Same SDK & API (Put · Patch · Scan · Watch · Consume · ApplySchema)"]
    API --> KS1
    API --> KS2
    API --> KS3

    subgraph KS1["audit_events · Base Only (object)"]
        O0["Stateless compute · zero local disks<br/>Direct CAS writes to bucket<br/>~25-60 ms commits · $0 scale-to-zero"]
    end

    subgraph KS2["catalog · + Layer 1 (memory-object)"]
        M1["+ Layer 1: Warm Memory & Followers<br/>Still stateless · zero local disks<br/>sub-ms reads · ~25-60 ms commits"]
    end

    subgraph KS3["orders · + Layer 1 + Layer 2 (full)"]
        F2["+ Layer 2: 2-Zone RF-2 Disk Log<br/>NVMe / block PVC journal<br/>~1-3 ms commits (falls back to L3 on zone loss)"]
        F1["+ Layer 1: Warm Memory & Memtable<br/>sub-ms reads · group commit"]
        F2 --> F1
    end

    O0 --> L3
    M1 --> L3
    F1 --> L3

    L3[("Base Layer (Always On): Any PaaS Object Store (L3)<br/>AWS S3 · Azure Blob · GCS · R2 · MinIO · Local FS<br/>Configuration master · CAS fencing · SSTs · Commit-log archive")]
    L3 -.->|"opt-in DR layer"| DR[("Secondary Object Store<br/>Paired region or second cloud")]
```

| Layer / Profile | What You Add | What You Unlock | Still Stateless? | RPO |
|---|---|---|---|---|
| **Base (`object`)** | Just an object-store bucket (+ stateless compute or `EmbeddedClient`) | Zero disks, `$0` scale-to-zero, ~25–60 ms commits | **Yes** | `0` |
| **+ Layer 1 (`memory-object`)** | In-memory SST cache + stateless warm followers | Sub-ms same-zone reads & low-latency feed tailing | **Yes** | `0` |
| **+ Layer 2 (`full`)** | Two-zone RF-2 NVMe / block-volume journal | ~1–3 ms writes (automatic L3 fallback on zone loss) | No (2-zone PVCs) | `0` |
| **+ DR Layer** *(optional)* | Secondary bucket in another region or cloud | Dual-upload + automated active-passive failover | Matches keyspace | `0` |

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

StrataDB decouples horizontal consumer concurrency from physical partition count without running Kafka, RabbitMQ, or Service Bus.

**Default rule of thumb:** Use **`CompetingFeedConsumer` (`Consume`)** for background workers — its built-in `KEY_STICKY` dispatch gives you strict per-key FIFO ordering, unlimited KEDA worker scaling (`N >> P`), and zero rebalance overhead without tuning modes. Use **`Watch`** for live UI/cache queries. Reach for the lower-level escape hatches (`Subscribe` or `UNORDERED`) only when you specifically need cross-key partition commit order, external offset management (CDC/connectors), or parallel execution on a single hot key.

| Surface | Role | Ordering Guarantee | Max Parallel Workers | Coordination & Scale-to-Zero |
|---|---|---|---|---|
| **`Consume`** *(default `KEY_STICKY`)* | **Default worker fleet** (webhooks, projections, KEDA jobs) | **Strict per-key** (or `group_depth` prefix; at most 1 in-flight per key) | **Unlimited (`N >> P`)** across distinct keys | None (credit pull + `4,096`-record ack bitmap); native KEDA `0 -> N -> 0` with `Drain` attempt refund |
| **`Watch`** | **Live queries** (UI sync, cache invalidation, CEL alerts) | Live membership transitions (`ENTERED` / `UPDATED` / `LEFT`) | Independent per subscriber | Stateless subscription; client-managed |
| **`Subscribe`** *(+ `LiveFeedProcessor`)* | *Escape hatch:* CDC connectors, log replay, cross-key ledgers | **Strict per-partition** (cross-key commit order) | `<= P` (1 owner per partition via `{ks}.leases.{consumer}`) | Partition leases (`10 s` renew) or external client cursors |
| **`Consume(UNORDERED)`** | *Escape hatch:* single hot-key bottleneck with idempotent handler | None (at-least-once) | **Unlimited (`N >> P`)** even on one key | Same credit pull + ack bitmap + KEDA `0 -> N -> 0` |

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
