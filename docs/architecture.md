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

## Change Feed Across Splits

1. Consumers stream committed entries directly from partition replicas (or archived segments for older cursors).
2. Deletes of existing documents always include the previous document image and a tombstone marker.
3. When a consumer reaches a `Seal(N)` entry on a split parent, the server returns `Sealed { children: [child_L, child_R], split_at: N }`.
4. The SDK seamlessly expands the cursor set to both children starting at `N + 1`, preserving per-key ordering without duplicating or dropping records.
