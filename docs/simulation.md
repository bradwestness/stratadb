# Deterministic Simulation (`strata-sim`)

Distributed storage bugs live in rare interleavings of network partitions, slow disks, torn writes, and mid-split crashes. StrataDB makes deterministic simulation a first-class foundation from Phase 0.

## Reproducibility Rules

Every engine crate (`strata-keys`, `strata-node`, and future log/coord/store/feed modules) obeys strict determinism rules:

1. **No ambient time:** Never call `std::time::Instant::now()` or `std::time::SystemTime::now()`. Use `Env::clock()`.
2. **No ambient randomness:** Never call `rand::rng()` or OS entropy. Use `Env::rng()` seeded from the simulation seed.
3. **Deterministic iteration:** Prefer `BTreeMap` / `BTreeSet` over `HashMap` / `HashSet` whenever iteration order can influence protocol messages, flush order, or log entries.
4. **Biased selects:** Every `tokio::select!` in engine and simulator code begins with `biased;` so branch polling order is reproducible.
5. **Zero adapter linkage:** `strata-sim` depends only on `strata-substrate` and `strata-node` — never on `strata-host`, `strata-cloud`, or `object_store`.

Running the same `(seed, profile)` twice must produce the exact same execution trace hash. Any nondeterminism is treated as a bug.

## Virtual Seams & Fault Model

`strata-sim` provides simulated implementations of all four seams:

- **`SimObjectStore`:** Injects configurable latency distributions, transient `Unavailable` errors, `Indeterminate` (write-applied-then-timeout) responses, throttling, and total object-store outages (`osdown` profile). Runs the same `OS1`–`OS11` conformance suite so the simulator never assumes stronger guarantees than real cloud stores provide.
- **`SimLogDevice`:** Models volatile vs. durable buffers, torn unsynced tails with byte corruption on crash, slow `fdatasync` stalls, and disk wipes (both `new_id` and `same_id` restarts).
- **`SimTransport`:** Models symmetric and asymmetric network partitions, zone cuts, message reordering, duplication, stream breaks, and variable delays.
- **`SimClock`:** Virtual monotonic clock + injectable wall-clock skew and VM pauses (freezing tasks while advancing monotonic time).

## Named Invariants & Checkers

See [specs/simulation.md](https://github.com/bradwestness/stratadb/blob/main/specs/simulation.md) for the complete specification and CI profile matrix.

| ID | Category | Property Checked |
|---|---|---|
| `A1`–`A3` | Protocol safety | Replica promises monotonic; appends match previous `(epoch, seq)`; commit index never exceeds quorum |
| `A4`–`A6` | Reconfiguration | No commit before activation; degraded acks only after matching-epoch upload; archive takeover fences dead survivor |
| `I1` | Durability | Zero acknowledged writes lost across crashes, partitions, zone cuts, and degraded survivor wipes |
| `I2` | Archive | Every entry at or below archive watermark is readable from object storage |
| `I3`–`I4` | Consensus | Single committed history per partition; no two owners commit conflicting entries in the same epoch |
| `I5` | Reads | Owner reads are linearizable with respect to acknowledged writes |
| `I6` | Idempotency | Retried mutations with the same idempotency key apply at most once across failovers and splits |
| `I7` | Splits | Splits never lose, duplicate, or misroute keys, even with crashes immediately after `Seal` |
| `I8` | Change feed | Consumers observe all mutations per key in order across splits, with delete before-images |
| `I9` | Base store | Memtable + SST reads match exact log replay |
| `I10` | Compaction & GC | Compaction and GC never drop live keys, split-child SSTs, or active snapshot/PITR references |
| `I11` | Indexes | Active global and local secondary indexes converge to match the source keyspace |
| `I12` | Backpressure | Memory and retained journal disk remain bounded under overload via `RetryAfter` admission control |
| `I13`–`I14` | Mutations | Patch splicing matches reference JSON evaluation; deletes include accurate before-images |
| `L1`–`L2` | Liveness | Partition recovers a writer after failover and regrows back to RF 2 after zone heal |
| `S1`–`S2` | Queries | Scans, skip-scans, and CEL filters match a full-scan reference oracle |
| `O1`–`O2` | Stateless log | `object`/`memory-object` parallel puts commit in contiguous `seq` prefix order; warm followers stay consistent |
| `T1` | TTL & expiry | Expired documents hide immediately on read/scan and sweep into `EXPIRED` feed deletes |
| `X1` | Online indexes | Live index builds lose no concurrent mutations; verified index scans drop stale entries |
| `R1` | Profile switch | Live `object` ↔ `full` switches preserve `I1`–`I8`, monotonic versions, and crash roll-forward |
| `H1` | Clock skew | Committed HLCs remain monotonic and clamped within `500 ms` of healthy peers under `±60 s` skew |

## Simulation Profiles (Planned)

- `smoke` — fast (~32 seeds, < 30 s) local pre-commit sanity check.
- `safe` — mixed crashes and partitions verifying `I1`–`I6`, `I13`–`I14`, `L1`.
- `zonecut` / `degraded` — prolonged zone isolation, shrink to RF 1, degraded uploads, survivor wipes, and regrow.
- `split` — concurrent reads/writes/feeds with crashes injected 0–500 ms around `Seal`.
- `osdown` / `skew` — object-store outages (verifying storm guard) and wall-clock jumps (verifying HLC bounds).
