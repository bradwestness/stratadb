# StrataDB Deterministic Simulation Specification (`strata-sim`)

Authoritative specification for the deterministic simulation runtime, virtual substrate fault model, safety/liveness invariant checkers, failure artifacts, and CI simulation profiles.

## 1. Determinism Rules

Every engine crate (`strata-keys`, `strata-node`, and future storage/feed/index modules) plus `strata-sim` MUST obey:

1. **Zero ambient clocks:** Never call `std::time::Instant::now()` or `std::time::SystemTime::now()`. All monotonic and wall time flows through `Env::clock()`.
2. **Zero ambient randomness:** Never call `rand::rng()` or OS entropy. All random decisions flow through `Env::rng()` seeded deterministically.
3. **Deterministic iteration:** Use `BTreeMap` / `BTreeSet` (never `HashMap` / `HashSet`) wherever iteration order influences messages, flushes, log ordering, or state transitions.
4. **Biased selects:** Every `tokio::select!` in engine and simulator code begins with `biased;`.
5. **Strict crate isolation:** `strata-sim` depends ONLY on `strata-substrate` and `strata-node` — never on `strata-host`, `strata-cloud`, or `object_store`.
6. **Bit-exact replay:** Running the same `(seed, profile)` twice MUST produce the identical `SimTrace` hash. Any divergence is a test failure.

---

## 2. Virtual Substrate Fault Model

| Virtual Seam | Injectable Faults | Conformance |
|---|---|---|
| `SimObjectStore` | Configurable latency distributions, transient `Unavailable`, throttling (`Throttled`), `Indeterminate` (write applied on store before timeout returned to caller), per-node isolation, full store outage (`osdown`), read-after-write consistency checks. | Passes `OS1`–`OS11` so simulation never assumes stronger semantics than real PaaS stores. |
| `SimLogDevice` | Volatile vs. `fdatasync`-durable split buffers, torn unsynced tails with byte corruption on crash, slow `fdatasync` stalls, mid-log bit-rot corruption, disk wipes (`same_id` and `new_id` restarts). | Passes `LD1`–`LD4`. |
| `SimNetwork` / `SimTransport` | Symmetric & asymmetric network partitions, full zone cuts (`zone-a` ↔ `zone-b`), packet drops, duplicates, reordering, stream disconnects, variable delivery latency. | Models `PeerReplication` framing faithfully. |
| `SimClock` | Virtual monotonic timeline, per-node wall-clock skew/jumps (forward and backward), VM/GC pauses (freezing a node's tasks while global monotonic time advances). | Passes `CK1`–`CK3`. |

---

## 3. Complete Invariant & Checker Catalogue

Online checkers run continuously during simulation; offline checkers run against the recorded operation history, logs, and object store at the end of every seed.

### 3.1 Protocol & Reconfiguration Assertions (`A1`–`A6`)

| ID | Phase | Property Verified |
|---|---|---|
| `A1` | Phase 1 | Replica `promised_epoch` is strictly monotonic and durable before acknowledging any `Probe` or `Append`. |
| `A2` | Phase 1 | Appended entries match `(prev_epoch, prev_position)`; conflicting suffixes are truncated cleanly before applying new entries. |
| `A3` | Phase 1 | Owner `commit_position` never advances past `W` durable copies (including owner's own `fdatasync`) or before `barrier_position`. |
| `A4` | Phase 1 | Unactivated epochs (`joint_replicas != null`) never commit or acknowledge client writes, never publish `archived_hwm`, and never treat pre-activation uploads as committed. |
| `A5` | Phase 1 | Degraded RF-1 writes acknowledge ONLY after both local `fdatasync` and matching-epoch (`upload_epoch == epoch`) segment upload succeed. |
| `A6` | Phase 1 | Archive takeover places a create-only `STFN` fence for every active incarnation before reading archive and activating, making deposed RF-1 uploads strictly impossible past the fence. |

### 3.2 Core Safety Invariants (`I1`–`I14`)

| ID | Phase | Property Verified |
|---|---|---|
| `I1` | Phase 1 | **Durability:** Zero acknowledged writes are ever lost across crashes, partitions, zone cuts, shrinks, and degraded-survivor disk wipes (`RPO 0`). |
| `I2` | Phase 1–2 | **Archive completeness:** Every committed entry at or below `archived_hwm` is readable verbatim from object storage via `ArchiveReader`. |
| `I3` | Phase 1 | **Log prefix agreement:** Committed entries at any `(partition, position)` are bit-identical across all replicas and epochs. |
| `I4` | Phase 1 | **Single writer per epoch:** No two nodes ever commit different entries at the same `(epoch, position)`. |
| `I5` | Phase 1 | **Linearizable owner reads:** Every `OWNER` read observes a state at or after all writes acknowledged before the read started, and respects causal order across reads. |
| `I6` | Phase 1 | **Idempotency:** Retrying a write with the same `idempotency_key` applies at most once across group commits, crashes, failovers, flushes, and splits; a mismatched payload returns `IDEMPOTENCY_CONFLICT`. |
| `I7` | Phase 3 | **Split atomicity:** Partition splits neither lose, duplicate, nor misroute keys, even when crashing at any step before or after `Seal`. |
| `I8` | Phase 4 | **Feed completeness & order:** Change-feed consumers observe every committed mutation per key in log order across failovers and splits, with zero gaps and accurate delete before-images. |
| `I9` | Phase 2 | **Base-store fidelity:** Reading through memtable + SST manifests produces the exact same key/value/version state as replaying the logical log from position 1. |
| `I10` | Phase 2 | **Compaction & GC safety:** Compaction and garbage collection never drop a live key, an active snapshot/PITR reference, an SST referenced by a split child, or a tombstoned key still needed by an uncompacted level. |
| `I11` | Phase 5 | **Secondary index convergence:** Once active and quiescent, every global and local secondary index contains the exact set of entries matching the source keyspace. |
| `I12` | Phase 2 | **Backpressure & resource bounds:** Under sustained write overload, slow object storage, or slow compaction, memory and retained journal disk remain bounded by configured hard limits (`80%`) and writes receive `RetryAfter` rather than OOMing. |
| `I13` | Phase 1 | **JSON Patch fidelity:** Lazy UTF-8 JSON splicing matches a reference parsed-DOM JSON Patch evaluator on every mutation and error case. |
| `I14` | Phase 1 | **Delete before-images:** Every `Delete` log record carries the exact pre-delete UTF-8 JSON document; missing-key deletes emit no log record. |

### 3.3 Liveness, Query & Specialized Checkers

| ID | Phase | Property Verified |
|---|---|---|
| `L1` | Phase 1 | **Failover liveness:** After owner death or isolation heals (within fault bounds), the partition recovers an active owner and commits new writes within bounded virtual time. |
| `L2` | Phase 1 | **Regrow liveness:** Once a healthy second-zone node is available, a degraded RF-1 partition completes learner catch-up and promotes back to RF 2. |
| `S1` | Phase 3 | **Scan & skip-scan oracle:** Multi-partition scans and wildcard skip-scans return the exact same ordered result set as a full-scan reference oracle. |
| `S2` | Phase 5 | **CEL filter oracle:** Server-side CEL pushdown filters (including error handling and cross-type numeric comparisons) match the reference evaluator. |
| `O1` | Phase 2 | **Object-store log (`object`/`memory-object`) safety:** Parallel `oblog` puts commit strictly in contiguous `seq` prefix order; gaps never hide acknowledged writes; first-gap fencing stops deposed owners (`I1`–`I4`). |
| `O2` | Phase 2 | **Warm follower consistency:** `memory-object` warm followers apply committed entries in order without ever acknowledging writes or serving uncommitted data. |
| `T1` | Phase 2 | **TTL & expiry oracle:** Expired documents disappear immediately on read/scan/snapshot, `IfNotExists` treats them as absent, and the sweeper emits `EXPIRED` delete tombstones with accurate before-images (`I8`/`I14`). |
| `X1` | Phase 5 | **Online index build & verification:** Adding an index under concurrent writes (`building` → backfill → `active`) loses no mutations; verified index scans never return stale non-matching documents. |
| `R1` | Phase 5 | **Live tier-profile switch safety:** Upgrading (`object` → `full`) and downgrading (`full` → `object`) under concurrent writes/scans/feeds preserves `I1`–`I8`, monotonic versions, same `partition_id`, and rolls forward cleanly after a crash at `ProfileSeal`. |
| `H1` | Phase 2–6 | **HLC & clock-skew safety:** Even under `±60 s` single-node wall-clock jumps, committed HLC timestamps remain monotonic per partition and clamped within `500 ms` of healthy peers. |

---

## 4. Failure Artifacts & Replay

When any invariant fails on seed `S` in profile `P`, `strata-sim` writes a self-contained JSON failure artifact (`FailureArtifact`) containing:
- `seed`, `profile`, `git_sha`, `failed_invariant`, and concise diagnostic message.
- Compact fault timeline (timestamps, node crashes, partitions, store errors).
- Minimal event trace leading to the violation.

Replaying the failure locally is a single deterministic command:

```bash
cargo test -p strata-sim -- --nocapture replay_seed
STRATA_SIM_SEED=<seed> STRATA_SIM_PROFILE=<profile> cargo test -p strata-sim
```

---

## 5. Tiered CI Simulation Profiles

| Profile | Cadence | Target Workload & Faults |
|---|---|---|
| `smoke` | Pre-commit / PR | `32` seeds (`< 30 s`): mixed crashes, partitions, torn tails, `Indeterminate` CAS (`A1`–`A6`, `I1`–`I6`, `I13`–`I14`, `L1`–`L2`). |
| `zonecut` | PR / Nightly | Prolonged zone isolation, RF-2 → RF-1 shrink, degraded uploads, survivor disk wipes (`A6`), learner regrow (`L2`). |
| `osdown` | PR / Nightly | Multi-minute object-store outages verifying storm guard (`60 s` suppression), `NO_QUORUM` fast fail, and stalled-owner recovery. |
| `storage` *(Phase 2)* | PR / Nightly | Memtable flushes, SST compaction, journal trimming, `oblog` parallel puts, TTL expiry, and backpressure (`I2`, `I9`, `I10`, `I12`, `O1`, `O2`, `T1`). |
| `split` *(Phase 3)* | PR / Nightly | Concurrent reads/writes/scans/feeds with crashes injected `0–500 ms` around `Seal` (`I7`, `I8`, `S1`). |
| `profile_switch` *(Phase 5)* | PR / Nightly | Concurrent workloads during `object` ↔ `full` switches with crashes at `ProfileSeal` (`R1`, `X1`, `I11`, `S2`). |
| `skew` | Nightly | Aggressive wall-clock jumps (`±60 s`) and VM pauses (`5–20 s`) verifying clock-free liveness and bounded HLC (`H1`). |
| `nightly_fuzz` | Nightly | `1,000+` random seeds combining all fault families across randomized cluster topologies. |
