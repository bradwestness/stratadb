# StrataDB Replication, Coordination & Lifecycle Protocol

Authoritative state machines, quorum rules, recovery/takeover flows, tier-profile transitions, and internal peer RPCs (`strata.peer.v1.PeerReplication`).

## 1. Core Model & Generalized Quorums

Each partition is a single-writer replicated state machine coordinated through conditional writes (CAS) on its `head.json` record in object storage — Vertical Paxos style, with no Raft leader election and no central controller.

### 1.1 Quorum Table `(N, W, R)`

For a data configuration of size `N` (`1..=3` members in `replicas`):

| `N` (RF) | Write quorum `W` | Recovery read quorum `R` | Read-index confirmations (`N - R + 1`) | Notes |
|---|---|---|---|---|
| `1` (degraded / `object`) | `1` (local + object-store upload) | `1` (archive + fence) | `1` (owner liveness GET) | `RPO 0` via synchronous upload-before-acknowledge |
| `2` (default `full`) | `2` (both zones) | `1` (either survivor) | `2` (both replicas) | Millisecond writes; `2 s` shrink to RF 1 on peer loss |
| `3` (optional 3-zone) | `2` (any 2 of 3) | `2` (any 2 of 3) | `2` (any 2 of 3) | Survives 1 member loss without shrinking |

Every read quorum intersects every write quorum (`W + R > N`), and every read-index confirmation set intersects every recovery read quorum.

### 1.2 Configuration Rules

1. **Data configuration (`joint_replicas`):** Every head write that changes `replicas` — and **every** head write where `replicas.len() == 1` (including degraded RF 1, `object`, and `memory-object` profiles) — records the previous committed data configuration in `joint_replicas` (even when `joint_replicas == replicas`).
2. **Activation barrier:** While `joint_replicas` is non-null, the new epoch is **unactivated**. An unactivated epoch MUST NOT acknowledge client writes, advance published `archived_hwm`, or count pre-activation uploads as committed. Once the new owner completes recovery, replicates/uploads its epoch-start `Barrier` to a quorum, it performs a same-epoch CAS on `head.json` that sets `joint_replicas = null` and fills `owner_history[epoch].first_position = barrier_pos`. Only then is the epoch **activated**. (Exception: split children start pre-activated from their parent's committed `Seal`.)
3. **Carry-forward:** If a new owner takes over while the previous epoch is still unactivated, it carries `joint_replicas` forward unchanged so the set holding every previously committed entry is never forgotten.
4. **No-state rule:** A node without a valid durable `promised_epoch` record for a partition answers `UNKNOWN_PARTITION` and MUST NOT participate in quorums. A node may initialize fresh state ONLY if (a) its `(node_id, node_epoch)` appears in the head's `fresh_members`, or (b) it applies a committed parent `Seal` creating split children.
5. **One transition at a time:** Splits, replica-set changes (shrink/regrow), retention-class drains, and live tier-profile switches are mutually exclusive per partition.

---

## 2. Normal Write Path & Group Commit

### 2.1 Owner Pipeline (`full` profile, RF 2 / RF 3)

1. **Prefetch (concurrent):** For `Patch`, conditional `Put`/`Delete`, or `Batch`, the owner reads required base keys from memtable/SST keyed by `manifest_version` before entering the single-threaded sequencer.
2. **Sequence (single-threaded per partition):**
   - Re-checks `manifest_version` if a flush raced prefetch; repeats idempotency lookup inside the sequencer atomically with in-flight registration.
   - If `idempotency_key` matches an entry in the 5-minute idempotency window (or durable reserved key):
     - If `request_fingerprint` matches, wait for commit (and for upload if the retry requests `ARCHIVED`) and return the cached `WriteResult`.
     - If `request_fingerprint` differs, return `ALREADY_EXISTS` (`IDEMPOTENCY_CONFLICT`) after waiting for any pending write on those keys.
   - Evaluates optimistic concurrency (`if_version` / `if_not_exists`), CEL preconditions, and lazy UTF-8 JSON Patch splicing against the **pending view** (committed memtable overlaid with uncommitted sequenced writes).
   - Drops unconditional deletes of missing keys in a `Batch`; an all-dropped `Batch` writes no log entry.
   - Any non-sequenced error reply (`VersionConflict`, `ConditionFailed`, `PatchFailed`, `NOT_FOUND`, missing-key delete) MUST wait for the newest pending write touching its keys before replying so no client observes the effect of an uncommitted phantom write.
   - Assigns strictly monotonic `position = last_position + 1` and bounded HLC `hlc_us`, appends an `STLE` frame to the pending buffer, and updates the pending view.
   - Once sequenced, a write is **never cancelled** on client deadline/disconnect (cancelling would poison subsequent pending-view mutations and drop idempotency registration).
3. **Self-clocking group commit:** No fixed batch timer. One batch is in flight per `NodeJournal`; all partitions waiting when the previous `fdatasync` finishes flush together in a single `write` + `fdatasync`.
4. **Parallel replication:** Simultaneously streams the exact `STLE` frames over the bidirectional `AppendStream` to peer replicas (up to `4` uncommitted ticks pipelined per partition).
5. **Quorum commit:** The owner's local copy counts ONLY after its local `fdatasync` finishes. When `W` members of `replicas` (counting each peer's `matched_position = prev_position + entry_count`, never a replica's stale suffix) durably hold `position` — and `position >= barrier_position` (current-epoch commit rule) — the owner advances `commit_position`, applies entries to the shared memtable, and replies to `REPLICATED` callers.
6. **Optional `ARCHIVED` durability:** Callers requesting `Durability::Archived` wait (bounded at `10 s`) until the node's segment uploader durably uploads a trusted (activated-epoch) segment covering `position`.

### 2.2 Degraded RF-1 Commit Path (`full` profile, `replicas.len() == 1`)

When shrunk to RF 1, the lone survivor achieves `RPO 0` by tying commit directly to object storage through the **same unified per-retention-class segment uploader** used by `full` archiving and stateless `object` / `memory-object` profiles (§6):

1. Local `fdatasync` completes on the owner's `NodeJournal`.
2. Immediately hands the frame to the shared per-retention-class uploader (self-clocking, `max_in_flight = 1` by default; operators MAY isolate high-volume keyspaces into a dedicated retention class to prevent degraded head-of-line blocking) tagged with `upload_epoch = owner_epoch`.
3. Once the segment `PutMode::Create` lands AND the epoch is activated, `position` commits and both `REPLICATED` and `ARCHIVED` callers are acknowledged together.
4. If no upload succeeds for `2 s`, new writes fail fast with `UNAVAILABLE` (`NO_QUORUM`) rather than queueing unboundedly.

The full-profile rollout setting `network.require_degraded_archive` adds shared segment confirmation to the synchronous legacy A5 copy. The server releases the document-store lock before waiting for the verified segment. A two-second upload timeout makes the result ambiguous and pauses new degraded writes until the required position lands. Idempotent retries already covered by a segment can still complete.

The full-profile setting `network.shared_only_a5` enables the shared-only cutover after the first protected staged activation. After the cutover, a shared receipt covers the exact journal prefix before the owner advances the A5 watermark. The head keeps this cutover through quorum regrow. A replacement boot recovers a shared-only A5 prefix through protected seals, including when a crash interrupts regrow before its quorum barrier activates.

### 2.3 Linearizable Owner Reads & Eventual Reads

- **`Consistency::Owner` (linearizable):**
  1. Wait for any in-flight pending writes touching the key (or snapshot `commit_position` at lookup for `read_position`).
  2. Perform a read-index confirmation:
     - **RF 2 / RF 3:** Confirm current `epoch` with `N - R + 1` replicas via `ReadIndex` (or recent `BeatStatus::Ok` within the quorum check round).
     - **RF 1 / `object` / `memory-object`:** Confirm the node's own `node_epoch` in `cluster/nodes/{node_id}.json` via a **coalesced** node-wide read-index `GET` (all concurrent `Owner` reads arriving while one liveness `GET` is in flight share the next `GET` round rather than issuing one `GET` per request, bounding object-store GET cost and tail latency).
     - **Non-expiry ownership transfer invariant:** Because `node_epoch` checks fence expiry takeovers, every non-expiry ownership transfer (graceful handoff, rebalancer, `UnsafeRecover`) MUST either locally stop serving the partition *before* releasing `head.json` or bump `node_epoch`, guaranteeing a deposed node can never serve stale `Owner` reads.
  3. Read from memtable + SSTs at `read_position` and return `read_position` to the caller, including on a miss. The server groups waiting point reads before confirming the round's authority and captures their applied view under the owner lock. It resolves cold table lookups after releasing the lock. For full-profile RF 1, the round checks boot retirement and the existing authoritative head, archive fences, and A5 floor.
- **`Consistency::Eventual`:** Served by any replica or warm follower directly from its local memtable + SSTs without a read-index round trip (the primary sub-millisecond read path for `memory-object`). Full-profile replicas apply only their locally confirmed log prefix. Owners advertise their committed log point in peer heartbeats so idle writes become visible without another append. A follower can adopt a verified SST base through its local commit index, and Get reports the position of the view it captured, including on a miss. Before a follower confirms and applies any prefix, it returns a retryable unavailable status. Expired TTL documents are hidden using `max(applied_hlc, bounded_wall_clock)`.

---

## 3. Bounded HLC & Clock Safety

Every node maintains a Hybrid Logical Clock (`hlc_us`) bounded against external references so a single misconfigured wall clock cannot leap far ahead:

- **External reference (`peer_max_wall_us`):** Updated from peer `Heartbeat` wall clocks (`50 ms` cadence), object-store response timestamps (`Clock` / server `Date`), and peer liveness `renewed_at_ms`.
- **Drift bound (`500 ms`):** `hlc_us = max(prev_hlc + 1, min(local_wall_us, peer_max_wall_us + 500_000))`.
- If local wall clock diverges from `peer_max_wall_us` by more than `500 ms`, the node emits a clock-skew warning metric and clamps new timestamps to the bound.

---

## 4. Idempotency Window & Completeness

- **Window:** `5 min`, tracked separately from the document memtable so a `64 MiB` memtable flush before `5 min` never evicts active idempotency keys.
- **Durability:** Every sequenced write with an `idempotency_key` also persists its reserved key (`group_prefix || 0xFE 0x01 || idempotency_key`) into the partition state/SSTs. Replicas never trim journal segments younger than `5 min`.
- **Completeness (`complete_since_hlc`):** On restart, split, or fresh placement, the node tracks `complete_since_hlc` from local log rebuild (or parent handoff on split). While `now - complete_since_hlc < 5 min`, an idempotency miss in memory falls back to an SST lookup of the reserved key before sequencing.

---

## 5. Liveness, Fencing, Failover & Shrink/Regrow

### 5.1 Liveness & Storm Guard

- **Renewal:** Each node renews `gen-{g}/cluster/nodes/{node_id}.json` every `5 s` via CAS (`PutMode::Update`).
- **Discovery:** Each node lists `gen-{g}/cluster/nodes/` every `5 s` (1 `LIST` request returns every node's `VersionToken`).
- **Clock-free expiry (`15 s`):** A peer is considered expired when its `VersionToken` has not changed for `15 s` on the **observer's monotonic clock** since first observed. Wall clocks are never compared across nodes.
- **Takeover storm guard:** If a node's own object-store calls fail for `>= 5 s` and then recover, it sets `store_resumed_at = now` and suppresses automated expiry takeovers for `60 s` (so recovering nodes can renew liveness first). Orphaned heads whose owner explicitly restarted or had its `node_epoch` bumped bypass the storm guard.

### 5.2 Replica Loss → Auto-Shrink (RF 2 → Degraded RF 1)

1. If a peer replica fails to acknowledge an `Append` for `2 s` (`replica_ack_timeout`, well under the `15 s` takeover timeout so the healthy owner wins the race):
2. The owner freezes new commits in epoch `E`, uploads its committed prefix through `commit_position` to object storage, and performs a CAS head update to `epoch = E + 1`, `replicas = [owner]`, `rf = 1`, `degraded = true`, `joint_replicas = [owner, lost_peer]`, `standby = [lost_peer]`.
3. The owner persists `promised_epoch = E + 1`, writes a `Barrier(Shrink)` at `last_position + 1` (preserving the pending view across the shrink so in-flight client writes commit cleanly instead of failing), uploads it in a segment tagged `upload_epoch = E + 1`, and activates `E + 1` via same-epoch CAS (`joint_replicas = null`, `first_position = barrier_pos`).
4. At RF 3, a silent third member that does not stall `W = 2` commits is removed after `15 s` instead of `2 s`.

### 5.3 Owner Loss → Takeover

- **RF 2 expiry / isolation takeover:** A replica in the data configuration observing owner liveness expired (`15 s`) — or `15 s` without owner `Heartbeat` contact while its own liveness renewals succeed — staggers by `rank * 2 s + jitter`, bumps the dead owner's `node_epoch` (on expiry only, never on isolation), and races a head CAS to `epoch + 1`, shrinking directly to `replicas = [taker]`, `joint_replicas = old_data_config`, `standby = [old_owner]`.
- **RF 3 takeover:** Staggered candidate probes `R = 2` members of the data configuration, fetches the highest log above its own `commit_position`, writes `Barrier(EpochStart)`, replicates to `W = 2`, and activates.
- **RF 1 / Degraded survivor-loss archive takeover (`A6`):**
  1. Any node can scan for archive-backed partitions, including while the owner's heartbeat is live. It checks IDs in the liveness `degraded_owned` and `oblog_owned` lists first, then MUST reconcile against a shallow listing of immediate child prefixes under `gen-{g}/partitions/`. Both lists can omit later ownership changes even when untruncated, and a live heartbeat can belong to a different incarnation than the one stamped on the head. Candidate priority: restarted owner with intact state (no stagger, no fence) → `standby` members → rendezvous hash rank of live capable nodes.
  2. Candidate bumps the dead owner's `node_epoch` in its liveness record (if not already bumped/restarted).
  3. For every incarnation in `owner_history` from the configuration's activating epoch onward, places a create-only `STFN` fence object at the next unallocated sequence number (or first gap when `max_in_flight > 1`) in the partition's `retention_class`.
  4. Reads trusted (activated-epoch) frames from archived segments through the fence, takes over `head.json` at `epoch + 1` (`replicas = [taker]`, `joint_replicas = [old_owner]`), appends `Barrier(EpochStart)`, uploads it, and activates. Zero acknowledged writes are lost (`RPO 0`).

  Discovery inspects at most 64 head records per batch and uses each head's current owner, state, and profile to select candidates. It processes each shallow listing page before fetching the next and retains the continuation for retry after a listing error or cancellation. A batch with eligible heads refreshes the heartbeat once after reading them. Under the observer's monotonic expiry rules, a live heartbeat suppresses a stamped candidate only if its incarnation matches the head. For a legacy head with no incarnation stamp, any live heartbeat for the owner suppresses the candidate. A heartbeat missing at either the metadata or body read is treated as absent. Missing heads are skipped. Other head-read failures are reported with their partition IDs for targeted retry, and the cursor advances past them alongside successful reads. Cancelling an in-progress batch leaves its heads available to retry. Fenced takeover checks ownership and applies the same incarnation rule to the authoritative archive-backed head before and after staggering.

  The opt-in sealed restore path takes a caller-selected plan covering the journal after a verified local point. It claims the successor head with a durable sealed recovery requirement, verifies every selected stream through its physical fence, and checks the reconstructed prefix against recorded A5 floors and legacy uploads. It persists the restored journal and uploads the successor barrier through the synchronous A5 path before activating against the verified head token. An expired claimant can be superseded by another sealed recovery attempt. A newer boot resuming an ordinary unactivated claim advances the epoch and carries its recovery floor forward. For a degraded full-profile claim eligible for protected recovery, the successor CAS records that its predecessor never activated.

  Protected takeover can also prepare the required streams within the takeover attempt. It rechecks the pinned head and owner liveness after preference staggering, then verifies the candidate's durable local epoch promise before selecting and fencing streams. It checkpoints the verified local anchor before sealing streams and rechecks the journal digest and durable witness floor after fencing old appends. A retryable fence response leaves the partition claim untouched. On retry, including after a crash before the claim CAS, protected takeover checks the checkpoint against the durable journal and the newly pinned activation history before rebuilding its replay plan.

### 5.4 Stalled Owner & Ambiguous Conditional Writes

- **Watchdog (`15 s`):** An owner that cannot confirm quorum (RF 2/3) or cannot reach object storage (RF 1) stops serving new reads/writes after `15 s`. At RF 3, it attempts abdication to the next preference-order replica with state. At RF 2 / RF 1, it retains ownership and retries re-recovery at `epoch + 1` on the first object-store success and every `30 s`.
- **Ambiguous CAS (`Indeterminate` / `Precondition`):** Whenever a conditional write returns `Indeterminate` (timeout) or `Precondition`/`AlreadyExists`, the writer re-reads the object and compares its contents with the intended write. An exact match is treated as **success** so an applied-but-timed-out write never self-fences its writer.

### 5.5 Healing → Learner & Promotion Regrow (RF 1 → RF 2)

1. Candidate selection: last-removed `standby` once live → healthy node in a missing zone → relaxed same-zone placement after `60 s` if a zone remains down.
2. **Phase 1 (Learner):** Owner adds the candidate to `fresh_members` (stamped with its current `node_epoch`) in a same-epoch head CAS. The learner initializes at base `min(archived_hwm, applied_position)` (or reuses its local log if its tail matches the base) and streams catch-up from archive + owner. Learners count toward **nothing** (`W` unchanged), avoiding write stalls during catch-up.
3. **Phase 2 (Promotion & flap hysteresis):** Once the learner stays within `4 MiB` of the owner for the promotion stability window (`10 s` default; exponentially backed off to `30 s` → `60 s` cap if the partition shrank repeatedly within the last `5 min` so transient cross-AZ jitter cannot thrash epochs), the owner writes a new head at `epoch + 1` with `replicas = [owner, learner]`, `rf = 2`, `degraded = false`, `joint_replicas = [owner]`, clears `fresh_members`, replicates a `Barrier`, and activates (`joint_replicas = null`). Normal millisecond commits resume.

---

## 6. Stateless Object-Store Log (`object` & `memory-object` Profiles)

Stateless profiles reuse the **exact same unified per-retention-class segment uploader**, `STSG` / `STFN` formats, and `gen-{g}/segments/{class}/{node_id}/{node_epoch}/{seq:012}.stsg` path layout as `full` archiving — eliminating a separate commit pipeline while parameterizing flush cadence and concurrency:

1. **Commit path & cost-conscious flush tick:** Each node runs its shared per-retention-class segment uploader with a configurable flush tick (`100 ms` default economy-friendly tick, tunable from `25 ms` for low latency up to `1000 ms` for low-cost trickle workloads; **zero `PUT`s emitted when idle** for true `$0` scale-to-zero) and `max_in_flight` up to `4` concurrent `16 MiB` `PutMode::Create` uploads.
2. **Prefix commit rule:** Entries commit ONLY once the contiguous landed `seq` prefix covers their segment AND the partition epoch is activated (`joint_replicas == null`). Parallel puts hide object-store latency while contiguous prefix commits prevent a gap from hiding an acknowledged write.
3. **Takeover & fencing:** Every `object`/`memory-object` epoch activates before committing. On owner expiry, candidates (warm `followers` in head order, then capable nodes by rendezvous rank; using the archive discovery scan in §5.3) bump the dead owner's `node_epoch`, place a create-only `STFN` fence at the **first gap** in every retention class for each incarnation since activation, replay trusted frames, take over, and activate.
4. **Warm followers (`memory-object`):** `0..=2` followers (default `1`) automatically attach to peer-owned `memory-object` partitions via `PeerReplication::Follow` (advertising up to 64 followed partition IDs in `LivenessRecord.warm_following`), applying committed `STLE` frames into their local LRU-bounded overlay + cold SST base for sub-millisecond same-zone `EVENTUAL` reads and prioritized takeover ordering without participating in write quorums.
5. **Decentralized Auto-Split, Rebalancing & Zero-Fence Cooperative Handoff:**
   - **Auto-split (`AutoSplitTrigger`):** Partition owners monitor both storage/memtable size and sustained write throughput (`AutoSplitTrigger::WriteQps`, default `2,000` writes/s sustained for `30 s`). When triggered, stateless owners perform a metadata-only zero-copy split (`execute_stateless_split`) and assign the right child directly to the least-loaded live peer hosting the same profile.
   - **Profile-segregated rebalancing:** Background `elasticity_runtime` balances partition counts across live pods of matching capability (`plan_rebalance_with_replica_constraint`), pausing automatically whenever `UpgradeGate.paused == true`.
   - **Zero-fence cooperative handoff (`folded_handoff_epoch`):** During rebalancing or `DrainNode` scale-in, a stateless owner folds its dirty overlay to SST (`fold_to_sst`), advances `head.json` via CAS (`PartitionHead::next_stateless_handoff`) stamping `folded_handoff_epoch = old_epoch`, updates catalog routing via CAS, and hands off in `~50 ms` without placing `STFN` archive fences on its still-live shared canonical archive stream. On scale-to-zero (`0` surviving peers), `DrainNode` folds all dirty overlays cleanly and flushes competing-consumer checkpoints before exit; `DrainNode(drain=false)` re-activates assigned partitions in the same incarnation without self-fencing.

---

## 6.5 Brokerless Competing-Consumer Dispatcher (`StrataFeed::Consume`)

To let consumer fleets scale beyond physical partition counts (including KEDA `0 -> N -> 0`) without an external broker, each partition owner runs an on-demand, deterministic `CompetingDispatcher` per active `(partition_id, consumer_group)`:

1. **Dispatch Modes:**
   - `KEY_STICKY` (default): At most one record per encoded document key is in flight at any time across all workers. Distinct keys on the same partition dispatch concurrently across `N` workers (`N >> P`), preserving strict per-key ordering while unlocking horizontal parallelism.
   - `UNORDERED`: Maximum concurrency up to `max_in_flight` even for repeated writes to a single hot key (for idempotent/commutative handlers).
2. **Bounded Out-of-Order Ack-Bitmap Durability:**
   - `AckTracker` tracks completed `(position, op_index)` entries above `contiguous_watermark` in a bounded bitmap (`max_window = 4,096` entries; backpressure pauses further dispatch if the head entry stalls unacked past the window).
   - State (`contiguous_watermark`, acked offsets, delivery attempt counts, and `sealed_children` progress) persists to object storage at `gen-{g}/consumers/{ns}/{ks}/dispatch/{consumer}/{pid}.json` via strict CAS on periodic flush (`1 s` or `64` acks) and synchronously on `DrainNode` / graceful shutdown.
   - On owner crash or handoff, the new owner reloads the persisted bitmap (at-least-once delivery for un-flushed in-flight items; completed items beyond the watermark are skipped).
3. **Visibility Timeouts, Graceful Scale-In & Poison DLQ:**
   - Each leased record carries a monotonic `visibility_timeout_ms` (default `30 s`, extendable via `ExtendLease`). On worker crash or timeout expiry, the record re-enters the dispatch queue with `attempts + 1`.
   - On graceful `Drain` (or `preStop` scale-in), all leases held by the exiting worker are released immediately and their delivery attempt counts are **refunded** so scale-in never causes false poison dead-lettering.
   - Records reaching `max_delivery_attempts` (default `5`) or explicit `Nack(requeue = false)` transition to `PendingDeadLetter`; the server durably writes `PoisonChange` to `{ks}.deadletter.{consumer}` before calling `confirm_dead_lettered` to advance the bitmap.
4. **KEDA Metrics (Scale-From-Zero Safe):**
   - Partition owners expose `strata_consumer_lag_entries{namespace,keyspace,consumer_group,partition_id}`, `strata_consumer_in_flight{...}`, and `strata_consumer_dlq_total{...}` on `/metrics` and OTLP. Lag is computed dynamically against the partition's live `commit_position` even when `0` workers are connected, enabling direct KEDA `0 -> N` scale-up.

---

## 7. Partition Splits (Metadata-Only, Zero Data Copy)

1. **Pre-flush & intent:** Owner flushes active memtable to an SST (`applied_position = F`), picks a transaction-group boundary `split_key`, and records advisory `split_in_progress` in `head.json`.
2. **Pause & Seal:** Owner pauses writes (queueing new writes up to `1 s` before returning `UNAVAILABLE(SPLIT_IN_PROGRESS)`), flushes the small remainder SST, and commits a `Seal(split_key, left_id, right_id, child_epoch = E + 1)` at position `N`.
3. **Child creation (idempotent roll-forward):**
   - Write version-1 manifests for `left_id` and `right_id` referencing the parent's existing SSTs (zero data copy). These manifests satisfy the parent's fold requirement so its log and memtables can be released.
   - Replicas create local state for both children on applying the committed `Seal` (no `fresh_members` needed).
   - Write child heads (`epoch = E + 1`, pre-activated, inheriting parent's `replicas`), mark parent `state = "split"` with `split_result`, and publish routing version `v + 1` (replacing parent range with `[min, split_key)` and `[split_key, max)`).
   - Each child's owner commits `Barrier(SplitChildStart, lineage_seal_position = N)` at position `N + 1` and resumes writes.
4. **Crash recovery:** A crash before `Seal` commits aborts the split cleanly. A crash at any point *after* `Seal` commits rolls forward idempotently on takeover (`I7`).
5. **Lineage-aware GC & compaction (`I10`):** Because split children (and grandchildren across repeated splits) reference parent SSTs via `source_partition_id`, SST garbage collection MUST execute as a **cluster-wide manifest reachability mark-and-sweep** (tracing every active partition manifest, active `Snapshot` cursor, and PITR checkpoint) — never independent per-partition SST deletion. Child compaction SHOULD prioritize rewriting inherited parent SSTs once fan-out exceeds 2 children to bound read and space amplification.

---

## 8. Retention-Class Drain & Live Tier-Profile Changes

### 8.1 Retention-Class Change

When `AlterKeyspace` changes `retention_class`, each partition owner drains pending uploads in the old class, then updates `head.retention_class` via same-epoch CAS (allowed on any activated 2/3-member epoch in `full`, or any activated epoch in `object`/`memory-object`).

### 8.2 Live Tier-Profile Change (`object` ↔ `memory-object` ↔ `full`)

- **`object` ↔ `memory-object`:** Same-epoch head update adjusting `tier_profile` and `followers` — zero pause, no seal.
- **To or from `full` (deferred operational seam, Phase 6; in-place seal-and-continue, same `partition_id`):**
  1. Concurrency limited to `1` active profile change per node; blocked changes retry every `30 s` (alert after `10 min`).
  2. If upgrading from a stateless node without a log device, first hand the partition off to a node advertising `full`.
  3. Record advisory `profile_change` on the head and list the partition in both old and target liveness lists (`degraded_owned` / `oblog_owned`) until activation.
  4. Pause writes (queue up to `1 s`, then `UNAVAILABLE(PROFILE_CHANGE)`), commit `ProfileSeal(from, to)` at position `N`, archive trusted frames and fold SST through the old log's last position `M` (normally `N`).
  5. Write switch head at `switch_epoch` with `tier_profile = to`, `joint_replicas = [owner]`, `replicas = [owner]`, recording the switch in `profile_history`.
  6. Start the new log at base `(M, epoch_M)`, append `Barrier(ProfileSwitchStart, lineage_seal_position = N)` at `M + 1`, and activate. If upgrading to `full`, ordinary regrow then grows RF 1 → `target_rf`.
  7. Keeps the same `partition_id`, monotonic versions, cursors, and routing table (no lineage event). Crash after `ProfileSeal` rolls forward (to target if capable, else back to source).

---

## 9. Internal Peer RPC Contract (`strata.peer.v1.PeerReplication`)

Internal node-to-node HTTP/2 gRPC service (`proto/strata/peer/v1/peer.proto`), max frame `16 MiB`:

| RPC | Kind | Semantics |
|---|---|---|
| `Append` / `AppendStream` | Unary / Bi-di stream | Streams raw `STLE` frames (`prev_epoch`, `prev_position`, `commit_position`, `entries`). Higher `epoch` acts as an implicit promise (`A1`). Replica returns `matched_position` or `FENCED` / `LOG_MISMATCH` / `UNKNOWN_PARTITION`. |
| `Probe` | Unary | Used during recovery to promise `epoch` durably and return the replica's `(promised_epoch, last_epoch, last_position, commit_epoch, commit_position)`. |
| `FetchLog` | Server stream | Fetches raw `STLE` frames starting after `after_position` (`FETCH_MODE_COMMITTED = 0` default for safe reads/learners; `FETCH_MODE_ALL` for recovery). |
| `ReadIndex` | Unary | Confirms `epoch` against replica `promised_epoch` for linearizable owner reads (`I5`). |
| `Heartbeat` | Unary | Bidirectional `50 ms` liveness & clock-offset probe carrying sender `wall_clock_us` and per-partition `(epoch, commit_position)` summaries. `BeatStatus::Ok` at owner epoch counts toward quorum liveness; unpromised higher epochs return `NOT_PROMISED`. |
| `HeadChanged` | Unary | Advisory hint (`TAKEOVER`, `HANDOFF`, `SPLIT`, `PROFILE`) prompting the receiver to re-read `head.json` immediately instead of waiting for the `30 s` refresh timer. |
| `Follow` | Server stream | Streams committed `STLE` frames to warm `memory-object` followers (`warm_follower_runtime`). |

Internal peer enums fail closed at zero (`PEER_RESULT_UNSPECIFIED = 0`, `HEAD_CHANGE_REASON_UNSPECIFIED = 0`, `FETCH_MODE_COMMITTED = 0`).

---

## 10. Protocol Timers & Backpressure Thresholds

| Parameter | Default |
|---|---|
| Liveness renewal / discovery LIST | `5 s` / `5 s` |
| Liveness expiry (monotonic, clock-free) | `15 s` |
| Storm guard failure trigger / suppression window | `5 s` / `60 s` |
| Peer heartbeat interval / RF 3 isolation "in contact" | `50 ms` / `1 s` |
| Replica-ack timeout (RF 2 shrink / RF 3 removal) | `2 s` / `15 s` |
| Owner quorum watchdog / head periodic refresh | `15 s` / `30 s` |
| Regrow learner promotion threshold | within `4 MiB` for `10 s` (flap backoff `30 s` → `60 s`) |
| Regrow relaxed same-zone fallback wait | `60 s` |
| Memtable flush (fold) / idempotency window | `5 min` or `64 MiB` / `5 min` |
| Stateless segment flush tick / max puts in flight | `100 ms` default (tunable `25 ms`–`1000 ms`, idle-silent) / `1..=4` (`16 MiB` each) |
| Split / handoff / profile-change write queue | `1 s`, then `UNAVAILABLE` |
| Named lease TTL / renewal | `30 s` / `10 s` |
| Consumer registry update cadence | at most every `60 s` |
| Backpressure: upload lag | `2 s` soft / `10 s` hard |
| Backpressure: fold lag | flush age + `60 s` soft / + `10 min` hard |
| Backpressure: replica lag | `1 s` soft / `10 s` hard |
| Stateless auto-split sustained write QPS / duration | `2,000` writes/s / `30 s` |
| Competing-consumer visibility timeout / ack bitmap window | `30 s` / `4,096` entries |
| Competing-consumer checkpoint flush cadence | `1 s` or `64` acks (plus sync on `DrainNode`) |
| Backpressure: memtable memory & unuploaded local disk | `50%` soft / `80%` hard |
