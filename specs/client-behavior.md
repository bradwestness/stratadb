# StrataDB Client & SDK Behavior Specification

Language-neutral behavioral specification for all StrataDB client SDKs (Rust `strata-client`, TypeScript, Go, Python, C#/.NET, Java/Kotlin). Every SDK is verified against this contract by the cross-language conformance suite ([conformance.md](conformance.md)).

## 1. Connections, Routing & Discovery

- **Seed endpoints & initial routing warmup:** Configured with a primary `endpoint` plus optional `additional_endpoints`. On startup (`validate_on_start = true`, the default), clients fetch initial topology via `StrataAdmin.GetRouting` and cache sorted routing tables per keyspace along with node addresses and zones (`owner_zone`, `replica_zones`).
- **Point request routing:** Clients prepend `be_u32(keyspace_id)` to the encoded user key and binary-search the sorted cached routing table for the owning partition and node.
  - `OWNER` reads and all writes (`Put`, `Patch`, `Delete`, `Batch`, `DeleteRange`) go to the partition `owner`.
  - `EVENTUAL` reads prefer a replica or warm follower in the client's configured `zone`, falling back to a same-zone owner, any other replica/follower, then the owner (falling back to the owner automatically on `Moved`/`NotOwner` bounces).
- **Redirects & cache refresh:**
  - On `Moved`: update the routing cache (using `GetRouting(min_version = detail.routing_version)` if needed) and retry immediately.
  - On `NotOwner`: redirect to the hinted owner/replica immediately.
  - At most **3 immediate redirects** per operation; further redirects follow standard backoff so routing loops never spin.
  - After **2 consecutive transport/`UNAVAILABLE` failures** to the same node, refresh routing in the background.
- **Startup keyspace validation:** Enabled by default (`validate_on_start = true`). On client startup (e.g., DI hosted service in .NET, `__aenter__` in Python, `connect()` in Rust/Go/TS), validates all pre-registered keyspaces via `GetKeyspace` (checking existence, known level types, and field-naming compatibility), failing startup on final errors so misconfigured services never pass readiness probes. Setting `validate_on_start = false` defers validation to first use.
- **Namespace prefixing:** Configuring a default `namespace` prefixes bare keyspace names automatically (e.g. `"products"` → `"storefront/products"`).

---

## 2. Retries, Deadlines & Idempotency

| Parameter | Default | Notes |
|---|---|---|
| `operation_timeout` | `30 s` | Covers a `15–20 s` failover end to end |
| `attempt_timeout` | `5 s` | Per-RPC deadline |
| `max_attempts` | `50` | Hard cap across retries and redirects |
| `write_retry_window` | `4 min` | Stays safely inside the server's `5 min` idempotency window |
| Backoff | Full jitter `50 ms` → `2 s` | Server `retry_after_ms` hints scaled by `uniform(1.0, 1.2)` (never earlier than requested) |

- **Automatic idempotency keys:** For every `Put`, `Patch`, `Delete`, and `Batch`, if the caller did not supply an `idempotency_key`, the SDK generates a **UUIDv7** once before the first attempt and reuses it across all retries. Caller-supplied keys are sent verbatim with no hidden prefixes.
- **Non-idempotent `DeleteRange` safety:** Because `DeleteRange` carries no `idempotency_key`, SDKs retry pre-execution rejections (`Moved`, `NotOwner`, `Unauthenticated`, `RetryAfter`/`SplitInProgress`) but fail closed immediately with `Timeout { outcome_unknown = true }` on ambiguous transport/timeout errors so a range delete is never silently executed twice.
- **Ambiguous write timeout (`outcome_unknown`):** If a write hits `operation_timeout`, `write_retry_window`, or `max_attempts` after at least one attempt was transmitted on the wire, the SDK raises `Timeout` with `outcome_unknown = true` so callers can distinguish "definitely not applied" from "may have committed".
- **Token refresh (OIDC/JWT):** SDKs cache bearer tokens per client, proactively refresh `5 min` before expiry, perform **1 refresh + retry** on `UNAUTHENTICATED`, and transparently reopen `Subscribe` streams when a token expires.

---

## 3. Keys, Types, Serialization & Field Naming

- **Key encoding parity:** Every SDK encodes keys identically to `strata-keys` ([formats.md](formats.md#2-order-preserving-key-encoding-strata-keys)).
  - **`uuid` levels:** Always encoded in RFC 9562 big-endian byte order (e.g., C# `Guid.TryWriteBytes(bigEndian: true)` — never mixed-endian `ToByteArray()`; Python `uuid.UUID.bytes`; Rust `Uuid::as_bytes()`). UUIDv7 keys sort chronologically across all languages.
  - **Timestamps in `int64` levels:** Timezone-aware instants (`DateTimeOffset`, aware `datetime`, `chrono::DateTime<Utc>`) convert to UTC Unix microseconds (`i64`). Naive datetimes MUST be rejected client-side.
  - **No lossy implicit conversions:** Reject `u64` > `i64::MAX` on `int64` levels, decimals, or enums unless explicitly converted by the caller.
  - **`KeyPattern.Parse("...")`:** Parses colon-separated string patterns (`*` wildcard, `\:` escaped colon, `0x...` hex bytes, canonical lowercase UUID strings, null not expressible) lazily and resolves element types against the keyspace schema on first use.
- **Field naming policies:** Keyspaces declare `camelCase`, `snake_case`, `PascalCase`, or `exact`. SDK serializers map language-idiomatic struct/class property names to the keyspace's policy and translate typed `Patch` member expressions accordingly.
- **Documents as UTF-8 bytes end to end:** SDKs serialize directly to pooled UTF-8 byte buffers and deserialize directly from protobuf byte slices without intermediate UTF-16/UTF-8 string copies.
- **Numeric rules:** Readers accept scientific-notation decimals (e.g. Python `Decimal`); integers outside signed 64-bit (`i64`) are non-portable across languages.
- **Unset enums:** Public SDK enums omit `Unspecified`. Unset options transmit `0` (`*_UNSPECIFIED`) so the server applies its configured default.

---

## 4. Reads, Scans, `GetMany`, Indexes & `QueryMetrics`

- **`Scan` fan-out:** Prunes partitions whose `[min_key, max_key)` cannot match the `KeyPattern`, then streams `Scan` per overlapping partition in key order (preserving global key order across partitions).
  - If a partition splits mid-scan (`Moved`), refresh routing and resume seamlessly from `resume_after = last_key` on the covering children without duplicating or skipping keys.
  - If any batch reports `filter_errors > 0`, log **one warning per scan** naming the keyspace, filter expression, and total error count, and increment `strata.client.scan.filter_errors`.
- **`GetMany`:** Groups input keys by partition, executes up to **16 partition `GetMany` streams in flight**, reassembles results in the **caller's exact input order** (with `null`/`None` for missing keys and duplicated inputs preserved), and fails all-or-nothing on any final error.
- **Index scans (`Index(name).Scan(...)`):**
  1. Checks `IndexStatus` and `IndexScope` from `DescribeKeyspace` (cached `10 s`). Fails closed with `IndexNotQueryable` if state is `Missing`, `Dropping`, `Unknown`/`UNSPECIFIED`, or `Building` (unless `allow_partial = true`; `Unknown` is refused even with `allow_partial = true`).
  2. For `Local` indexes, scans `ks` across overlapping partitions with `index_hint = name`. For `Global` indexes, paginates across all partitions of `{ks}.index.{name}` (skipping internal checkpoint keys and `dead: true` markers), fetches source documents via `GetMany` carrying any user CEL `filter`, and when `verify = true` (default) drops stale entries whose `(epoch, position)` disagrees with `(sourceEpoch, sourcePosition)` (or legacy `sourceVersion`).
- **Client-side field encryption (`FieldEncryptor`):** All SDKs interoperate using one canonical AES-256-GCM `$strata_enc` JSON envelope (`{"$strata_enc": {"alg": "AES-256-GCM", "key_id": "...", "nonce_hex": "<24 hex>", "ciphertext_hex": "<ciphertext||16B tag>"}}`) authenticated with caller-supplied AAD.
- **Opt-in `QueryMetrics` & client-side advice:** When `populate_metrics = true`, SDKs sum the final-batch `QueryMetrics` across all visited partitions (marking `partial = true` on early limit/cancel/error) and compute non-mutating `QueryRecommendation` items locally:
  - Split top-level `&&` filter clauses to rank equality fields by measured selectivity (at most one range field last).
  - Suggest `KeyPattern` rewrites for `key[i]` filter conditions.
  - Emit `PotentialIndex` with a ready-to-paste schema snippet when `waste_ratio > 20` and estimated read reduction `>= 10x`.
  - Report `UtilizedIndex` or `Consistency` (`EVENTUAL`) suggestions when applicable.

---

## 5. Change Feed Cursors, Lineage & `Snapshot` Handoff

- **Client-side full stream:** Full keyspace consumption is always client-side (`Subscribe` per partition, up to `16` concurrent streams per single-instance iterator, or spread across instances by the processor).
- **Portable cursor token:** `"v1." + base64url_no_pad(CursorSet_protobuf_bytes)` holding `(partition_id, last_position)` pairs plus optional `handoff` segments. Identical and portable across all SDK languages.
- **Start modes:**
  - `Now`: `Subscribe(start = NOW)` on current routing partitions; first batch fixes starting positions.
  - `Beginning`: `GetRouting(version = 1)` → `Subscribe(after_position = 0)` on initial partitions, following lineage forward through every split. Fails with `PositionExpired` if history has aged out (never silently skips).
  - `FromCursor(token)`: `Subscribe(after_position)` per pair in the token.
- **Transparent split lineage (`I8`):** Upon receiving `LineageEvent(seal_position, children)` — strictly after delivering all parent records through `seal_position` — the SDK removes the parent from the cursor, adds each child at `seal_position`, and opens child streams. Application handlers never see partitions or seals.
- **Position expiry (`OnPositionExpired`):**
  - Default `Stop`: stops the feed and surfaces `PositionExpired` so the caller can rebuild from `Snapshot`.
  - Opt-in `RestartFromEarliest` / `RestartFromNow`: resumes that partition (or its current descendant partitions if split and expired), logs a warning, increments `strata.client.feed.position_expired_restarts`, and records `{from, to, policy, at}` in the lease's `gaps` list (newest `10` kept).
- **Dropped keyspace:** `KEYSPACE_DROPPED` stops the feed without retry and surfaces `KeyspaceDropped(purge_after)`; if the keyspace is undropped before purge, resuming from the cursor continues with zero gap.
- **Gap-free `Snapshot → Subscribe` handoff:**
  1. Stream `Snapshot` per overlapping partition, recording `(key_range, snapshot_position)` segments (multiple segments only if a partition stream resumed after a disconnect or split).
  2. Build a `CursorSet` with the minimum `snapshot_position` per partition and attach multi-segment `handoff` ranges.
  3. On `Subscribe`, while `position <= max(segment.snapshot_position)`, suppress records whose `position <= segment.snapshot_position` for that key's segment; once past the max, drop the segment table and flow unfiltered.

---

## 6. Scale-Out Change-Feed Processor & Poison Handling

Every named consumer in high-level SDKs is a **consumer group** whose checkpoints live inside StrataDB itself so applications never manage cursor storage manually.

### 6.1 Lease Keyspace (`{keyspace}.leases.{consumer}`)

Created automatically by `EnsureConsumer` (requiring only namespace `read`):

```text
key: (kind: string, id: string), group_depth = 1, feed_images = NEW, field_naming = camelCase
```

| Key | Purpose |
|---|---|
| `("init", "init")` | Created once (`if_version = 0`) by first instance to seed initial partition leases. |
| `("instance", <instance_id>)` | Heartbeat rewritten every `10 s` (`{host}-{pid}-{4 hex}` by default). |
| `("lease", <16-hex-pid>)` | `{partitionId, owner, position, parent, delivery: {position, attempts}?, gaps: [...]}`. |
| `("control", <command>)` | Admin signals (e.g. `("control", "replay")`), acted on once per version. |

- **Clock-free liveness:** A lease or instance record expires when its `version` has not changed for **`30 s`** on the observer's monotonic clock.
- **Renew & balance:** Renew held leases every `10 s` via `Put(if_version = observed)`. Every `10 s`, compute `live` instances and `target = ceil(leases / live)`; an instance below `floor(leases / live)` steals at most **1 lease per interval** (lowest partition ID first) from an instance above `target`.
- **Lineage update:** On `LineageEvent`, execute **one atomic `Batch`** in the `"lease"` group deleting the parent lease (`if_version`) and creating each child lease (`if_version = 0`, `position = seal_position`, `owner = self`).
- **Graceful stop:** Checkpoint, set `owner = null` on held leases for immediate takeover, and delete the instance record.
- **Recreated groups:** If `EnsureConsumer` returns `recreated = true` (after idle TTL cleanup), log a warning and increment `strata.client.feed.group_recreated`.

### 6.2 Poison Handling & Dead-Letter Keyspace

A poison record MUST never stall a partition or crash a processor:

| Poison Reason | Default Attempts Before Poison |
|---|---|
| `Deserialization` | `1` (deterministic; split out before handler sees batch) |
| `UnknownOperation` | `1` (deterministic) |
| `Handler` | `5` (configurable via `max_attempts`) |

- **Single-record isolation:** If a handler fails on a batch, the SDK retries that partition's batch **one record at a time** (persisting `delivery: {position, attempts}` in the lease before each attempt so process crashes still reach `max_attempts`), checkpointing each succeeding record until the poison record is isolated.
- **Policies:**
  - `DeadLetter` (default): writes `PoisonChange` to `{keyspace}.deadletter.{consumer}` (keyed by `(source_key_bytes, version, op_index)`, idempotency key `dl:{pid_hex}:{position}:{op_index}`), embedding `old` and `new` verbatim JSON bytes, then checkpoints past it.
  - `Handler`: invokes user poison callback; checkpoints on success, retries with backoff on failure.
  - `Stop`: checkpoints up to the preceding record, stops processor, and faults completion with `PoisonStop`.
- **Replay:** `replay_dead_letters` scans `{keyspace}.deadletter.{consumer}` in key order, invokes the handler per record, deletes on success (`if_version`), or increments `attempts` on failure.

### 6.3 Brokerless Competing Consumer (`CompetingFeedConsumer`)

When application throughput requires more concurrent workers than physical partitions (e.g. KEDA autoscaling `0 -> 50 -> 0` workers over a 1-partition keyspace), SDKs expose `CompetingFeedConsumer` backed by `StrataFeed::Consume` (gRPC bidi stream in Rust; HTTP-JSON `ConsumePull`/`ConsumeAck`/`ConsumeNack`/`ConsumeExtendLease`/`ConsumeRelease` in TypeScript, Python, Go, .NET, JVM, and Terrane):

- **Default mode (`KEY_STICKY`):** Guarantees strict per-key ordering while fanning out distinct keys across any number of workers with zero partition-lease contention or rebalancing storms.
- **Unordered mode (`UNORDERED`):** Removes per-key serialization for maximum throughput on hot keys when handlers are idempotent.
- **Lifecycle:** Discovers all partitions of `ks`, opens credit-controlled streams, reconnects transparently on `NotOwner`/`Moved`/JWT expiry, follows `PartitionSealed` child partitions automatically, and exposes `drain()` so Kubernetes `SIGTERM`/`preStop` releases in-flight leases with attempt refund before pod exit.

---

## 7. Canonical SDK Error Taxonomy

gRPC and protobuf types MUST NEVER leak out of any SDK. Every SDK exposes these language-neutral error kinds:

| Kind | Trigger |
|---|---|
| `VersionConflict` | `ABORTED` + `VERSION_CONFLICT` (`key`, `expected`, `actual`, `exists`, `op_index`) |
| `ConditionFailed` | `ABORTED` + `CONDITION_FAILED` |
| `IdempotencyConflict` | `ALREADY_EXISTS` + `IDEMPOTENCY_CONFLICT` |
| `PatchFailed` | `FAILED_PRECONDITION` + `PATCH_FAILED` (`op_index`, `path`, `reason`) |
| `DocumentNotFound` | `NOT_FOUND` + `DOCUMENT_NOT_FOUND` |
| `KeyspaceNotFound` | `NOT_FOUND` + `KEYSPACE_NOT_FOUND` |
| `KeyspaceDropped` | `NOT_FOUND` + `KEYSPACE_DROPPED` (`purge_after`; subtype of `KeyspaceNotFound`) |
| `IndexNotQueryable` | SDK pre-check (`index`, `state`: `Building`/`Dropping`/`Missing`/`Unknown`) |
| `LimitExceeded` | `LIMIT_EXCEEDED` detail or SDK client-side pre-check |
| `InvalidRequest` | `INVALID_ARGUMENT` or client-side validation |
| `PositionExpired` | `OUT_OF_RANGE` + `POSITION_EXPIRED` (`cursor`, `earliest_available`) |
| `Deserialization` | Typed read or `Throw` scan decode failure (`key`, `raw`, inner error) |
| `PoisonStop` | `Stop` poison policy triggered (`poison`) |
| `Timeout` | Deadline/attempt cap exhausted (`outcome_unknown`, last error) |
| `Unauthenticated` / `PermissionDenied` | Auth failure (`namespace`, `required_level`) |
| `Internal` | `INTERNAL`, `UNKNOWN`, `DATA_LOSS` |
