# StrataDB gRPC & Protobuf Contract (`strata.v1`)

Authoritative client-facing wire contract for StrataDB. Protobuf definitions live in `proto/strata/v1/` and are compiled in pure Rust by `crates/strata-proto` using `protox` + `tonic-prost-build` (zero external `protoc` dependency), with an embedded `FILE_DESCRIPTOR_SET` for reflection and schema checks.

## 1. Packages, Services & Compatibility Rules

### 1.1 Packages & Files

- `proto/strata/v1/types.proto` — Shared keys, ranges, enums, documents, write options, cursors, metrics, schemas.
- `proto/strata/v1/errors.proto` — Typed gRPC status detail messages (`Moved`, `NotOwner`, `VersionConflict`, `ConditionFailed`, `PatchFailed`, `Unavailable`, `RetryAfter`, `LimitExceeded`, `PositionExpired`, `SplitInProgress`).
- `proto/strata/v1/document.proto` — `service StrataData` (point reads/writes, `DeleteRange`, batches, scans, explain, `GetMany`, snapshot, `History`, `Aggregate`).
- `proto/strata/v1/feed.proto` — `service StrataFeed` (pull change feed `Subscribe`, live queries `Watch`, brokerless competing-consumer `Consume`, checkpoints).
- `proto/strata/v1/admin.proto` — `service StrataAdmin` (health, routing, keyspace/schema/index lifecycle, splits, consumer registry, operator commands).
- `proto/strata/testing/v1/test_control.proto` — `service TestControl`, compiled **only** behind the `test-hooks` cargo feature and never shipped in release builds.

### 1.2 Versioning & Wire Evolution

- Breaking wire changes require a side-by-side `strata.v2` package; `strata.v1` enforces wire and JSON-transcoding compatibility (`WIRE_JSON`).
- **Message size limits:** `6 MiB` server receive, `10 MiB` server send (fits an `8 MiB` `Batch` in a `ChangeBatch`), `16 MiB` client receive.
- **`*_UNSPECIFIED = 0` on every `strata.v1` enum:**
  - Unset request fields (`0`) receive the server's default (`OWNER`, `REPLICATED`, `NEW_AND_OLD`, etc.); enums with no default reject `0` with `INVALID_ARGUMENT`.
  - The server NEVER emits `0` in responses. Clients MUST fail closed on unknown or `0` reported enums (e.g., unknown `IndexState` → `IndexNotQueryable`; unknown `ChangeOperation` → poison `UnknownOperation`; unknown `ChangeReason` → `Unknown`).

---

## 2. Core Data Types & Validation Rules

### 2.1 Keys & Patterns

- Requests pass typed `Key` / `KeyPattern` messages (`elements: repeated KeyElement`, `1..=16` levels): `int64_value`, `uint64_value`, `string_value`, `bytes_value`, `bool_value`, `double_value` (rejects `NaN`, canonicalizes `-0.0` → `+0.0`), `uuid_value` (16 bytes RFC 9562 big-endian), `null_value` (only on `nullable` levels), and `any_value` (wildcards in `KeyPattern` only).
- `KeyRange` (`min_key`, `max_key`) and `split_key` carry canonical encoded key bytes (`strata-keys`, [formats.md](formats.md#2-order-preserving-key-encoding-strata-keys)).
- Keyspace names follow `{namespace}/{keyspace}` (max `202` bytes; segments `[a-z][a-z0-9_]{0,62}`). Bare names are accepted when a cluster has only one namespace (`default`), else `INVALID_ARGUMENT` (`NAMESPACE_REQUIRED`). Internal keyspaces (`.{index}`, `.leases.{consumer}`, `.deadletter.{consumer}`) reject direct user writes with `INVALID_ARGUMENT` (`INTERNAL_KEYSPACE`) except authorized consumer lease/dead-letter writes.

### 2.2 Documents & JSON Validation

- Every stored document MUST be valid UTF-8 JSON whose root value is a **JSON object** (`{...}`), max `2 MiB` (`2,097,152` bytes).
- **No duplicate member names** at any nesting level (duplicates evaluate inconsistently across JSON parsers and CEL/Patch engines). Duplicate keys are rejected with `INVALID_ARGUMENT` (`BAD_REQUEST`).
- Numbers: exact decimal arithmetic for `Patch` `increment` when either operand is non-integer (up to 34 significant digits); integers outside `i64` are non-portable across SDKs.

### 2.3 Common Enums

| Enum | Values | Request Default |
|---|---|---|
| `Consistency` | `CONSISTENCY_UNSPECIFIED = 0`, `CONSISTENCY_OWNER = 1`, `CONSISTENCY_EVENTUAL = 2` | `OWNER` |
| `Durability` | `DURABILITY_UNSPECIFIED = 0`, `DURABILITY_REPLICATED = 1`, `DURABILITY_ARCHIVED = 2` | `REPLICATED` |
| `FeedImages` | `FEED_IMAGES_UNSPECIFIED = 0`, `FEED_IMAGES_NEW = 1`, `FEED_IMAGES_NEW_AND_OLD = 2` | `NEW_AND_OLD` |
| `ChangeOperation` | `CHANGE_OPERATION_UNSPECIFIED = 0`, `PUT = 1`, `PATCH = 2`, `DELETE = 3` | — |
| `ChangeReason` | `CHANGE_REASON_UNSPECIFIED = 0`, `WRITE = 1`, `EXPIRED = 2` *(3 reserved for `EVICTED`)* | — |
| `IndexState` | `INDEX_STATE_UNSPECIFIED = 0`, `BUILDING = 1`, `ACTIVE = 2`, `DROPPING = 3` | — |
| `TierProfile` | `TIER_PROFILE_UNSPECIFIED = 0`, `OBJECT = 1`, `MEMORY_OBJECT = 2`, `FULL = 3` | Cluster default on create; unchanged on alter |

### 2.4 Per-Write Options & TTL

- `if_version`: optional `uint64`. `0` (`if_not_exists`) requires the key not to exist (an expired TTL document counts as missing).
- `idempotency_key`: optional UTF-8 string (`<= 128` bytes) in the request body. Retrying the same key with the same mutation payload replays the original mutation result (waiting for upload if `ARCHIVED`). Retrying the same key with a **different** mutation payload fails with `ALREADY_EXISTS` (`IDEMPOTENCY_CONFLICT`).
- `durability`: defaults to `REPLICATED`. On full-profile owners, `ARCHIVED` waits up to `10 s` after commit for a trusted archive segment containing the mutation's journal entry. `DEADLINE_EXCEEDED` with reason `ARCHIVE_TIMEOUT` means the mutation committed and archive acknowledgement timed out. An idempotent retry can request either durability level. If the owner cannot verify that the original entry is still archived, it returns `UNAVAILABLE` without repeating the mutation. Clients requesting `ARCHIVED` must require `achieved_durability = DURABILITY_ARCHIVED` in the response, including during a rolling upgrade. A legacy owner can ignore the request field, commit at replicated durability, and return success with the confirmation absent. For `Batch`, set durability on the outer request and check confirmation on the outer response. An unlogged delete of a missing document satisfies the requested durability without an archive entry. Each partition admits at most eight concurrent `ARCHIVED` mutations. When the limit is reached, the owner returns `RESOURCE_EXHAUSTED` before starting the mutation.
- `oneof expiry`:
  - unset: `Put` uses the keyspace's `default_ttl_s`; `Patch` preserves the existing document's expiry setting (restarting the TTL clock from the patch commit time when a duration is set).
  - `ttl_seconds` (`uint64`, `>= 1` whole second): overrides TTL for this write.
  - `never_expire` (`bool = true`): disables expiry for this document.

---

## 3. `StrataData` Service

| RPC | Kind | Semantics |
|---|---|---|
| `Get` | Unary | Point read by `(keyspace, key, consistency)`. Returns the optional `document` (UTF-8 JSON bytes, version, and timestamp) and `read_position`. The position identifies the applied view even when the document is missing or expired. A linearizable request confirms owner authority. An eventual request uses the serving replica's local view. |
| `GetMany` | Server stream | Per-partition batch read of up to `100` keys with optional CEL `filter`. Streams results tagged by original `request_index` so `2 MiB` documents stay under message limits with a single read-index check per partition. |
| `Put` | Unary | Inserts or replaces a document. Supports `if_version`, `durability`, `idempotency_key`, `expiry`. Returns `WriteResponse(version, timestamp_us, existed)`. |
| `Patch` | Unary | Applies an ordered list of JSON Patch ops (`SET`, `ADD`, `APPEND`, `REMOVE`, `REPLACE`, `INCREMENT`, `MOVE`) with optional CEL `condition` over `doc`. Missing document returns `NOT_FOUND` (`DOCUMENT_NOT_FOUND`). `INCREMENT` on an absent member starts from `0`. |
| `Delete` | Unary | Deletes a key. Unconditional delete of a missing key succeeds with `existed = false` without writing a log entry. Deleting an existing key logs a tombstone with the full previous document (`I14`). |
| `DeleteRange` | Unary | Bounded half-open range deletion over `[start_key, end_key)` (`max_deletes` default `256`, max `4096`). Atomically deletes matching live documents and their local secondary index entries (`I11`), confirms linearizable authority on empty ranges (`I5`), and returns `(deleted_count, has_more, next_start_key, committed_versions, achieved_durability)`. Non-idempotent (no `idempotency_key`). |
| `Batch` | Unary | Atomic multi-key mutation (`<= 100` ops, `<= 8 MiB`) restricted to keys sharing one `group_depth` transaction-group prefix. All preconditions and patches evaluate sequentially; any failure rolls back the entire batch. |
| `Scan` | Server stream | Single-partition range or skip-scan over `(partition_id, pattern, filter, limit, consistency, populate_metrics, resume_after)`. Streams `DocumentBatch` frames (`<= 256` docs or `1 MiB` per batch), carrying `examined`, `filter_errors`, `last_key`, and (on the final batch when `populate_metrics = true`) `QueryMetrics`. |
| `Explain` | Unary | Returns partition pruning, skip-scan level count, `index_hint` resolution, `reverse`, `skip_scan_fallback_threshold`, and routing version without executing a `Scan`. |
| `Snapshot` | Server stream | Single-partition consistent cut at one `snapshot_position` served by the owner in key order (skipping expired documents), returning `snapshot_position` and `resume_after` for gap-free `Snapshot → Subscribe` handoff. |
| `History` | Unary | Chronological committed versions and delete tombstones for an exact key (`since_micros`, `as_of_micros`, `limit`, `reverse`). |
| `Aggregate` | Unary | Server-side `COUNT`/`SUM`/`MIN`/`MAX`/`AVG` pushdown with optional `group_by` (max `10,000` buckets), returning per-bucket `sample_counts` so multi-partition clients compute exact weighted `AVG`. |

### 3.1 CEL Filter Environment

- Max CEL expression length: `4 KiB` (`4,096` bytes).
- Bindings: `doc` (the JSON document object) and `key` (list of typed key elements, e.g., `key[0] == "electronics"`).
- Numeric comparisons work seamlessly across integer, decimal, and floating-point values (e.g., `doc.price < 30000`).
- Runtime evaluation errors (missing field, type mismatch, division by zero) evaluate to **no match**, increment `filter_errors` on the batch (and response trailer `strata-filter-errors`), and never abort the scan; SDKs log a warning when `filter_errors > 0`.

---

## 4. `StrataFeed` Service

| RPC | Kind | Semantics |
|---|---|---|
| `Subscribe` | Server stream | Single-partition stateless pull change stream over `(partition_id, start_mode: NOW | AFTER_POSITION, after_position, key_filter, max_batch_size, consumer)`. Strict per-partition sequential ordering. |
| `Watch` | Server stream | Live membership query (`ENTERED`, `UPDATED`, `LEFT`) over a `KeyPattern` + optional `filter_cel`, with optional gap-free `include_initial` snapshot cut (`initial_sync_complete`). |
| `Consume` | Bi-di stream | Brokerless competing-consumer dispatch over a partition (`KEY_STICKY` default or `UNORDERED`). Decouples consumer worker concurrency from physical partition count without an external broker. |
| `Checkpoint` / `GetCheckpoints` | Unary | Stores and reads durable per-consumer partition checkpoints. |

### 4.1 `Subscribe` Semantics

- Streams `ChangeBatch` messages containing `records: repeated ChangeRecord` (`operation`, `key`, `new_document`, `old_document`, `version`, `timestamp_us`, `position`, `op_index`, `reason`), `last_position`, and optional `lineage: LineageEvent(seal_position, children: repeated ChildPartition)`.
- **Heartbeats:** Every `1 s` while idle or filtering entries, the server sends an empty `ChangeBatch` advancing `last_position` past barriers, noops, and filtered-out records.
- **Historical & non-replica serving:** Any node may serve archived history up to `archived_hwm`, then close with `NotOwner` replica hints for live tailing.
- **Consumer field:** `consumer` registers/updates the consumer group's lag and `last_active_at` in the registry (throttled to at most once every `60 s`); the server stores **no** resumable cursor per stream.
- **Retention expiry:** If `after_position` predates retained history, returns `OUT_OF_RANGE` with `PositionExpired(earliest_available)`.

### 4.2 `Consume` (Brokerless Competing Consumers)

- **Client messages (`ConsumeClientMsg`):**
  - `Open(keyspace, partition_id, consumer_group, worker_id, mode: KEY_STICKY | UNORDERED, max_in_flight, visibility_timeout_ms, max_delivery_attempts, start_mode)` — registers a worker session and grants initial pull credits.
  - `GrantCredits(credits)` — replenishes pull credits as the worker finishes records.
  - `Ack(delivery_ids)` — marks leased records completed and advances the contiguous ack-bitmap watermark.
  - `Nack(delivery_ids, requeue, reason)` — releases records immediately (`requeue = true`) or sends directly to the consumer's dead-letter keyspace (`requeue = false`).
  - `ExtendLease(delivery_ids, extend_ms)` — extends visibility timeout for long-running handlers.
  - `Drain` — graceful scale-in: releases all in-flight leases held by this worker immediately and **refunds** their delivery attempts so KEDA scale-in never triggers false poison DLQ entries.
- **Server messages (`ConsumeServerMsg`):** `Deliver(LeasedChangeEvent)` (carrying `delivery_id`, `attempt`, `lease_expires_at_ms`, and the `ChangeEvent`), `Heartbeat`, and `PartitionSealed(child_partition_ids)` (emitted once all pre-seal entries have been acked/dead-lettered).
- **HTTP-JSON Gateway endpoints:** For non-gRPC SDKs, `StrataFeed/ConsumePull`, `ConsumeAck`, `ConsumeNack`, `ConsumeExtendLease`, and `ConsumeRelease` expose the exact same server-side dispatcher semantics over unary HTTP-JSON.

---

## 5. `StrataAdmin` Service

| RPC | Auth Level | Semantics |
|---|---|---|
| `Health` | Open / Read | Returns node ID, zone, `node_epoch`, readiness, and partition health counts without calling external dependencies. |
| `GetRouting` | Read | Returns routing table (`version`, `min_version` wait support, `version` lookup for `ChangeFeedStart.Beginning`, sorted partition bounds, `owner_addr`, `owner_zone`, `replica_addrs`, and `replica_zones` for same-zone `EVENTUAL` routing). |
| `GetKeyspace` | Read | Returns `KeyspaceSpec`, `schema_version`, `state_version`, index states (`IndexStatus`), and per-partition `tier_profile` rollout progress. |
| `CreateKeyspace` | Admin | Allocates `keyspace_id`, creates initial partition(s) (optionally pre-split via `split_points`), writes schema and routing v1. |
| `AlterKeyspace` | Admin | Mutates mutable settings (`retention_class`, `default_ttl_s`, `pitr_window_s`, `tier_profile`, index add/drop). For `tier_profile` changes, validates live node capabilities (at least one log-device node per `target_rf` zone for `full`; rejects unmet prerequisites with `PROFILE_PREREQUISITES`). |
| `ApplySchema` | Admin | Declarative schema-as-code plan/apply (`dry_run`, `expected_schema_versions`, desired namespaces/keyspaces/indexes/drops/undrops, optional namespace `access` RBAC grants persisted at `gen-{g}/catalog/{ns}/_access.json`). Returns per-item actions (`CREATE`, `ALTER` with `ProfileChangePlan`, `DROP`, `UNDROP`, `UNCHANGED`, `REJECT`). Any `REJECT` blocks the entire apply; re-runs are idempotent. Rejects any `access` change removing the caller's own `admin` role (`AC-05`). |
| `DropKeyspace` / `UndropKeyspace` | Admin | Soft-drops a keyspace (with configurable grace period `purge_after`) or restores it before purge. Data/feed requests on a soft-dropped keyspace fail with `NOT_FOUND` (`KEYSPACE_DROPPED`, `purge_after` metadata). |
| `Split` | Admin | Triggers an immediate metadata-only split on a partition (optional explicit `split_key`). |
| `EnsureConsumer` | **Read** | Idempotently registers a consumer group and creates `{ks}.leases.{consumer}` and `{ks}.deadletter.{consumer}` internal keyspaces. Requires only namespace `read`. Returns `recreated = true` if a 30-day drop marker existed. |
| `ListConsumers` | Read | Lists consumer groups with `created_by`, `recent_principals` (newest 10), `last_active_at`, lag, `dead_letter_count`, `drop_after`, and `drop_pending` (true past 80% of `consumer_group_ttl`). |
| `DropConsumer` | Admin | Immediately deletes a consumer group and its lease/dead-letter keyspaces (no undrop window). Refuses with `FAILED_PRECONDITION` (`CONSUMER_IN_USE`) unless `force = true` if active within `10 min` or dead letters remain. |
| `GetIndexAdvice` | Read | Merges per-node sampled query-shape summaries (`advice/`) to rank high-waste query shapes (stripped of literal document values) and suggest schema snippets. |
| `SetUpgradeGate` / `GetUpgradeGate` | Cluster Admin / Read | Pauses or resumes automated background membership reconciliation, auto-splitting, and rebalancing during rolling upgrades (`reason` required on write; emits an immutable `audit/` record). |
| `DrainNode` / `Scrub` / `RestoreToPoint` / `RestoreCluster` / `UnsafeRecover` | Cluster Admin | Operator lifecycle (including zero-fence stateless handoff, scale-to-zero fold, and `drain=false` re-activation), integrity scrubbing, PITR restore, cold cross-cloud restore, and break-glass recovery (all emit immutable `audit/` records). |

---

## 6. Status Codes, `ErrorInfo` & Retry Contract

Every error carries a standard `google.rpc.Status` containing `google.rpc.ErrorInfo(reason, domain = "stratadb.io", metadata)` plus any typed detail message from `errors.proto`.

| gRPC Code | `ErrorInfo.reason` | Detail Message | Retryable? |
|---|---|---|---|
| `FAILED_PRECONDITION` | `MOVED` | `Moved(routing_version, partitions)` | Yes (refresh routing, immediate redirect up to 3x) |
| `FAILED_PRECONDITION` | `NOT_OWNER` | `NotOwner(owner_node, replica_hints)` | Yes (redirect to hinted owner/replica) |
| `UNAVAILABLE` | `NO_QUORUM`, `FENCED`, `ACTIVATING`, `SPLIT_IN_PROGRESS`, `PROFILE_CHANGE`, `HANDOFF`, `OVERLOADED` | `Unavailable(reason, retry_after_ms)` / `SplitInProgress` | Yes (backoff with server hint) |
| `RESOURCE_EXHAUSTED` | `BACKPRESSURE` | `RetryAfter(delay_ms, signal)` | Yes (wait `delay_ms * [1.0, 1.2]`) |
| `DEADLINE_EXCEEDED` | `ARCHIVE_TIMEOUT` | `ErrorInfo` | Yes, with the original idempotency key |
| `ABORTED` | `VERSION_CONFLICT` | `VersionConflict(key, expected, actual, exists, op_index)` | No (final) |
| `ABORTED` | `CONDITION_FAILED` | `ConditionFailed(op_index, expression)` | No (final) |
| `ALREADY_EXISTS` | `IDEMPOTENCY_CONFLICT` | `ErrorInfo` | No (final — same idempotency key used with different payload) |
| `ALREADY_EXISTS` | `KEYSPACE_EXISTS` | `ErrorInfo` | No (final) |
| `FAILED_PRECONDITION` | `PATCH_FAILED` | `PatchFailed(op_index, path, reason)` | No (final) |
| `FAILED_PRECONDITION` | `SCHEMA_VERSION_CONFLICT`, `PROFILE_PREREQUISITES`, `CONSUMER_IN_USE`, `FEED_IMAGES_REQUIRED`, `KEYSPACE_PURGING` | `ErrorInfo` | No (final) |
| `NOT_FOUND` | `DOCUMENT_NOT_FOUND`, `KEYSPACE_NOT_FOUND`, `KEYSPACE_DROPPED` (`purge_after` metadata) | `ErrorInfo` | No (final) |
| `INVALID_ARGUMENT` | `BAD_REQUEST`, `LIMIT_EXCEEDED`, `INTERNAL_KEYSPACE`, `NAMESPACE_REQUIRED` | `LimitExceeded(limit, max, actual)` | No (final) |
| `OUT_OF_RANGE` | `POSITION_EXPIRED` | `PositionExpired(earliest_available)` | No (final unless consumer opted into restart policy) |
| `UNAUTHENTICATED` | `UNAUTHENTICATED` | `ErrorInfo` | 1x after token refresh |
| `PERMISSION_DENIED` | `PERMISSION_DENIED` (`namespace`, `required_level` metadata) | `ErrorInfo` | No (final) |
| `INTERNAL` / `DATA_LOSS` | `INTERNAL` | `ErrorInfo` | No (final) |

---

## 7. Authentication & Namespace RBAC (Cloud-Neutral OIDC/JWT)

- **Auth modes:** `disabled` (local dev), `mtls`, or `oidc` (Bearer JWT validated against configured issuer(s), audience(s), and JWKS refreshed every `24 h` and on unknown `kid`, with `5 min` clock skew tolerance; validated tokens cached by hash).
- **Namespace `access:` map:** Each namespace maps `read`, `write`, and `admin` to lists of allowed role/scope values matched against JWT `roles` or `scp` claims. `write` implies `read`; `admin` implies both. A namespace with `access: null` admits only cluster admins (`Strata.Cluster.Admin`, configurable).
- **Streaming expiry:** Open `Subscribe` streams close with `UNAUTHENTICATED` when their token expires; SDKs seamlessly reopen from their current cursor with a refreshed token.
- **Audit identity:** Audit records and consumer registries record the caller's `sub` and `azp`/`client_id` claims (never raw tokens).

---

## 8. `TestControl` Service (`test-hooks` Feature Only)

Compiled only with `--features test-hooks` for the conformance harness ([conformance.md](conformance.md)):

- `PauseCommit` / `ResumeCommit` — holds commit acks on a partition to exercise timeouts and idempotency retries.
- `HoldSplit` / `ReleaseSplit` — pauses or crashes a split at a specific step (`seal`, `child_manifests`, `routing`).
- `HoldProfileChange` — injects crash/pause around `ProfileSeal` for roll-forward testing.
- `RawGet` / `IdempotencyLog` — inspects exact stored UTF-8 JSON bytes and idempotency window state.
- `ExpireBefore` — trims retention watermark on a partition to exercise `PositionExpired`.
- `CutPeerLink` / `HealPeerLink` — isolates peer RPC links while keeping object storage reachable.
- `SetStoreLatency` — injects deterministic object-store latency on the `memory` adapter.
- `HoldIndex` / `RunExpirySweep` / `RunConsumerCleanup` / `IssueTestToken` — drives async background loops and test JWKS auth deterministically without wall-clock waits.
