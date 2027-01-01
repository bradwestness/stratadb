# StrataDB Cross-Language Conformance Suite

Authoritative design and scenario catalogue for the cross-language SDK conformance harness verifying that every StrataDB SDK (Rust, TypeScript, Go, Python, C#/.NET, Java/Kotlin, Terrane) satisfies [client-behavior.md](client-behavior.md), [proto.md](proto.md), and [formats.md](formats.md) identically.

## 1. Harness Architecture

```text
  YAML scenarios (conformance/scenarios/<area>/*.yaml)
           │
           ▼
  Rust Conformance Orchestrator
     ├── Spawns 2-node RF-2 StrataDB cluster (zone-a, zone-b, compressed timers, `test-hooks`)
     ├── Fault-Injecting gRPC Proxy (rewrites `NodeInfo.address` in `GetRouting` so all redirects flow through proxy)
     ├── Calls `strata.testing.v1.TestControl` for server-side hooks
     └── Drives thin language runners over stdio JSON-lines (one command / one response per line)
```

### 1.1 Isolation & Compressed Timers

- Each scenario starts against a fresh cluster generation and empty data directories (full isolation).
- Compressed timers keep failover, shrink, regrow, and expiry scenarios completing in seconds while preserving exact protocol ordering (`replica_ack_timeout < liveness_expiry`):
  - Liveness expiry: `1 s` | Replica-ack timeout: `300 ms` | Regrow check: `500 ms` | Learner promotion: `1 s` | Flush age & idempotency window: `10 s` | `consumer_group_ttl` (cleanup scenarios): `10 s`.
- Cross-language scenarios (`KY-05`, `KY-06`, `FN-*`) run across every ordered `(writer_runner, reader_runner)` pair.

### 1.2 Standard Fixtures & Models (`storefront`)

| Fixture | Keyspace Schema | Models |
|---|---|---|
| `products` | `(department: string, category: string, brand: string, model: string, sku: string)`, `group_depth = 2`, `camelCase`, `NEW_AND_OLD`, `full` | `Product`, `StrictProduct` (schema-drift poison test) |
| `products_idx` | Same as `products` + global index `by_brand` on `(/brand, /price)` | `Product` |
| `products_object` | Same as `products`, `tier_profile = object` | `Product` |
| `orders` | `(region: string, customer_id: string, order_id: string, line_id: int64)`, `group_depth = 3` | `OrderLine` |
| `carts` | `(customer_id: string, cart_id: string)`, `default_ttl_s = 3` | `Cart` |
| `events` | `(stream: string, id: uuid, occurred_at: int64)` | `Event` (UUIDv7 + UTC microsecond timestamp parity) |
| `numbers` / `naming` | `(id: string)`, various `field_naming` policies | `NumberDoc`, `NamingDoc` |

### 1.3 Runner Stdio Protocol (JSON-Lines)

Each language runner implements a thin stateless loop reading commands on `stdin` and emitting one JSON result per line on `stdout`:
- Client lifecycle: `configure`, `open_keyspace`, `start_client`, `close`.
- Data ops: `encode_key`, `get`, `get_raw`, `get_document`, `get_many`, `put`, `patch`, `delete`, `batch`, `scan`, `explain`, `index_scan`, `snapshot`.
- Feed ops: `subscribe_start`, `subscribe_next`, `subscribe_stop`, `processor_start`, `processor_stop`, `replay_dead_letters`.
- Every result reports `{ok, value, error: {kind, reason, outcome_unknown, ...}, attempts}` (attempt counts come from SDK diagnostics so retry assertions never peek at SDK internals).

---

## 2. Scenario Catalogue

| Area | Prefix | IDs | What Is Verified |
|---|---|---|---|
| **Key encoding & skip-scan** | `KY` | `KY-01`..`KY-06` | All key types (`null`, `bytes`, `string`, `int64`, `float64` incl. `-0.0`/`NaN` rejection, `bool`, `uuid`, UTC timestamps), prefix range boundaries, wildcard skip-scan (`*:audio:sony:*`), cross-language `encode_key` byte identity, and UUIDv7 chronological scan order. |
| **Routing & redirects** | `RT` | `RT-01`..`RT-07` | Initial routing fetch, `Moved` cache refresh + immediate redirect, `NotOwner` redirect, 3-immediate-redirect cap before backoff, routing refresh after 2 consecutive node failures, zone-preferred `EVENTUAL` reads. |
| **Retries & idempotency** | `RY` | `RY-01`..`RY-10` | Retry on `UNAVAILABLE`/`RESOURCE_EXHAUSTED` honoring `RetryAfter` hint `×[1.0, 1.2]`, automatic UUIDv7 idempotency across `pause_commit` timeouts (`I6`), `IDEMPOTENCY_CONFLICT` on reused key with different body, `Timeout(outcome_unknown = true)`, `Batch` retry atomicity, unset option defaults (`OWNER` / `REPLICATED`), `ARCHIVED` durability waiting for upload latency. |
| **Failover, shrink & regrow** | `FO` | `FO-01`..`FO-08` | Owner crash & takeover (`L1`), peer replica crash → shrink to RF 1 (`2 s`/compressed `300 ms`) with degraded upload latency visible, `cut_peer_link` isolation takeover, learner catch-up & promotion regrow back to RF 2 (`L2`), degraded survivor wipe → `A6` archive takeover with zero data loss (`I1`). |
| **Partition splits** | `SP` | `SP-01`..`SP-04` | Online split during concurrent writes/scans (`SplitInProgress` queueing + `Moved`), `hold_split` crash after `Seal` rolling forward cleanly (`I7`), zero duplicate/missing keys across mid-scan splits. |
| **Change feed & lineage** | `FD` | `FD-01`..`FD-07` | `Start::Now`, `Start::Beginning` from routing v1, portable `"v1.<b64url>"` cursor resume across different SDK languages, delete before-images (`I14`), `NEW` vs `NEW_AND_OLD` images, transparent split lineage preserving per-key order (`I8`), `Snapshot → Subscribe` gap-free handoff. |
| **Dead letters & poison** | `DL` | `DL-01`..`DL-05` | Deserialization poison (1 attempt, split out of batch), handler failure single-record isolation + `max_attempts` persisted across process restart, `DeadLetter` write with deterministic idempotency key, `Handler` and `Stop` policies, `replay_dead_letters`. |
| **Idempotency & immutability** | `IM` | `IM-01`..`IM-02` | Caller-supplied idempotency key sent verbatim; cross-split idempotency preservation via `0xFE` reserved group key. |
| **Atomic JSON Patch** | `PA` | `PA-01`..`PA-07` | `set`, `add`, `append`, `remove`, `replace`, exact decimal `increment` (including absent field starting at `0`), `move`, `PatchFailed` on invalid path/index, `DocumentNotFound` on missing doc, typed expression path mapping (`PA-07`). |
| **Conditional writes** | `CW` | `CW-01`..`CW-04` | `if_version` match/mismatch (`VersionConflict` details), `if_not_exists` (`if_version = 0`), CEL patch `condition` (`ConditionFailed`), atomic `Batch` rollback on partial condition failure. |
| **CEL filtering** | `CEL` | `CEL-01`..`CEL-04` | `doc.*` and `key[i]` predicates, cross-type numeric comparisons (`int`/`decimal`/`float`), missing-field runtime error counting (`filter_errors` + single client warning), server-side reduction of returned bytes vs `DocumentBatch.examined`. |
| **Consumer groups & leases** | `LS` | `LS-00`..`LS-07` | Single-instance & multi-instance floor/ceil lease balancing, 30 s (compressed) clock-free lease expiry on crash, atomic `Batch` lease lineage handoff on split, graceful release on stop, `ListConsumers` lag & `drop_pending` warning, automatic `run_consumer_cleanup` idle drop & `recreated = true` on restart (`LS-07`). |
| **Competing consumers** | `CC` | `CC-01`..`CC-04` | Brokerless `StrataFeed::Consume` (`KEY_STICKY` / `UNORDERED`) scaling `N >> partitions` across KEDA workers, crash lease redelivery, graceful `Drain` attempt refund, poison dead-lettering, and KEDA Prometheus lag/in-flight gauges. |
| **Field naming & numbers** | `FN` | `FN-01`..`FN-07` | `camelCase`, `snake_case`, `PascalCase`, and `exact` round-trips across every language pair; decimal precision & exponent parsing; UTF-8 preservation; duplicate-key rejection. |
| **Position expiry** | `PE` | `PE-01`..`PE-06` | `expire_before` hook triggers `PositionExpired` stopping feed by default (`Stop`); opt-in `restart_from_earliest` and `restart_from_now` log warning, increment metric, record `{from, to}` in lease `gaps`, and resume cleanly (including across split descendants). |
| **Error mapping & fail-closed** | `EX` | `EX-01`..`EX-06` | Missing keyspace (`1` attempt), client-side `2 MiB` document pre-check (`LimitExceeded`), all final & retryable status codes mapped without leaking gRPC types, `validate_on_start` true vs false (`EX-06`), proxy `rewrite_stream`/`rewrite_response` injecting `0` (`UNSPECIFIED`) enums proving fail-closed behavior (`EX-05`). |
| **Query helpers** | `QY` | `QY-01`..`QY-05` | `Explain` partition pruning & skip-scan counts, `KeyPattern.Parse` equivalence & escape handling (`\:`) & invalid-type rejection, `GetMany` multi-partition fan-out preserving order/nulls/duplicates + per-partition retry + all-or-nothing final failure. |
| **Secondary indexes** | `IX` | `IX-01`..`IX-06` | `hold_index` during `building` (`IndexNotQueryable` vs `allow_partial = true`), active index scan in index key order + `GetMany` source fetch, stale entry verification (`verify = true` vs `false`), `dropping` rejection, direct write to internal index rejected (`INTERNAL_KEYSPACE`), filter pushed to source `GetMany`. |
| **Query metrics & advice** | `QM` | `QM-01`..`QM-05` | `populate_metrics = true` summing `keys_examined`, `documents_returned`, per-condition selectivity, `waste_ratio`, client-side `PotentialIndex` & `KeyPattern` recommendations without mutating schema, `GetIndexAdvice` ranking stripped of literal document values. |
| **TTL & expiry** | `TT` | `TT-01`..`TT-05` | Immediate read/scan hiding after `default_ttl`, `run_expiry_sweep` emitting `DELETE` with `reason = expired` and `Old` image, per-write `never` & custom duration overrides, `Patch` restarting TTL clock, `IfNotExists` succeeding over expired doc (emitting expired delete before new `Put`), sub-second TTL rejected client-side. |
| **Keyspace lifecycle & namespaces** | `KS` | `KS-01`..`KS-07` | Soft drop (`KeyspaceDropped` with `purge_after` stopping feeds), undrop via `ApplySchema` resuming cursor with zero gap, idempotent `dry_run` + apply, rejecting illegal immutable change (`group_depth`) atomically, `SCHEMA_VERSION_CONFLICT` / `KEYSPACE_EXISTS`, multi-namespace isolation & `NAMESPACE_REQUIRED` vs single-namespace bare names. |
| **Access control (OIDC/JWT)** | `AC` | `AC-01`..`AC-06` | Harness test JWKS: missing/wrong-aud/expired/unknown-kid tokens (`Unauthenticated` + 1 refresh retry), `read` role allowing reads/feeds/`EnsureConsumer`/dead-letter writes while blocking user `put` & `DropConsumer`, `scp` claim equivalent to `roles` (`write` implies `read`), preventing self-lockout on `ApplySchema`, seamless `Subscribe` reopen on token expiry. |
| **Live tier-profile changes** | `TP` | `TP-01`..`TP-05` | Concurrent writer + scanner + 2 consumers (`Beginning` & `Now`): upgrade `object` → `full` (`TP-01`) and downgrade `full` → `object` (`TP-02`) with zero lost writes, monotonic versions, zero feed gaps, and no lineage event; prerequisite rejection when a zone lacks log devices (`TP-03`); `hold_profile_change` crash after `ProfileSeal` rolling forward (`TP-04`); unset `tier_profile` preserving existing profile (`TP-05`). |
