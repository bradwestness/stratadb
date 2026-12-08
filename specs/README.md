# StrataDB Engineering Specifications

These specifications are the authoritative wire, storage, protocol, client, conformance, and simulation contracts for StrataDB. They live in the repository alongside the implementation (not on the user-facing GitHub Wiki) and serve as the single source of truth across engine crates, SDKs, and test harnesses.

## Document Map

| Specification | Owns |
|---|---|
| [formats.md](formats.md) | Order-preserving tuple key encoding (`strata-keys`), binary log/journal/segment/fence framing (`STLE`, `STJC`, `STJX`, `STSG`, `STFN`), SSTable v1/v2 layout, and every coordination/manifest/catalog JSON record and object-store path. |
| [protocol.md](protocol.md) | Partition owner/replica state machines, generalized quorums `(W, R)` for RF 1–3, epoch fencing, activation, shrink/regrow, archive takeover, object-store log (`object`/`memory-object`), warm followers, HLC bounding, idempotency window, metadata-only splits, retention-class drain, live tier-profile changes, and internal `strata.peer.v1.PeerReplication` RPCs. |
| [proto.md](proto.md) | Client-facing gRPC API (`strata.v1`: `StrataData`, `StrataFeed`, `StrataAdmin`), status/error detail contracts (`google.rpc.ErrorInfo` + typed details), CEL filter environment, JSON Patch rules, TTL, `ApplySchema`, OIDC/JWT authorization, consumer lifecycle, and `test-hooks`-only `strata.testing.v1.TestControl`. |
| [client-behavior.md](client-behavior.md) | Language-neutral SDK behavioral contract: routing cache & redirects, retries & deadlines, idempotency keys, field naming & numeric/temporal rules, `Scan`/`GetMany`/index verification/`QueryMetrics`, pull change feed cursors & split lineage, `Snapshot` handoff, scale-out change-feed processor (leases, balancing, poison handling, dead-letter replay), and error taxonomy. |
| [conformance.md](conformance.md) | Cross-language SDK conformance harness architecture: fault-injecting gRPC proxy, JSON-lines stdio runner protocol, fixtures, and named scenario catalogue (`KY`, `RT`, `RY`, `FO`, `SP`, `FD`, `DL`, `IM`, `PA`, `CW`, `CEL`, `LS`, `FN`, `PE`, `EX`, `QY`, `IX`, `QM`, `TT`, `KS`, `AC`, `TP`). |
| [simulation.md](simulation.md) | Deterministic simulation runtime (`strata-sim`), virtual substrate fault models, invariant checkers (`A1`–`A6`, `I1`–`I14`, `L1`–`L2`, `S1`–`S2`, `O1`–`O2`, `T1`, `X1`, `R1`, `H1`), failure artifacts, seed replay, and CI simulation profiles. |

## Conventions

- **Normative keywords:** `MUST`, `MUST NOT`, `SHOULD`, and `MAY` carry RFC 2119 meaning.
- **Units:** Sizes are binary (`KiB` = 1,024, `MiB` = 1,048,576). Durations use `ms`, `s`, `min`, `h`, `d`. Timestamps in JSON records use `_ms` (Unix milliseconds) or `_us` (Unix microseconds / HLC packed microseconds) as explicitly named.
- **Pluggable substrate terminology:** All specs speak in terms of `strata-substrate` traits (`ObjectStore`, `LogDevice`, `Transport`, `Clock`), opaque `VersionToken`s, and typed error classes (`AlreadyExists`, `Precondition`, `NotFound`, `Unavailable`, `Indeterminate`) — never cloud-specific HTTP headers or provider SDK errors.
- **Domain examples:** Examples use the `storefront` domain (`storefront/products`, `storefront/orders`, `storefront/carts`, `storefront/events`) matching [docs/querying.md](../docs/querying.md).
- **Tier profiles:** The three profiles are `object`, `memory-object`, and `full`.
- **Forward compatibility:** Coordination and metadata JSON records ignore unknown fields on read so older nodes survive rolling upgrades, while local configuration files (TOML) remain strict (`deny_unknown_fields`).

## Relationship to User Docs & Roadmap

- High-level user documentation (synced to the GitHub Wiki) lives under [docs/](../docs/Home.md), including [docs/design.md](../docs/design.md), [docs/architecture.md](../docs/architecture.md), [docs/operations.md](../docs/operations.md), [docs/glossary.md](../docs/glossary.md), [docs/substrates.md](../docs/substrates.md), and [docs/querying.md](../docs/querying.md).
- Implementation ordering and current phase status live in [ROADMAP.md](../ROADMAP.md) and [CHANGELOG.md](../CHANGELOG.md).
