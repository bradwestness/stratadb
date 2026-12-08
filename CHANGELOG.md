# Changelog

All notable changes to StrataDB will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added
- Initial cloud-agnostic Rust workspace (`strata-substrate`, `strata-keys`, `strata-host`, `strata-cloud`, `strata-node`, `strata-sim`, `strata-server`, `strata-cli`).
- Pluggable storage seam traits (`ObjectStore`, `LogDevice`, `Transport`, `Clock`, `Env`), in-memory adapters, and executable `testkit` capability conformance suite (`OS1`–`OS11`, `LD1`–`LD4`, `CK1`–`CK3`).
- Order-preserving hierarchical tuple key encoder, range/exclusive-end helpers, transaction-group prefixes, and wildcard skip-scan range planner in `strata-keys`.
- Local `FilesystemObjectStore` (create-only and atomic CAS conditional updates) passing `OS1`–`OS11`, plus `SystemClock` in `strata-host`.
- Durable CRC32C-framed `FormattedJournal` (`local-file` / `volume-file`) in `strata-host` with group-commit `fdatasync` batching, segment rotation/snapshot compaction, torn-tail recovery, mid-log corruption detection (`LD1`–`LD4`), and `[substrate.log]` / `--log-dir` wiring in `strata-server`.
- Expanded deterministic simulation runtime (`strata-sim`) with `SimClock` (wall skew & VM pauses), `SimObjectStore` (latency, throttling, outages, `Indeterminate`, per-node isolation), `SimLogDevice` (slow `fdatasync`, crash torn-tail discarding, corruption, disk wipes), `SimNetwork`/`SimTransport` (asymmetric/symmetric partitions, zone cuts, drops, duplication, stream breaks), `SimCluster`, seeded `FaultSchedule`/`SimProfile`/`SimTrace`/`FailureArtifact`, and online/offline invariant checkers (`A1`–`A6`, `I1`–`I6`, `I13`–`I14`, `L1`–`L2`).
- Object-store coordination in `strata-node::coord`: conditional node liveness renewal & monotonic-clock expiry tracking (`LivenessRenewer`, `LivenessTracker`), epoch-fenced JSON partition head records with bounded `owner_history` and `Indeterminate` CAS self-resolution (`PartitionHead`, `create_head`, `load_head`, `cas_update_head`), monotonic `StormGuard`, and preference-staggered fenced takeover with local `promised_epoch` (`A1`) and create-only archive fences (`A6`).
- Single-partition replicated log protocol in `strata-node::repl`: replica append/log-matching/duplicate-safe truncation with `A1` fencing (`ReplicaState`), owner epoch recovery with `Barrier` activation (`A4`), RF-2 quorum group commit (`A3`), degraded RF-1 upload-before-acknowledge (`A5`), and linearizable read-index owner reads (`I5`), verified end-to-end under `strata-sim`.
- Dynamic partition reconfiguration and archive takeover in `strata-node::repl` / `strata-node::coord`: automatic shrink from RF 2 to degraded RF 1 after `peer_ack_timeout` with upload-before-acknowledge (`RPO 0`, `A5`), cross-zone learner registration/pruning (`next_remove_learner`) and bounded catch-up, promotion regrow back to RF 2 (`L2`), and end-to-end degraded survivor-loss archive takeover (`takeover_and_activate`, epoch-scoped create-only `A6` fences, `L1`), verified across multi-epoch deterministic `strata-sim` tests.
- Pure-Rust gRPC & protobuf contract layer (`proto/strata/peer/v1/peer.proto`, `proto/strata/v1/{types,document,feed,admin}.proto`, and `crates/strata-proto` built via `protox` + `tonic-prost-build` with zero system `protoc` dependency): `PeerReplication`, `StrataData`, `StrataFeed`, and `StrataAdmin` services, embedded `FILE_DESCRIPTOR_SET`, zero-copy `bytes::Bytes` payloads, optional `grpc` feature (`--no-default-features` pure `prost`), and strict wire-boundary validators & loopback HTTP/2 gRPC integration tests.
- Owner document write path in `strata-node::doc` (`PartitionDocumentStore`): linearizable `Get` (`I5`), `Put`, `Delete` recording exact before-images (`I14`), atomic transaction-group `Batch` (`group_depth` prefix validation & rollback), optimistic concurrency (`if_version` / `if_not_exists`), zero-DOM single-pass `O(N)` lazy UTF-8 JSON splicing for `Patch` (`set`, `add`, `remove`, `replace`, `increment`, `move`, `I13`), compact binary `DocLogRecord` replay codec, and byte/count-bounded in-flight + durable idempotency across interrupted quorums, auto-shrink, and `A6` archive takeover (`I6`), verified across 27 deterministic `strata-sim` tests.
- Multi-cloud `strata-cloud` object-store adapter layer wrapping `object_store` behind provider feature flags (`s3`, `azure`, `gcs`, `s3-compatible`).
- `strata-cli check-substrate` and `strata-cli init` commands with `--store` / `STRATA_STORE_URL` URI support (`file://`, `memory://`, `s3://`, `gs://`, `az://`) to certify object stores against `OS1`–`OS11`, initialize cluster generation markers, and emit `strata.toml`.
- Zero-config `strata-node dev` mode and `STRATA_STORE_URL` startup support in `strata-server`.
- Core architecture, design, deployment, multi-cloud substrate, simulation, and querying documentation.
- Project site (`site/`), brand assets (`assets/`), GitHub Pages + Rust API docs deployment (`stratadb.westness.cc`), and automated GitHub Wiki sync from `docs/`.

### Fixed
- Hardened `FilesystemObjectStore` with single-file atomic object+token CAS storage, cross-process locking, and directory `fsync`s.
- Hardened `CloudObjectStore` to isolate conditional `PUT`s on a zero-retry client (preventing false `AlreadyExists`/`Precondition` on retried ambiguous 5xx writes), use length-prefixed `VersionToken` framing for arbitrary RFC 7232 ETags, and enforce `#[serde(deny_unknown_fields)]` plus strict URL/config validation.
- Hardened `ObjectPath` serde deserialization and `strata-keys` tuple decoding/skip-scan planning (rejecting `NaN`/non-canonical `-0.0`, bounding allocations by `MAX_ENCODED_KEY_BYTES`, handling shorter prefix tuples and oversized synthetic seeks cleanly).
- Hardened `NodeConfig` (`deny_unknown_fields` + skipping `allow_volatile_log` in TOML) and `strata-cli` (`OS12` pre-flight check before `init` mutation, atomic `strata.toml` write with `--force` guard, credential redaction, and explicit `--adapter` precedence over `STRATA_STORE_URL`).
