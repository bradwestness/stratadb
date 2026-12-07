# AGENTS.md — StrataDB

Guidance for contributors and AI coding agents working in this repository.

## Project Overview

**StrataDB** is a cloud-agnostic, horizontally scaling hierarchical-key document database built in Rust. Single-writer partitions replicate a fenced log across availability zones (or write directly to object storage in stateless profiles), while any PaaS object store (AWS S3, Azure Blob, GCS, Cloudflare R2, MinIO/S3-compatible, or local filesystem) serves as configuration master, cold tier, and archive. The commit log is also the change feed.

## Engineering Invariants

1. **Strict substrate isolation (enforced by workspace graph):**
   - Engine crates (`strata-keys`, `strata-node`, and future protocol/store/feed modules) depend **only** on `strata-substrate` traits and types — never on `object_store`, cloud SDKs, HTTP status codes, or `strata-host` / `strata-cloud`.
   - Only `strata-cloud` depends on `object_store` (behind provider feature flags: `s3`, `azure`, `gcs`, `s3-compatible`).
   - Only `strata-server` (composition root) and `strata-cli` depend on `strata-cloud` or `strata-host`.
   - `strata-sim` depends on `strata-substrate` and `strata-node`, never on `strata-host` or `strata-cloud`.
2. **Deterministic engine crates:**
   - All engine logic must be generic over `E: Env` with zero ambient wall clocks (`std::time::Instant` / `SystemTime`), zero OS randomness, and deterministic map iteration (`BTreeMap`/`BTreeSet` over `HashMap`/`HashSet` whenever order affects outputs or state transitions).
   - Every `tokio::select!` in engine/sim code must start with `biased;`.
3. **Strict Rust build hygiene:**
   - Rust Edition 2024, `unsafe_code = "forbid"` workspace-wide.
   - Workspace Clippy lints enforce `clippy::all`, `clippy::pedantic`, and `clippy::cognitive_complexity` (`-D warnings`).
   - Use typed `thiserror` errors in library crates; `anyhow` only in binaries (`strata-server`, `strata-cli`). Avoid `unwrap()` / `expect()` in production paths.
   - Keep every source file under 500 lines (`./scripts/check-file-sizes.sh`) by decomposing cleanly by responsibility.
4. **Deterministic, flake-free tests:**
   - Never sleep-then-assert on async state; synchronize via channels, `Notify`, or bounded predicate polling.
   - Use unique `tempfile::TempDir` directories per test and never rely on shared external state in unit tests.
5. **Keep docs in sync:**
   - Update `CHANGELOG.md` under `## [Unreleased]` for notable changes.
   - Keep `ROADMAP.md` strictly forward-looking (remove shipped items when moving them to `CHANGELOG.md`).

## Verification Commands

Run before committing or pushing any change:

```bash
./scripts/check-file-sizes.sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
