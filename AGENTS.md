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
   - Run `./scripts/check-code-quality.sh`. CI enforces at most 500 lines per source file, including test and site sources, and cyclomatic complexity at most 15 per Rust function or method. The gate counts control flow in closures and async blocks toward the enclosing function.
   - Decompose large or complex types into composable components with one responsibility each. Extract focused types or services that own their state, and put decision logic in independently testable functions. Compose these components through small interfaces. Split modules along those boundaries. Moving methods into more files or adding lint suppressions does not simplify a type.
   - The baseline records existing violations. Reduce or remove an entry whenever its code gets smaller or simpler. Adding or increasing exceptions is forbidden.
4. **Deterministic, flake-free tests:**
   - Never sleep-then-assert on async state; synchronize via channels, `Notify`, or bounded predicate polling.
   - Use unique `tempfile::TempDir` directories per test and never rely on shared external state in unit tests.
5. **Keep docs in sync:**
   - Update `CHANGELOG.md` under `## [Unreleased]` for notable changes.
   - Keep `ROADMAP.md` strictly forward-looking (remove shipped items when moving them to `CHANGELOG.md`).

## Convergent Adversarial Review (`review-loop`)

Before committing or pushing any non-trivial new feature, storage/journal/codec change, replication/failover/split protocol change, substrate adapter update, or `strata-sim` fault-harness change:

1. **Run the repository's `review-loop` skill** (`.agents/skills/review-loop/SKILL.md` via `run_workflow` using `.agents/skills/review-loop/scripts/review_loop.py` with `Cwd` set to the repository root) scoped to the newly added or modified files (typically 2–18 files, `min_severity="high"`, `max_rounds=4`), using angles tailored to the touched surface:
   - **Durability, Crash Safety & Storage Corruption** (`fdatasync` ordering, torn-tail recovery vs mid-log corruption, atomic rename + dir sync, CRC32C framing, epoch fencing, `OS1`–`OS12` / `LD1`–`LD5`)
   - **Concurrency, Lifecycle & State Races** (lock ordering, group-commit/channel races, shutdown teardown, failover/shrink/regrow/split races, ambiguous writes)
   - **Determinism, Substrate Isolation & Protocol Invariants** (zero ambient clocks/OS RNG in engine/sim, `BTreeMap` over `HashMap`, `biased;` `tokio::select!`, crate boundary isolation, `I1`–`I9`)
   - **Security, Resource Bounds & Error Handling** (bounded allocations on corrupt/untrusted input, path traversal, integer overflow, panics/`unwrap()` in production paths, FD/disk leaks)
2. **Fix every verified `critical`/`high` finding** and add targeted regression tests (unit, integration, or deterministic `strata-sim` seed tests) before committing.
3. **Skip `review-loop` only for trivial changes** (docs-only edits, roadmap/changelog tweaks, single-line typo/copy fixes, or pure dependency version bumps).

## Branch & Pull Request Workflow

All changes MUST land on `main` via short-lived, semantically named Pull Requests—never commit or push directly to `main`, and avoid long-lived version branches:

1. **Always create a semantically named branch off up-to-date `main`:** Use conventional semantic prefixes (`feat/<slug>`, `fix/<slug>`, `refactor/<slug>`, `perf/<slug>`, `chore/<slug>`, or `docs/<slug>`) describing the change (e.g. `feat/formatted-journal`, `fix/recovery-torn-tail`).
2. **Run `review-loop` & all verification gates on the branch** before opening or updating the PR.
3. **Open a Pull Request against `main`** (e.g. via `gh pr create`) with a concise summary, file links, and verification notes.
4. **Wait for the required CI check (`rust`)** to pass, then **squash-merge** into `main` (GitHub automatically deletes the merged remote branch). Immediately afterward, switch back to `main`, pull, run `git fetch --prune` (so stale `origin/<branch>` refs do not linger), and delete the merged local branch (`git branch -D <branch>`). Cut release tags (`vX.Y.Z`) directly on `main` only when ready to ship a release.

## Verification Commands

Run before committing or pushing any change:

```bash
./scripts/check-code-quality.sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace --lib
cargo test --workspace
```
