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
- Multi-cloud `strata-cloud` object-store adapter layer wrapping `object_store` behind provider feature flags (`s3`, `azure`, `gcs`, `s3-compatible`).
- `strata-cli check-substrate` and `strata-cli init` commands with `--store` / `STRATA_STORE_URL` URI support (`file://`, `memory://`, `s3://`, `gs://`, `az://`) to certify object stores against `OS1`–`OS11`, initialize cluster generation markers, and emit `strata.toml`.
- Zero-config `strata-node dev` mode and `STRATA_STORE_URL` startup support in `strata-server`.
- Core architecture, design, deployment, multi-cloud substrate, simulation, and querying documentation.
- Project site (`site/`), brand assets (`assets/`), GitHub Pages + Rust API docs deployment (`stratadb.westness.cc`), and automated GitHub Wiki sync from `docs/`.
