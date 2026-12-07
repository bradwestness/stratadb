# Changelog

All notable changes to StrataDB will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added
- Initial cloud-agnostic Rust workspace (`strata-substrate`, `strata-keys`, `strata-host`, `strata-cloud`, `strata-node`, `strata-sim`, `strata-server`, `strata-cli`).
- Pluggable storage seam traits (`ObjectStore`, `LogDevice`, `Transport`, `Clock`, `Env`), in-memory adapters, and executable `testkit` capability conformance suite (`OS1`–`OS11`, `LD1`–`LD4`, `CK1`–`CK3`).
- Order-preserving hierarchical tuple key encoder, range/exclusive-end helpers, transaction-group prefixes, and wildcard skip-scan range planner in `strata-keys`.
- Local `FilesystemObjectStore` (create-only and atomic CAS conditional updates) passing `OS1`–`OS11`, plus `SystemClock` in `strata-host`.
- Multi-cloud `strata-cloud` object-store adapter layer wrapping `object_store` behind provider feature flags (`s3`, `azure`, `gcs`, `s3-compatible`).
- `strata-cli check-substrate` command to certify any configured object store against the `OS1`–`OS11` capability contract.
- Core architecture, design, multi-cloud substrate, simulation, and querying documentation.
