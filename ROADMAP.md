# StrataDB Roadmap

Strictly forward-looking plan organized in **Now / Next / Later** order for an iterative, simulation-first build. Completed milestones move to [CHANGELOG.md](CHANGELOG.md). Authoritative engineering contracts live in [specs/](specs/README.md).

## Now — Phase 7: Multi-Language SDKs, Conformance Harness & Developer Tooling

- **Phase 7 — Multi-language SDKs, conformance harness & developer tooling** ([specs/client-behavior.md](specs/client-behavior.md), [specs/conformance.md](specs/conformance.md))
  - Build the Rust conformance orchestrator, fault-injecting gRPC proxy, `TestControl` (`test-hooks`), and `KY`–`TP` YAML scenarios.
  - Ship first-class **Rust** (`strata-client`), **TypeScript** (Node/Deno/Bun/edge), **Go**, **Python**, **C# (.NET)**, and **Java/Kotlin** SDKs with full processor, `PoisonChange`/dead-letter replay, and opt-in client-side field encryption, verified against the conformance suite.
  - Expose Connect / gRPC-Web (plus HTTP/JSON + SSE gateway) on `strata-server`, one-command local multi-node orchestration (`strata-cli local up --nodes 2`), embedded in-process `object`-profile Rust mode, JSON-lines `strata-cli` inspector, and an optional lightweight web/editor inspector.

---

## Next — Exploratory Query Extensions

- Explore live queries (`Watch` with `ENTERED`/`UPDATED`/`LEFT`), time-travel `as_of` / `History` reads, and aggregate pushdown.

---

## Later — Ecosystem & Multi-Region Extensions

- Cloud KMS provider adapter crates (AWS KMS, GCP Cloud KMS, Azure Key Vault, HashiCorp Vault) implementing `strata_node::security::KeyManagementService`.
- Active-passive automated DR failover orchestration and cross-region read replicas.
