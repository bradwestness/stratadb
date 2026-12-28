# StrataDB Roadmap

Strictly forward-looking plan organized in **Now / Next / Later** order for an iterative, simulation-first build. Completed milestones move to [CHANGELOG.md](CHANGELOG.md). Authoritative engineering contracts live in [specs/](specs/README.md).

## Now — Exploratory Query Extensions

- Explore live queries (`Watch` with `ENTERED`/`UPDATED`/`LEFT`), time-travel `as_of` / `History` reads, and aggregate pushdown.

---

## Next — Ecosystem & Multi-Region Extensions

- Cloud KMS provider adapter crates (AWS KMS, GCP Cloud KMS, Azure Key Vault, HashiCorp Vault) implementing `strata_node::security::KeyManagementService`.
- Active-passive automated DR failover orchestration and cross-region read replicas.
