# StrataDB .NET Aspire Catalog Example

A complete distributed .NET 10 + .NET Aspire application showcasing StrataDB's emulator container (`ghcr.io/bradwestness/stratadb-emulator`), `StrataDb.Aspire.Hosting`, `StrataDb.Aspire`, `StrataDb.Client`, and Testcontainers.

## Projects

- **`Catalog.AppHost`** — Wires `builder.AddStrataDb("strata")` with logical keyspaces (`products`, `holds`, `alerts`), clickable **Web Inspector** dashboard link, `/readyz` health check, `Catalog.Api`, and `Catalog.FeedWorker`.
- **`Catalog.Api`** — Minimal API using `builder.AddStrataDbClient("products")` and typed `StrataKeyspace<T>` for hierarchical skip-scan + CEL queries, atomic `Patch` stock reservation (`PreconditionCel: "doc.stock >= qty"`), TTL inventory holds, and `/health`.
- **`Catalog.FeedWorker`** — `BackgroundService` running `LiveChangeFeedProcessor` to emit `low-stock` alerts (`stock <= 5`) and automatically refund reserved stock from `holds` delete / TTL-expiry tombstones (`old_json`).
- **`Catalog.Tests`** — Integration test suite with a reusable **Testcontainers** `StrataEmulatorContainer` fixture.

## Run Locally with .NET Aspire

Requires Docker or Podman running locally:

```bash
dotnet run --project examples/aspire-catalog/Catalog.AppHost
```

Open the Aspire Dashboard URL printed in the console to browse services, traces, and the built-in **Web Inspector** link on the `strata` container.

### Try the API

```bash
# Wildcard skip-scan across all categories for brand "acoustix" under $250
curl "http://localhost:<api-port>/products?pattern=electronics:*:acoustix:*&maxPrice=250&inStockOnly=true"

# Atomically reserve 1 unit (creates a 30s TTL hold; returns 409 Conflict when stock is 0)
curl -X POST http://localhost:<api-port>/products/home/kitchen/brewco/sku-401/reserve \
  -H 'Content-Type: application/json' \
  -d '{"quantity":1,"ttlSeconds":30,"customer":"alice"}'

# Cancel the hold (or wait 30s for TTL expiry) — FeedWorker refunds stock from the tombstone!
curl -X DELETE http://localhost:<api-port>/holds/<hold-id>
curl http://localhost:<api-port>/alerts
```

## Run Tests with Testcontainers

```bash
# Spins up ghcr.io/bradwestness/stratadb-emulator:1.0.0-rc.1 automatically via Testcontainers
STRATA_TESTCONTAINERS=1 dotnet run --project examples/aspire-catalog/Catalog.Tests

# Or point at an already-running local strata-node HTTP gateway
STRATA_TEST_URL=http://127.0.0.1:8080 dotnet run --project examples/aspire-catalog/Catalog.Tests
```

> **Note:** Inside this repository, the example projects use `<ProjectReference>` to `sdks/dotnet/src/` so CI verifies live changes. In a standalone repository, replace those with `<PackageReference Include="StrataDb.Aspire.Hosting" Version="1.0.0-rc.1" />` and `<PackageReference Include="StrataDb.Aspire" Version="1.0.0-rc.1" />`.
