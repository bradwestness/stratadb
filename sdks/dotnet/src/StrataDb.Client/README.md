# `StrataDb.Client`

Zero-dependency .NET client SDK for [StrataDB](https://stratadb.westness.cc) with strongly-typed generic keyspaces and customizable `System.Text.Json` serialization (including NativeAOT `JsonTypeInfo<T>` support).

## Features

- **Strongly-typed generic API (`StrataKeyspace<T>`)** powered by `System.Text.Json` with custom `JsonSerializerOptions` and `JsonTypeInfo<T>` source-generator overloads.
- **Canonical order-preserving key codec** (`StrataKeyCodec.EncodeTuple`, `ExclusivePrefixEnd`, `GenerateUuidV7`) matching `stratadb-keys` byte-for-bit using RFC 9562 big-endian `Guid.TryWriteBytes(..., bigEndian: true)` (`specs/formats.md` §2.2).
- **Connect / HTTP-JSON client** (`StrataClient`) with automatic RFC 9562 UUIDv7 write idempotency, retries honoring `retry_after_ms`, `2 MiB` document pre-checks, and fail-closed `UNSPECIFIED` enum handling.
- **Typed `PatchOp` builders**, `ScanAllAsync` (`IAsyncEnumerable<StrataDocument<T>>`), `KeyPatternParser`, `FieldEncryptor` (AES-256-GCM), and `ChangeFeedProcessor` (poison isolation & DLQ replay).

## Quick Start

```csharp
using System.Text.Json;
using StrataDb.Client;

public sealed record Product(string Title, decimal Price, int Stock);

using var client = new StrataClient(new StrataClientOptions
{
    BaseUrl = "http://127.0.0.1:8080",
    DefaultNamespace = "default",
    DefaultKeyspace = "products",
    SerializerOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web),
    // Optional: automatic OIDC/JWT token caching, proactive expiry refresh, and 401 retry:
    TokenProvider = async (forceRefresh, ct) =>
        new AccessToken(await AcquireJwtAsync(forceRefresh, ct), DateTimeOffset.UtcNow.AddMinutes(30)),
});

var products = client.GetKeyspace<Product>("products");
var key = StrataKey.Of("electronics", "audio", "sku-1");

await products.PutAsync(key, new Product("Studio Headphones", 299.00m, 12), new PutOptions
{
    IfNotExists = true,
});

var doc = await products.GetAsync(key);
Console.WriteLine($"{doc?.Value.Title}: ${doc?.Value.Price}");

await products.PatchAsync(key, [
    PatchOp.Set("/title", "Studio Headphones Mk2"),
    PatchOp.Increment("/stock", -1),
]);

await foreach (var item in products.ScanAllAsync("electronics:*", new ScanOptions { FilterCel = "doc.price < 500" }))
{
    Console.WriteLine(item.Value.Title);
}
```

## .NET Aspire & Testcontainers

For local development and integration testing against the lightweight in-memory emulator container (`ghcr.io/bradwestness/stratadb-emulator`), use the companion Aspire packages:

- **`StrataDb.Aspire.Hosting`** — `builder.AddStrataDb("strata")` + `.AddKeyspace("products")` (with `/readyz` health checks, Web Inspector link, and optional `.WithDataVolume()`).
- **`StrataDb.Aspire`** — `builder.AddStrataDbClient("products")` (DI registration, keyed clients, and `IHealthCheck`).

Or spin up the emulator directly in Testcontainers on port `8080` (HTTP/Connect + `/readyz`) and `7000` (gRPC).
