# `StrataDb.Client`

Zero-dependency .NET client SDK for [StrataDB](https://stratadb.westness.cc).

## Features

- **Canonical order-preserving key codec** (`StrataKeyCodec.EncodeTuple`, `ExclusivePrefixEnd`, `GenerateUuidV7`) matching `stratadb-keys` byte-for-bit using RFC 9562 big-endian `Guid.TryWriteBytes(..., bigEndian: true)` (`specs/formats.md` §2.2).
- **Connect / HTTP-JSON client** (`StrataClient`) with automatic RFC 9562 UUIDv7 write idempotency, retries honoring `retry_after_ms`, `2 MiB` document pre-checks, and fail-closed `UNSPECIFIED` enum handling.
- **Query & naming helpers** (`KeyPatternParser.ParseKeyPattern`, `TranslateFieldName`).
- **Opt-in AES-256-GCM field encryption** (`FieldEncryptor`).
- **Change-feed processor** (`ChangeFeedProcessor`) with single-record poison isolation and dead-letter replay.

## Quick Start

```csharp
using System.Text.Json.Nodes;
using StrataDb.Client;

using var client = new StrataClient("http://127.0.0.1:8080", @namespace: "default", keyspace: "products");

await client.PutAsync(new JsonObject
{
    ["key"] = new JsonArray("electronics", "audio", "sku-1"),
    ["json"] = new JsonObject { ["title"] = "Studio Headphones", ["price"] = 299 },
    ["if_not_exists"] = true,
});

var result = await client.GetAsync(new JsonObject
{
    ["key"] = new JsonArray("electronics", "audio", "sku-1"),
});
Console.WriteLine(result.Value.GetRawText());
```
