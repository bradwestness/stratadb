# `@bradwestness/stratadb-client`

Zero-dependency TypeScript / JavaScript SDK for [StrataDB](https://stratadb.westness.cc) targeting Deno, Node.js, Bun, and edge runtimes via JSR.

## Features

- **Canonical order-preserving key codec** (`encodeKeyTuple`, `exclusivePrefixEnd`, `generateUuidV7`) matching `stratadb-keys` byte-for-bit (`specs/formats.md` §2.2).
- **Connect / HTTP-JSON client** (`StrataClient`) with automatic RFC 9562 UUIDv7 write idempotency, retries honoring `retry_after_ms`, `2 MiB` document pre-checks, and fail-closed `UNSPECIFIED` enum handling.
- **Query & naming helpers** (`parseKeyPattern`, `translateFieldName`).
- **Opt-in AES-256-GCM field encryption** (`FieldEncryptor` via standard Web Crypto API).
- **Change-feed processor** (`ChangeFeedProcessor`) with single-record poison isolation and dead-letter replay.

## Quick Start

```ts
import { StrataClient } from "@bradwestness/stratadb-client";

const client = new StrataClient({
  baseUrl: "http://127.0.0.1:8080",
  namespace: "default",
  keyspace: "products",
});

await client.put({
  key: ["electronics", "audio", "sku-1"],
  json: { title: "Studio Headphones", price: 299 },
  if_not_exists: true,
});

const { value } = await client.get({
  key: ["electronics", "audio", "sku-1"],
});
console.log(value);
```
