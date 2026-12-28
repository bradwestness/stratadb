# `@stratadb/client`

Zero-dependency TypeScript / JavaScript SDK for [StrataDB](https://stratadb.westness.cc) targeting Deno, Node.js, Bun, and edge runtimes via JSR.

## Features

- **Strongly-typed generic `Keyspace<T>`** with optional custom `DocumentCodec<T>` (e.g., Zod/Valibot/Date revivers), typed `PatchOp` helpers, `AbortSignal` support, and `AsyncIterable` `scanIter(...)`.
- **Automatic OIDC/JWT `TokenProvider`** with single-flight promise deduplication, proactive expiry refresh, and automatic 1-time forced refresh retry on HTTP `401 Unauthenticated`.
- **Canonical order-preserving key codec** (`encodeKeyTuple`, `exclusivePrefixEnd`, `generateUuidV7`) matching `stratadb-keys` byte-for-bit (`specs/formats.md` §2.2).
- **Opt-in AES-256-GCM field encryption** (`FieldEncryptor` via standard Web Crypto API) and **`ChangeFeedProcessor`** with single-record poison isolation and dead-letter replay.

## Quick Start

```ts
import { PatchOp, StrataClient } from "@stratadb/client";

interface Product {
  title: string;
  price: number;
  stock: number;
}

const client = new StrataClient({
  baseUrl: "http://127.0.0.1:8080",
  namespace: "default",
  keyspace: "products",
  tokenProvider: async ({ forceRefresh }) => ({
    token: await fetchJwt(forceRefresh),
    expiresAtMs: Date.now() + 30 * 60_000,
  }),
});

const products = client.keyspace<Product>("products");
const key = ["electronics", "audio", "sku-1"];

await products.put(key, { title: "Studio Headphones", price: 299, stock: 12 }, {
  ifNotExists: true,
});

const doc = await products.get(key);
console.log(doc?.value.title);

await products.patch(key, [
  PatchOp.set("/title", "Studio Headphones Mk2"),
  PatchOp.increment("/stock", -1),
]);

for await (const item of products.scanIter("electronics:*", { filterCel: "doc.price < 500" })) {
  console.log(item.value.title);
}
```
