# `cc.westness:stratadb-client` (Java 21+ / Kotlin)

Zero-dependency Java 21+ and Kotlin SDK for [StrataDB](https://stratadb.westness.cc), published to GitHub Packages Maven Registry.

## Features

- **Strongly-typed `StrataKeyspace<T>`** with a zero-dependency built-in Java 21 `record` codec (`DocumentCodec.forRecord(...)`) plus pluggable `DocumentCodec<T>` for Jackson / `kotlinx.serialization`.
- **Automatic OIDC/JWT `TokenProvider`** with synchronized token caching, proactive expiry refresh, and automatic 1-time forced refresh retry on HTTP `401 Unauthenticated`.
- **Canonical order-preserving key codec** (`StrataKeyCodec.encodeTuple`, `exclusivePrefixEnd`, `generateUuidV7`) matching `stratadb-keys` byte-for-bit (`specs/formats.md` §2.2).
- **Typed `PatchOp` factories**, AES-256-GCM `FieldEncryptor`, and `ChangeFeedProcessor` with poison isolation & DLQ replay.

## Quick Start

```java
import io.stratadb.client.StrataClient;
import io.stratadb.client.StrataKeyspace;
import io.stratadb.client.TokenProvider;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

record Product(String title, int price, int stock) {}

try (var client = new StrataClient(
        "http://127.0.0.1:8080",
        "default",
        "products",
        3,
        null,
        forceRefresh -> TokenProvider.AccessToken.of(fetchJwt(forceRefresh), Instant.now().plusSeconds(1800)),
        Duration.ofSeconds(60))) {
    var products = client.keyspace("products", Product.class);
    var key = StrataKeyspace.StrataKey.of("electronics", "audio", "sku-1");

    products.put(key, new Product("Studio Headphones", 299, 12), StrataKeyspace.PutOptions.ifNotExistsOnly());
    products.get(key).ifPresent(doc -> System.out.println(doc.value().title()));
    products.patch(key, List.of(StrataKeyspace.PatchOp.increment("/stock", -1)));
}
```
