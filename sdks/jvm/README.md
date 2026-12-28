# `cc.westness:stratadb-client` (Java 21+ / Kotlin)

Zero-dependency Java 21+ and Kotlin SDK for [StrataDB](https://stratadb.westness.cc), published to GitHub Packages Maven Registry.

## Features

- **Canonical order-preserving key codec** (`StrataKeyCodec.encodeTuple`, `exclusivePrefixEnd`, `generateUuidV7`) matching `stratadb-keys` byte-for-bit (`specs/formats.md` §2.2).
- **Connect / HTTP-JSON client** (`StrataClient` backed by `java.net.http.HttpClient`) with automatic RFC 9562 UUIDv7 write idempotency, retries honoring `retry_after_ms`, `2 MiB` document pre-checks, and fail-closed `UNSPECIFIED` enum handling.
- **Query & naming helpers** (`KeyPatternParser.parseKeyPattern`, `translateFieldName`).
- **Opt-in AES-256-GCM field encryption** (`FieldEncryptor` via standard JCA).
- **Change-feed processor** (`ChangeFeedProcessor`) with single-record poison isolation and dead-letter replay.

## Quick Start

```java
import io.stratadb.client.StrataClient;
import java.util.List;
import java.util.Map;

var client = new StrataClient("http://127.0.0.1:8080", "default", "products", 3, null);
client.put(Map.of(
    "key", List.of("electronics", "audio", "sku-1"),
    "json", Map.of("title", "Studio Headphones", "price", 299),
    "if_not_exists", true));

var res = client.get(Map.of("key", List.of("electronics", "audio", "sku-1")));
System.out.println(res.value());
```
