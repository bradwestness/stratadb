# `stratadb-client`

Zero-dependency Python SDK for [StrataDB](https://stratadb.westness.cc) using only the Python standard library.

## Features

- **Canonical order-preserving key codec** (`encode_key_tuple`, `exclusive_prefix_end`, `generate_uuidv7`) matching `stratadb-keys` byte-for-bit (`specs/formats.md` §2.2).
- **Connect / HTTP-JSON client** (`StrataClient`) with automatic RFC 9562 UUIDv7 write idempotency, retries honoring `retry_after_ms`, `2 MiB` document pre-checks, and fail-closed `UNSPECIFIED` enum handling.
- **Query & naming helpers** (`parse_key_pattern`, `translate_field_name`).
- **Opt-in authenticated client-side field encryption** (`FieldEncryptor`).
- **Change-feed processor** (`ChangeFeedProcessor`) with single-record poison isolation and dead-letter replay.

## Quick Start

```python
from stratadb import StrataClient

client = StrataClient(
    "http://127.0.0.1:8080",
    namespace="default",
    keyspace="products",
)

client.put({
    "key": ["electronics", "audio", "sku-1"],
    "json": {"title": "Studio Headphones", "price": 299},
    "if_not_exists": True,
})

result = client.get({"key": ["electronics", "audio", "sku-1"]})
print(result.value)
```
