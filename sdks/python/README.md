# `stratadb-client`

Zero-dependency Python SDK for [StrataDB](https://stratadb.westness.cc) using only the Python standard library.

## Features

- **Strongly-typed `Keyspace[T]`** with automatic stdlib `@dataclass` serialization/hydration plus custom `serializer` / `deserializer` hooks (Pydantic, attrs, or plain dicts).
- **Automatic OIDC/JWT `TokenProvider`** with thread-safe single-flight caching, proactive expiry refresh, and automatic 1-time forced refresh retry on HTTP `401 Unauthenticated`.
- **Canonical order-preserving key codec** (`encode_key_tuple`, `exclusive_prefix_end`, `generate_uuidv7`) matching `stratadb-keys` byte-for-bit (`specs/formats.md` §2.2).
- **Typed `PatchOp` builders**, authenticated client-side `FieldEncryptor`, and `ChangeFeedProcessor` with poison isolation & DLQ replay.

## Quick Start

```python
import time
from dataclasses import dataclass
from stratadb import AccessToken, PatchOp, StrataClient

@dataclass
class Product:
    title: str
    price: int
    stock: int

with StrataClient(
    "http://127.0.0.1:8080",
    namespace="default",
    keyspace="products",
    token_provider=lambda force_refresh: AccessToken(
        fetch_jwt(force_refresh), expires_at=time.time() + 1800
    ),
) as client:
    products = client.keyspace("products", model=Product)
    key = ["electronics", "audio", "sku-1"]

    products.put(key, Product("Studio Headphones", 299, 12), if_not_exists=True)
    doc = products.get(key)
    print(doc.value.title if doc else None)

    products.patch(key, [PatchOp.increment("/stock", -1)])
    for item in products.scan("electronics:*", filter_cel="doc.price < 500"):
        print(item.value)
```
