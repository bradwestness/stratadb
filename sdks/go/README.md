# `github.com/bradwestness/stratadb/sdks/go`

Zero-dependency Go SDK for [StrataDB](https://stratadb.westness.cc) built exclusively on the Go standard library.

## Install

```bash
go get github.com/bradwestness/stratadb/sdks/go@v0.1.0
```

## Features

- **Canonical order-preserving key codec** (`EncodeKeyTuple`, `ExclusivePrefixEnd`, `GenerateUUIDv7`) matching `stratadb-keys` byte-for-bit (`specs/formats.md` §2.2).
- **Connect / HTTP-JSON client** (`Client` backed by `net/http`) with automatic RFC 9562 UUIDv7 write idempotency, retries honoring `retry_after_ms`, `2 MiB` document pre-checks, and fail-closed `UNSPECIFIED` enum handling.
- **Query & naming helpers** (`ParseKeyPattern`, `TranslateFieldName`).
- **Opt-in AES-256-GCM field encryption** (`FieldEncryptor`).
- **Change-feed processor** (`ChangeFeedProcessor`) with single-record poison isolation and dead-letter replay.

## Quick Start

```go
package main

import (
	"context"
	"fmt"
	stratadb "github.com/bradwestness/stratadb/sdks/go"
)

func main() {
	client := stratadb.NewClient(stratadb.ClientConfig{
		BaseURL:   "http://127.0.0.1:8080",
		Namespace: "default",
		Keyspace:  "products",
	})
	_, _ = client.Put(context.Background(), map[string]any{
		"key":           []any{"electronics", "audio", "sku-1"},
		"json":          map[string]any{"title": "Studio Headphones", "price": 299},
		"if_not_exists": true,
	})
	res, _ := client.Get(context.Background(), map[string]any{
		"key": []any{"electronics", "audio", "sku-1"},
	})
	fmt.Println(res.Value)
}
```
