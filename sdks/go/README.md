# `github.com/bradwestness/stratadb/sdks/go`

Zero-dependency Go SDK for [StrataDB](https://stratadb.westness.cc) built exclusively on the Go standard library.

## Install

```bash
go get github.com/bradwestness/stratadb/sdks/go@v1.0.0-rc.1
```

## Features

- **Strongly-typed generic `Keyspace[T]`** (`OpenKeyspace[T]`) using `encoding/json` or a custom `Codec[T]`, idiomatic functional options (`WithIfNotExists`, `WithFilterCEL`, `WithLimit`), typed `PatchOp` builders, and Go 1.24 `ScanIter` (`iter.Seq2[Document[T], error]`).
- **Automatic OIDC/JWT `TokenProvider`** with mutex-guarded caching, proactive expiry refresh, and automatic 1-time forced refresh retry on HTTP `401 Unauthenticated`.
- **Canonical order-preserving key codec** (`EncodeKeyTuple`, `ExclusivePrefixEnd`, `GenerateUUIDv7`) matching `stratadb-keys` byte-for-bit (`specs/formats.md` §2.2).
- **Opt-in AES-256-GCM field encryption** (`FieldEncryptor`) and **`ChangeFeedProcessor`** with poison isolation and DLQ replay.

## Quick Start

```go
package main

import (
	"context"
	"fmt"
	"time"
	stratadb "github.com/bradwestness/stratadb/sdks/go"
)

type Product struct {
	Title string `json:"title"`
	Price int    `json:"price"`
	Stock int    `json:"stock"`
}

func main() {
	ctx := context.Background()
	client := stratadb.NewClient(stratadb.ClientConfig{
		BaseURL:   "http://127.0.0.1:8080",
		Namespace: "default",
		Keyspace:  "products",
		TokenProvider: func(ctx context.Context, forceRefresh bool) (stratadb.AccessToken, error) {
			return stratadb.AccessToken{Token: fetchJWT(ctx, forceRefresh), ExpiresAt: time.Now().Add(30 * time.Minute)}, nil
		},
	})

	products := stratadb.OpenKeyspace[Product](client, "default", "products")
	key := stratadb.Key("electronics", "audio", "sku-1")

	_, _ = products.Put(ctx, key, Product{Title: "Studio Headphones", Price: 299, Stock: 12}, stratadb.WithIfNotExists())
	doc, _ := products.Get(ctx, key)
	fmt.Println(doc.Value.Title)

	_, _ = products.Patch(ctx, key, []map[string]any{stratadb.PatchIncrement("/stock", -1)})
	for item, err := range products.ScanIter(ctx, "electronics:*", stratadb.WithFilterCEL("doc.price < 500")) {
		if err == nil {
			fmt.Println(item.Value)
		}
	}
}
```
