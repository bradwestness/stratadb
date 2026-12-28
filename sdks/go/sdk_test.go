package stratadb

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestKeyTupleEncodingVectors(t *testing.T) {
	got, err := EncodeKeyTuple([]KeyElement{
		{Type: "string", Str: "audio"},
		{Type: "int64", Int64: 42},
	})
	if err != nil || hex.EncodeToString(got) != "02617564696f00152a" {
		t.Fatalf("unexpected string+int encoding: %x (err=%v)", got, err)
	}

	got, err = EncodeKeyTuple([]KeyElement{
		{Type: "null"},
		{Type: "bool", Bool: false},
		{Type: "bool", Bool: true},
	})
	if err != nil || hex.EncodeToString(got) != "002627" {
		t.Fatalf("unexpected null+bool encoding: %x (err=%v)", got, err)
	}

	got, err = EncodeKeyTuple([]KeyElement{
		{Type: "bytes", Bytes: []byte{0x01, 0x00, 0x02}},
	})
	if err != nil || hex.EncodeToString(got) != "010100ff0200" {
		t.Fatalf("unexpected escaped bytes encoding: %x (err=%v)", got, err)
	}

	got, err = EncodeKeyTuple([]KeyElement{
		{Type: "int64", Int64: -1},
		{Type: "int64", Int64: 0},
		{Type: "uint64", Uint64: math.MaxUint64},
	})
	if err != nil || hex.EncodeToString(got) != "13fe141dffffffffffffffff" {
		t.Fatalf("unexpected int+uint64 encoding: %x (err=%v)", got, err)
	}

	negZero := math.Copysign(0, -1)
	got, err = EncodeKeyTuple([]KeyElement{{Type: "float64", Float64: negZero}})
	if err != nil || hex.EncodeToString(got) != "218000000000000000" {
		t.Fatalf("unexpected -0.0 encoding: %x (err=%v)", got, err)
	}

	if _, err := EncodeKeyTuple([]KeyElement{{Type: "float64", Float64: math.NaN()}}); err == nil {
		t.Fatalf("expected NaN float key to be rejected")
	}
}

func TestFieldNamingPatternAndUUIDv7(t *testing.T) {
	if got := TranslateFieldName("display_name", "camel_case"); got != "displayName" {
		t.Fatalf("camelCase mismatch: %q", got)
	}
	if got := TranslateFieldName("displayName", "snake_case"); got != "display_name" {
		t.Fatalf("snake_case mismatch: %q", got)
	}
	if got := TranslateFieldName("unit_price_cents", "pascal_case"); got != "UnitPriceCents" {
		t.Fatalf("PascalCase mismatch: %q", got)
	}
	if got := TranslateFieldName("Raw_Key-1", "exact"); got != "Raw_Key-1" {
		t.Fatalf("exact mismatch: %q", got)
	}

	pat, err := ParseKeyPattern("*:audio:my\\:brand:0x0102")
	if err != nil || len(pat) != 4 || !pat[0].Any {
		t.Fatalf("unexpected pattern: %+v (err=%v)", pat, err)
	}

	u1 := GenerateUUIDv7(1735387200000)
	u2 := GenerateUUIDv7(1735387200500)
	if !(u1 < u2) {
		t.Fatalf("expected UUIDv7 lexical ordering: %s >= %s", u1, u2)
	}
}

func TestFieldEncryptorAndChangeFeedProcessor(t *testing.T) {
	rawKey := bytes.Repeat([]byte{7}, 32)
	enc, err := NewFieldEncryptor("kms-go-1", rawKey)
	if err != nil {
		t.Fatalf("NewFieldEncryptor: %v", err)
	}
	env, err := enc.EncryptValue(map[string]string{"secret": "alpha"}, "tenant-1")
	if err != nil {
		t.Fatalf("EncryptValue: %v", err)
	}
	var decoded map[string]string
	if err := enc.DecryptValue(env, "tenant-1", &decoded); err != nil {
		t.Fatalf("DecryptValue: %v", err)
	}
	if decoded["secret"] != "alpha" {
		t.Fatalf("unexpected decrypted value: %+v", decoded)
	}

	proc := NewChangeFeedProcessor("orders", "DeadLetter", 2, nil)
	failSecond := true
	handler := func(rec FeedRecord) error {
		if rec.Position == 2 && failSecond {
			return errors.New("boom")
		}
		return nil
	}
	out, err := proc.ProcessBatch([]FeedRecord{
		{PartitionID: "p0", Position: 1, Key: []any{"a"}},
		{PartitionID: "p0", Position: 2, Key: []any{"b"}},
	}, handler)
	if err != nil || out.Processed != 1 || len(out.DeadLettered) != 1 {
		t.Fatalf("unexpected batch outcome: %+v (err=%v)", out, err)
	}

	failSecond = false
	if replayed := proc.ReplayDeadLetters(handler); replayed != 1 || len(proc.PendingDeadLetters()) != 0 {
		t.Fatalf("unexpected replay result: replayed=%d remaining=%d", replayed, len(proc.PendingDeadLetters()))
	}
}

type testProduct struct {
	Title string `json:"title"`
	Price int    `json:"price"`
}

func TestTypedKeyspaceAndTokenProviderRefresh(t *testing.T) {
	var stored map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") != "Bearer fresh-go" {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": "Unauthenticated", "reason": "EXPIRED", "message": "expired",
			})
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch r.URL.Path {
		case "/strata.v1.StrataData/Put":
			stored, _ = body["json"].(map[string]any)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"version": map[string]any{"epoch": 1, "position": 10}, "deduplicated": false,
			})
		case "/strata.v1.StrataData/Get":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"document": map[string]any{
					"key":     []any{"audio", "sku-1"},
					"json":    stored,
					"version": map[string]any{"epoch": 1, "position": 10},
				},
			})
		case "/strata.v1.StrataData/Patch":
			stored = map[string]any{"title": "Synth", "price": 349}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"version": map[string]any{"epoch": 1, "position": 11},
				"document": map[string]any{
					"key":     []any{"audio", "sku-1"},
					"json":    stored,
					"version": map[string]any{"epoch": 1, "position": 11},
				},
				"deduplicated": false,
			})
		case "/strata.v1.StrataData/Scan":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"documents": []any{
					map[string]any{
						"key":     []any{"audio", "sku-1"},
						"json":    stored,
						"version": map[string]any{"epoch": 1, "position": 11},
					},
				},
				"filter_errors": 0,
			})
		}
	}))
	defer srv.Close()

	calls := 0
	client := NewClient(ClientConfig{
		BaseURL: srv.URL,
		TokenProvider: func(_ context.Context, forceRefresh bool) (AccessToken, error) {
			calls++
			tok := "stale-go"
			if forceRefresh {
				tok = "fresh-go"
			}
			return AccessToken{Token: tok, ExpiresAt: time.Now().Add(time.Hour)}, nil
		},
	})

	ctx := context.Background()
	products := OpenKeyspace[testProduct](client, "default", "products")
	putRes, err := products.Put(ctx, Key("audio", "sku-1"), testProduct{Title: "Synth", Price: 299}, WithIfNotExists())
	if err != nil || putRes.Attempts != 2 || calls != 2 {
		t.Fatalf("expected 401 refresh retry: res=%+v calls=%d err=%v", putRes, calls, err)
	}

	fetched, err := products.Get(ctx, Key("audio", "sku-1"))
	if err != nil || fetched == nil || fetched.Value.Title != "Synth" || calls != 2 {
		t.Fatalf("unexpected typed get: doc=%+v calls=%d err=%v", fetched, calls, err)
	}

	patched, err := products.Patch(ctx, Key("audio", "sku-1"), []map[string]any{PatchIncrement("/price", 50)})
	if err != nil || patched.Document == nil || patched.Document.Value.Price != 349 {
		t.Fatalf("unexpected typed patch: res=%+v err=%v", patched, err)
	}

	count := 0
	for item, err := range products.ScanIter(ctx, "audio:*") {
		if err != nil {
			t.Fatalf("ScanIter error: %v", err)
		}
		if item.Value.Price != 349 {
			t.Fatalf("unexpected ScanIter item: %+v", item)
		}
		count++
	}
	if count != 1 {
		t.Fatalf("expected 1 scanned item, got %d", count)
	}
}
