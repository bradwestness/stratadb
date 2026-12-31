package stratadb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSpecDefaultsValidationAndAdvisor(t *testing.T) {
	c := NewClient(ClientConfig{BaseURL: "http://127.0.0.1:8080"})
	if c.operationTimeout != 30*time.Second || c.attemptTimeout != 5*time.Second || c.writeRetryWindow != 4*time.Minute || c.maxRetries != 49 {
		t.Fatalf("unexpected defaults: op=%v attempt=%v write=%v retries=%d", c.operationTimeout, c.attemptTimeout, c.writeRetryWindow, c.maxRetries)
	}
	if _, err := ValidateTTL(500 * time.Millisecond); err == nil {
		t.Fatal("expected sub-second TTL to be rejected")
	}
	if secs, err := ValidateTTL(5 * time.Second); err != nil || secs != 5 {
		t.Fatalf("expected 5s TTL, got %d (%v)", secs, err)
	}
	if _, err := NormalizeKeyComponents([]any{math.NaN()}); err == nil {
		t.Fatal("expected NaN key component to be rejected")
	}
	norm, err := NormalizeKeyComponents([]any{time.Unix(42, 0).UTC()})
	if err != nil {
		t.Fatalf("unexpected normalize error: %v", err)
	}
	tsMap, ok := norm[0].(map[string]any)
	if !ok || tsMap["$ts"] != int64(42_000_000) {
		t.Fatalf("expected $ts=42000000, got %#v", norm[0])
	}
	if err := ValidateBearerToken("bad\ntoken"); err == nil {
		t.Fatal("expected newline in bearer token to be rejected")
	}
	if got := CanonicalDeadLetterKey("p0", 42, 0); got != "dl:p0:42:0" {
		t.Fatalf("unexpected DLQ key %q", got)
	}
	recs := AnalyzeQuery(&QueryMetrics{KeysExamined: 500, DocsReturned: 2, Seeks: 20}, true)
	if len(recs) != 2 {
		t.Fatalf("expected 2 recommendations, got %d", len(recs))
	}
}

func TestCoalesced401ShortTTLBatchScanIndexAndLiveFeed(t *testing.T) {
	var checkpoints atomic.Int32
	var deadLetters atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer jwt-v2" {
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("expired non-json"))
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/strata.v1.StrataAdmin/Health":
			_ = json.NewEncoder(w).Encode(map[string]any{"node_id": "n1", "ready": true})
		case "/strata.v1.StrataAdmin/DescribeKeyspace":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"spec": map[string]any{
					"indexes": []any{
						map[string]any{"name": "by_cat", "state": 2},
						map[string]any{"name": "building_idx", "state": 1},
					},
				},
			})
		case "/strata.v1.StrataData/Batch":
			_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{map[string]any{"version": map[string]any{"epoch": 1, "position": 10}}}})
		case "/strata.v1.StrataData/Scan":
			ks, _ := body["keyspace"].(map[string]any)
			if ks["keyspace"] == "products.by_cat" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"documents": []any{
						map[string]any{
							"key":     []any{"cat", "a"},
							"json":    map[string]any{"sourceKey": []any{"a"}, "sourceVersion": 10},
							"version": map[string]any{"epoch": 1, "position": 1},
						},
						map[string]any{
							"key":     []any{"cat", "stale"},
							"json":    map[string]any{"sourceKey": []any{"stale"}, "sourceVersion": 9},
							"version": map[string]any{"epoch": 1, "position": 2},
						},
					},
				})
				return
			}
			if body["page_token"] == "p2" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"documents": []any{map[string]any{"key": []any{"b"}, "json": map[string]any{"name": "B"}, "version": map[string]any{"epoch": 1, "position": 11}}},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"documents":       []any{map[string]any{"key": []any{"a"}, "json": map[string]any{"name": "A"}, "version": map[string]any{"epoch": 1, "position": 10}}},
				"next_page_token": "p2",
				"metrics":         map[string]any{"keys_examined": 200, "docs_returned": 1, "seeks": 2},
			})
		case "/strata.v1.StrataData/GetMany":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"request_index": 0,
						"document":      map[string]any{"key": []any{"a"}, "json": map[string]any{"name": "A"}, "version": map[string]any{"epoch": 1, "position": 10}},
					},
					map[string]any{
						"request_index": 1,
						"document":      map[string]any{"key": []any{"stale"}, "json": map[string]any{"name": "Stale"}, "version": map[string]any{"epoch": 1, "position": 12}},
					},
				},
			})
		case "/strata.v1.StrataAdmin/EnsureConsumer":
			_ = json.NewEncoder(w).Encode(map[string]any{"deadletter_keyspace": "products.deadletter.cg_go"})
		case "/strata.v1.StrataFeed/Subscribe":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{"type": "change", "cursor": map[string]any{"partition_id": "p0", "epoch": 1, "position": 1}, "key": []any{"ok"}, "payload": map[string]any{}},
					map[string]any{"type": "change", "cursor": map[string]any{"partition_id": "p0", "epoch": 1, "position": 2}, "key": []any{"poison"}, "payload": map[string]any{}},
				},
			})
		case "/strata.v1.StrataData/Put":
			deadLetters.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"version": map[string]any{"epoch": 1, "position": 99}})
		case "/strata.v1.StrataFeed/Checkpoint":
			checkpoints.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	var tokenCalls atomic.Int32
	client := NewClient(ClientConfig{
		BaseURL:                srv.URL,
		ValidateOnStart:        true,
		PreRegisteredKeyspaces: []string{"products"},
		TokenProvider: func(_ context.Context, force bool) (AccessToken, error) {
			n := tokenCalls.Add(1)
			tok := "jwt-v2"
			if n == 1 && !force {
				tok = "jwt-v1-stale"
			}
			return AccessToken{Token: tok, ExpiresAt: time.Now().Add(time.Hour)}, nil
		},
	})
	ctx := context.Background()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if _, err := client.Health(ctx); err != nil {
			t.Errorf("health failed: %v", err)
		}
	}()
	go func() {
		defer wg.Done()
		if _, err := client.DescribeKeyspace(ctx, "default", "products"); err != nil {
			t.Errorf("describe failed: %v", err)
		}
	}()
	wg.Wait()
	if got := tokenCalls.Load(); got != 2 {
		t.Fatalf("expected 2 token provider calls (initial + 1 coalesced 401 refresh), got %d", got)
	}

	// Short-TTL direct reuse (< 5 min default refreshAhead)
	var shortCalls atomic.Int32
	shortClient := NewClient(ClientConfig{
		BaseURL: srv.URL,
		TokenProvider: func(_ context.Context, force bool) (AccessToken, error) {
			shortCalls.Add(1)
			tok := "jwt-v1-stale"
			if force {
				tok = "jwt-v2"
			}
			return AccessToken{Token: tok, ExpiresAt: time.Now().Add(30 * time.Second)}, nil
		},
	})
	if _, err := shortClient.Health(ctx); err != nil {
		t.Fatalf("short-TTL health failed: %v", err)
	}
	if got := shortCalls.Load(); got != 2 {
		t.Fatalf("expected 2 short-TTL calls, got %d", got)
	}

	if err := client.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	type item struct {
		Name string `json:"name"`
	}
	ks := OpenKeyspace[item](client, "default", "products")
	if _, err := ks.Batch(ctx, []map[string]any{{"op": "put", "key": []any{"a"}, "json": map[string]any{"name": "A"}}}); err != nil {
		t.Fatalf("Batch failed: %v", err)
	}

	var names []string
	for doc, err := range ks.ScanIter(ctx, "*", WithFilterCEL("true"), WithIncludeMetrics()) {
		if err != nil {
			t.Fatalf("ScanIter failed: %v", err)
		}
		names = append(names, doc.Value.Name)
	}
	if len(names) != 2 || names[0] != "A" || names[1] != "B" {
		t.Fatalf("expected [A B], got %v", names)
	}

	idxDocs, err := ks.IndexScan(ctx, "by_cat", "cat:*", IndexScanOptions{})
	if err != nil || len(idxDocs) != 1 || idxDocs[0].Value.Name != "A" {
		t.Fatalf("IndexScan failed: %v %#v", err, idxDocs)
	}
	if _, err := ks.IndexScan(ctx, "building_idx", "*", IndexScanOptions{}); err == nil {
		t.Fatal("expected BUILDING index to be rejected without AllowPartial")
	}

	proc := NewLiveChangeFeedProcessor(client, "cg_go", "default", "products", "DeadLetter", 2, nil)
	if _, err := proc.Start(ctx, "go-test"); err != nil {
		t.Fatalf("proc.Start failed: %v", err)
	}
	out, err := proc.PollAndProcess(ctx, func(rec FeedRecord) error {
		if rec.Position == 2 {
			return errors.New("boom")
		}
		return nil
	}, false, 100)
	if err != nil || out.Processed != 1 || len(out.DeadLettered) != 1 {
		t.Fatalf("unexpected feed outcome: %+v err=%v", out, err)
	}
	if deadLetters.Load() != 1 || checkpoints.Load() != 1 {
		t.Fatalf("expected 1 DLQ write and 1 checkpoint, got dl=%d cp=%d", deadLetters.Load(), checkpoints.Load())
	}

	_ = client.Close()
	if _, err := client.Health(ctx); err == nil {
		t.Fatal("expected closed client to reject calls")
	}
}

func TestZonePreferredEventualRoutingAndFallback(t *testing.T) {
	r := newRoutingState("http://127.0.0.1:9000", nil, "az-b")
	r.updateRoutes("default/catalog", map[string]any{
		"partitions": []any{
			map[string]any{
				"partition_id":  "p1",
				"owner_addr":    "http://127.0.0.1:9001",
				"owner_zone":    "az-a",
				"replica_addrs": []any{"http://127.0.0.1:9001", "http://127.0.0.1:9002"},
				"replica_zones": []any{"az-a", "az-b"},
			},
		},
	})
	if got := r.selectEndpoint("default/catalog", "", true); got != "http://127.0.0.1:9002" {
		t.Fatalf("expected az-b warm follower, got %q", got)
	}
	if got := r.selectEndpoint("default/catalog", "", false); got != "http://127.0.0.1:9001" {
		t.Fatalf("expected owner for linearizable read, got %q", got)
	}
	if got := r.selectFallbackEndpoint("default/catalog", "", "http://127.0.0.1:9002"); got != "http://127.0.0.1:9001" {
		t.Fatalf("expected owner fallback, got %q", got)
	}
}
