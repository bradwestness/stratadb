package stratadb

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestSingleSeedFallbackNextAlternateSeedAndEviction(t *testing.T) {
	const seed = "http://gateway:8080"
	const deadOwner = "http://dead-node:8080"

	r := newRoutingState(seed, nil, "")
	r.updateRoutes("default/default", map[string]any{
		"partitions": []any{
			map[string]any{
				"partition_id": "p0",
				"owner_addr":   deadOwner,
				"replica_addrs": []any{
					deadOwner,
				},
			},
		},
	})

	if got := r.selectEndpoint("default/default", "p0", false); got != deadOwner {
		t.Fatalf("expected cached owner %q, got %q", deadOwner, got)
	}
	if r.recordFailure(deadOwner) {
		t.Fatal("first failure should not trigger failover yet")
	}
	if !r.recordFailure(deadOwner) {
		t.Fatal("second failure on non-seed cached owner should trigger single-seed failover")
	}
	if alt := r.nextAlternateSeed(deadOwner); alt != seed {
		t.Fatalf("expected single-seed fallback to return %q, got %q", seed, alt)
	}
	// Dead owner must have been evicted so subsequent calls do not pick it again.
	if got := r.selectEndpoint("default/default", "p0", false); got != seed {
		t.Fatalf("expected dead owner to be evicted and select seed %q, got %q", seed, got)
	}
	// When already on the only seed, nextAlternateSeed stays on the seed.
	if alt := r.nextAlternateSeed(seed); alt != seed {
		t.Fatalf("expected staying on seed %q, got %q", seed, alt)
	}
}

func TestClientSingleSeedFallbackEndToEnd(t *testing.T) {
	var deadHits atomic.Int32
	deadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		deadHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code":    "Unavailable",
			"reason":  "NODE_DOWN",
			"message": "node unavailable",
		})
	}))
	defer deadSrv.Close()

	var seedGetHits atomic.Int32
	seedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/strata.v1.StrataAdmin/GetRouting":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"routing_version": 1,
				"partitions": []map[string]any{
					{
						"partition_id": "p0",
						"owner_addr":   deadSrv.URL,
					},
				},
			})
		case "/strata.v1.StrataData/Get":
			seedGetHits.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"found":    true,
				"document": map[string]any{"json": map[string]any{"ok": true}},
			})
		default:
			http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer seedSrv.Close()

	client := NewClient(ClientConfig{
		BaseURL:          seedSrv.URL,
		Namespace:        "default",
		Keyspace:         "default",
		OperationTimeout: 5 * time.Second,
		MaxRetries:       6,
	})
	defer client.Close()

	ctx := context.Background()
	if _, err := client.GetRouting(ctx); err != nil {
		t.Fatalf("GetRouting failed: %v", err)
	}
	res, err := client.Get(ctx, map[string]any{"key": []any{"k1"}})
	if err != nil {
		t.Fatalf("expected single-seed fallback to succeed, got err: %v", err)
	}
	if res.Value["found"] != true {
		t.Fatalf("unexpected Get response: %#v", res.Value)
	}
	if deadHits.Load() != 2 {
		t.Fatalf("expected exactly 2 failures on dead owner before fallback, got %d", deadHits.Load())
	}
	if seedGetHits.Load() != 1 {
		t.Fatalf("expected 1 Get hit on seed after fallback, got %d", seedGetHits.Load())
	}

	// Second Get should route straight to seed without hitting deadSrv again.
	if _, err := client.Get(ctx, map[string]any{"key": []any{"k2"}}); err != nil {
		t.Fatalf("second Get failed: %v", err)
	}
	if deadHits.Load() != 2 {
		t.Fatalf("expected dead owner to remain evicted (still 2 hits), got %d", deadHits.Load())
	}
	if seedGetHits.Load() != 2 {
		t.Fatalf("expected 2nd Get to go directly to seed, got %d", seedGetHits.Load())
	}
}
