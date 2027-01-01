package stratadbconnect

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// RP-03: Default idempotency_key must not deduplicate A->B->A writes or repeat deletes.
func TestOutputDefaultIdempotencyKeysAreUniqueForABAWritesAndDeletes(t *testing.T) {
	var (
		mu      sync.Mutex
		putKeys []string
		delKeys []string
		batKeys []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		idem, _ := body["idempotency_key"].(string)
		mu.Lock()
		switch r.URL.Path {
		case "/strata.v1.StrataData/Put":
			putKeys = append(putKeys, idem)
		case "/strata.v1.StrataData/Delete":
			delKeys = append(delKeys, idem)
		case "/strata.v1.StrataData/Batch":
			batKeys = append(batKeys, idem)
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	}))
	defer srv.Close()

	out := mustBuildOutput(t, `
endpoint: "`+srv.URL+`"
operation: auto
key_components:
  - "acme"
  - "flag-1"
`)
	ctx := context.Background()
	if err := out.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer out.Close(ctx)

	for _, body := range []string{`{"enabled":true}`, `{"enabled":false}`, `{"enabled":true}`} {
		if err := out.WriteBatch(ctx, service.MessageBatch{service.NewMessage([]byte(body))}); err != nil {
			t.Fatalf("WriteBatch put: %v", err)
		}
	}
	for range 2 {
		if err := out.WriteBatch(ctx, service.MessageBatch{service.NewMessage([]byte(`null`))}); err != nil {
			t.Fatalf("WriteBatch delete: %v", err)
		}
	}
	for range 2 {
		b := service.MessageBatch{
			service.NewMessage([]byte(`{"enabled":true}`)),
			service.NewMessage([]byte(`{"enabled":false}`)),
		}
		if err := out.WriteBatch(ctx, b); err != nil {
			t.Fatalf("WriteBatch multi: %v", err)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(putKeys) != 3 || putKeys[0] == "" || putKeys[0] == putKeys[2] {
		t.Fatalf("expected distinct non-empty UUIDv7 keys for A->B->A puts, got %v", putKeys)
	}
	if len(delKeys) != 2 || delKeys[0] == "" || delKeys[0] == delKeys[1] {
		t.Fatalf("expected distinct non-empty UUIDv7 keys for repeat deletes, got %v", delKeys)
	}
	if len(batKeys) != 2 || batKeys[0] == "" || batKeys[0] == batKeys[1] {
		t.Fatalf("expected distinct non-empty UUIDv7 keys for repeat batches, got %v", batKeys)
	}
}

// RP-07: Close must not block on slow Connect RPCs, must wake allBusy ReadBatch, and stale acks must not clobber reconnects.
func TestCloseDoesNotBlockOnConnectAndFencesStaleAcks(t *testing.T) {
	inConnect := make(chan struct{})
	releaseConnect := make(chan struct{})
	var blockFirst atomic.Bool
	blockFirst.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/strata.v1.StrataAdmin/EnsureConsumer":
			if blockFirst.CompareAndSwap(true, false) {
				close(inConnect)
				<-releaseConnect
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"created": true})
		case "/strata.v1.StrataAdmin/GetRouting":
			_ = json.NewEncoder(w).Encode(map[string]any{"partitions": []map[string]any{{"partition_id": "p0"}}})
		case "/strata.v1.StrataFeed/GetCheckpoints":
			_ = json.NewEncoder(w).Encode(map[string]any{"cursors": []any{}})
		case "/strata.v1.StrataFeed/Subscribe":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"type":    "change",
						"cursor":  map[string]any{"partition_id": "p0", "epoch": 1, "position": 1},
						"key":     []any{"k1"},
						"kind":    "upsert",
						"payload": map[string]any{"new_json": map[string]any{"v": 1}},
					},
				},
				"safe_cursors": []map[string]any{{"partition_id": "p0", "epoch": 1, "position": 1}},
			})
		case "/strata.v1.StrataFeed/Checkpoint":
			_ = json.NewEncoder(w).Encode(map[string]any{"updated_count": 1})
		}
	}))
	defer srv.Close()

	in := mustBuildInput(t, `
endpoint: "`+srv.URL+`"
consumer_group: rp07_test
start_from: earliest
poll_interval: 50ms
`)
	connectErrCh := make(chan error, 1)
	go func() { connectErrCh <- in.Connect(context.Background()) }()

	<-inConnect
	closeDone := make(chan error, 1)
	go func() { closeDone <- in.Close(context.Background()) }()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close err: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(releaseConnect)
		t.Fatal("Close blocked while Connect was waiting on network RPC")
	}
	close(releaseConnect)
	if err := <-connectErrCh; !errors.Is(err, service.ErrNotConnected) {
		t.Fatalf("expected raced Connect to return ErrNotConnected, got %v", err)
	}

	ctx := context.Background()
	if err := in.Connect(ctx); err != nil {
		t.Fatalf("reconnect 1: %v", err)
	}
	_, ack1, err := in.ReadBatch(ctx)
	if err != nil {
		t.Fatalf("ReadBatch B1: %v", err)
	}

	allBusyErr := make(chan error, 1)
	go func() {
		_, _, rErr := in.ReadBatch(ctx)
		allBusyErr <- rErr
	}()
	runtime.Gosched()
	_ = in.Close(ctx)
	select {
	case rErr := <-allBusyErr:
		if !errors.Is(rErr, service.ErrNotConnected) {
			t.Fatalf("expected ErrNotConnected waking allBusy ReadBatch, got %v", rErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not wake allBusy ReadBatch")
	}

	if err := in.Connect(ctx); err != nil {
		t.Fatalf("reconnect 2: %v", err)
	}
	defer in.Close(ctx)
	_, ack2, err := in.ReadBatch(ctx)
	if err != nil {
		t.Fatalf("ReadBatch B2: %v", err)
	}
	// Late ack1 from previous connection must NOT delete B2's inFlight token.
	_ = ack1(ctx, nil)
	in.mu.Lock()
	tokenAfterStale := in.inFlight["p0"]
	in.mu.Unlock()
	if tokenAfterStale == 0 {
		t.Fatal("stale ack from previous connection cleared new connection's inFlight entry")
	}
	if err := ack2(ctx, nil); err != nil {
		t.Fatalf("ack2 first call: %v", err)
	}
	if err := ack2(ctx, nil); err != nil {
		t.Fatalf("ack2 second call: %v", err)
	}
}
