package stratadbconnect

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
)

func mustBuildInput(t *testing.T, yamlConf string) *strataInput {
	t.Helper()
	parsed, err := inputConfigSpec().ParseYAML(yamlConf, nil)
	if err != nil {
		t.Fatalf("parse input yaml: %v", err)
	}
	in, err := newStrataInput(parsed, service.MockResources())
	if err != nil {
		t.Fatalf("newStrataInput: %v", err)
	}
	return in.(*strataInput)
}

func mustBuildOutput(t *testing.T, yamlConf string) *strataOutput {
	t.Helper()
	parsed, err := outputConfigSpec().ParseYAML(yamlConf, nil)
	if err != nil {
		t.Fatalf("parse output yaml: %v", err)
	}
	out, _, _, err := newStrataOutput(parsed, service.MockResources())
	if err != nil {
		t.Fatalf("newStrataOutput: %v", err)
	}
	return out.(*strataOutput)
}

// RP-01: Multi-page snapshot_handoff must commit the FIRST page's snapshot_position (not last).
func TestMultiPageSnapshotCommitsFirstPageCutPosition(t *testing.T) {
	var (
		mu             sync.Mutex
		committedPos   uint64
		committedCount int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/strata.v1.StrataAdmin/EnsureConsumer":
			_ = json.NewEncoder(w).Encode(map[string]any{"created": true})
		case "/strata.v1.StrataAdmin/GetRouting":
			_ = json.NewEncoder(w).Encode(map[string]any{"partitions": []map[string]any{{"partition_id": "p0"}}})
		case "/strata.v1.StrataFeed/GetCheckpoints":
			_ = json.NewEncoder(w).Encode(map[string]any{"cursors": []any{}})
		case "/strata.v1.StrataData/Snapshot":
			if resume, _ := body["resume_after"].(string); resume == "" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"documents": []map[string]any{
						{"key": []any{"k1"}, "json": map[string]any{"v": 1}, "version": map[string]any{"epoch": 1, "position": 10}},
					},
					"snapshot_position": map[string]any{"partition_id": "p0", "epoch": 1, "position": 10},
					"resume_after":      "k1",
					"done":              false,
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"documents": []map[string]any{
					{"key": []any{"k2"}, "json": map[string]any{"v": 2}, "version": map[string]any{"epoch": 1, "position": 15}},
				},
				"snapshot_position": map[string]any{"partition_id": "p0", "epoch": 1, "position": 15},
				"done":              true,
			})
		case "/strata.v1.StrataFeed/Checkpoint":
			cursors, _ := body["cursors"].([]any)
			mu.Lock()
			committedCount++
			if len(cursors) > 0 {
				committedPos = toUint64(cursors[0].(map[string]any)["position"])
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"updated_count": 1})
		default:
			http.Error(w, "unexpected "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	in := mustBuildInput(t, `
endpoint: "`+srv.URL+`"
consumer_group: rp01_test
start_from: snapshot_handoff
poll_interval: 10ms
`)
	ctx := context.Background()
	if err := in.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer in.Close(ctx)

	b1, ack1, err := in.ReadBatch(ctx)
	if err != nil || len(b1) != 1 {
		t.Fatalf("page 1: len=%d err=%v", len(b1), err)
	}
	if err := ack1(ctx, nil); err != nil {
		t.Fatalf("ack1: %v", err)
	}
	b2, ack2, err := in.ReadBatch(ctx)
	if err != nil || len(b2) != 1 {
		t.Fatalf("page 2: len=%d err=%v", len(b2), err)
	}
	if err := ack2(ctx, nil); err != nil {
		t.Fatalf("ack2: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if committedCount != 1 || committedPos != 10 {
		t.Fatalf("expected 1 checkpoint at first page cut 10, got count=%d pos=%d", committedCount, committedPos)
	}
}

// RP-02: start_from: latest must anchor once and never send from_latest on idle polls or NACK retries.
func TestStartFromLatestAnchorsOnceAcrossIdlePollsAndNack(t *testing.T) {
	var (
		mu                 sync.Mutex
		sawFromLatest      bool
		snapCalls          int
		subCalls           int
		committedPositions []uint64
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/strata.v1.StrataAdmin/EnsureConsumer":
			_ = json.NewEncoder(w).Encode(map[string]any{"created": true})
		case "/strata.v1.StrataAdmin/GetRouting":
			_ = json.NewEncoder(w).Encode(map[string]any{"partitions": []map[string]any{{"partition_id": "p0"}}})
		case "/strata.v1.StrataFeed/GetCheckpoints":
			_ = json.NewEncoder(w).Encode(map[string]any{"cursors": []any{}})
		case "/strata.v1.StrataData/Snapshot":
			mu.Lock()
			snapCalls++
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"documents":         []any{},
				"snapshot_position": map[string]any{"partition_id": "p0", "epoch": 1, "position": 100},
				"done":              true,
			})
		case "/strata.v1.StrataFeed/Checkpoint":
			cursors, _ := body["cursors"].([]any)
			mu.Lock()
			if len(cursors) > 0 {
				committedPositions = append(committedPositions, toUint64(cursors[0].(map[string]any)["position"]))
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"updated_count": 1})
		case "/strata.v1.StrataFeed/Subscribe":
			mu.Lock()
			if fl, _ := body["from_latest"].(bool); fl {
				sawFromLatest = true
			}
			subCalls++
			call := subCalls
			mu.Unlock()
			if call == 1 {
				_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}, "safe_cursors": []any{}})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"type":    "change",
						"cursor":  map[string]any{"partition_id": "p0", "epoch": 1, "position": 101},
						"key":     []any{"k101"},
						"kind":    "upsert",
						"payload": map[string]any{"new_json": map[string]any{"ok": true}},
					},
				},
				"safe_cursors": []map[string]any{{"partition_id": "p0", "epoch": 1, "position": 101}},
			})
		default:
			http.Error(w, "unexpected "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	in := mustBuildInput(t, `
endpoint: "`+srv.URL+`"
consumer_group: rp02_test
start_from: latest
poll_interval: 10ms
`)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := in.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer in.Close(ctx)

	b1, ack1, err := in.ReadBatch(ctx)
	if err != nil || len(b1) != 1 {
		t.Fatalf("first batch: len=%d err=%v", len(b1), err)
	}
	if err := ack1(ctx, errors.New("downstream failure")); err != nil {
		t.Fatalf("nack returned err: %v", err)
	}
	b2, ack2, err := in.ReadBatch(ctx)
	if err != nil || len(b2) != 1 {
		t.Fatalf("retry batch: len=%d err=%v", len(b2), err)
	}
	if err := ack2(ctx, nil); err != nil {
		t.Fatalf("ack2: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if sawFromLatest {
		t.Fatal("Subscribe must never send from_latest=true after anchoring")
	}
	if snapCalls != 1 {
		t.Fatalf("expected exactly 1 anchor Snapshot call, got %d", snapCalls)
	}
	if len(committedPositions) != 2 || committedPositions[0] != 100 || committedPositions[1] != 101 {
		t.Fatalf("expected checkpoints [100 101], got %v", committedPositions)
	}
}

// RP-04: Idle poll must respect poll_interval instead of self-signaling ackNotify in a hot loop.
func TestIdlePollRespectsPollInterval(t *testing.T) {
	var subCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/strata.v1.StrataAdmin/EnsureConsumer":
			_ = json.NewEncoder(w).Encode(map[string]any{"created": true})
		case "/strata.v1.StrataAdmin/GetRouting":
			_ = json.NewEncoder(w).Encode(map[string]any{"partitions": []map[string]any{{"partition_id": "p0"}}})
		case "/strata.v1.StrataFeed/GetCheckpoints":
			_ = json.NewEncoder(w).Encode(map[string]any{"cursors": []any{}})
		case "/strata.v1.StrataFeed/Subscribe":
			subCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}, "safe_cursors": []any{}})
		default:
			http.Error(w, "unexpected "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	in := mustBuildInput(t, `
endpoint: "`+srv.URL+`"
consumer_group: rp04_test
start_from: earliest
poll_interval: 120ms
`)
	if err := in.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer in.Close(context.Background())

	readCtx, cancel := context.WithTimeout(context.Background(), 260*time.Millisecond)
	defer cancel()
	_, _, err := in.ReadBatch(readCtx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded on idle poll, got %v", err)
	}
	if calls := subCalls.Load(); calls > 4 {
		t.Fatalf("poll_interval defeated: expected <= 4 Subscribe calls in 260ms, got %d", calls)
	}
}

// RP-05: Connect must propagate GetCheckpoints errors rather than swallowing them.
func TestConnectPropagatesGetCheckpointsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/strata.v1.StrataAdmin/EnsureConsumer":
			_ = json.NewEncoder(w).Encode(map[string]any{"created": true})
		case "/strata.v1.StrataAdmin/GetRouting":
			_ = json.NewEncoder(w).Encode(map[string]any{"partitions": []map[string]any{{"partition_id": "p0"}}})
		case "/strata.v1.StrataFeed/GetCheckpoints":
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": "Internal", "message": "store unavailable"})
		default:
			http.Error(w, "unexpected "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	in := mustBuildInput(t, `
endpoint: "`+srv.URL+`"
consumer_group: rp05_test
max_retries: 1
`)
	if err := in.Connect(context.Background()); err == nil {
		t.Fatal("expected Connect to fail when GetCheckpoints returns an error")
	}
}

// RP-06: Explicit empty safe_cursors: [] must not fall back to committing unsafe item positions.
func TestExplicitEmptySafeCursorsDoesNotAdvanceCheckpoint(t *testing.T) {
	var checkpointCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/strata.v1.StrataAdmin/EnsureConsumer":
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
						"cursor":  map[string]any{"partition_id": "p0", "epoch": 1, "position": 7},
						"key":     []any{"k7"},
						"kind":    "upsert",
						"payload": map[string]any{"new_json": map[string]any{"v": 7}},
					},
				},
				"safe_cursors": []any{},
			})
		case "/strata.v1.StrataFeed/Checkpoint":
			checkpointCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"updated_count": 1})
		default:
			http.Error(w, "unexpected "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	in := mustBuildInput(t, `
endpoint: "`+srv.URL+`"
consumer_group: rp06_test
start_from: earliest
`)
	ctx := context.Background()
	if err := in.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer in.Close(ctx)

	b, ack, err := in.ReadBatch(ctx)
	if err != nil || len(b) != 1 {
		t.Fatalf("ReadBatch: len=%d err=%v", len(b), err)
	}
	if err := ack(ctx, nil); err != nil {
		t.Fatalf("ack: %v", err)
	}
	if checkpointCalls.Load() != 0 {
		t.Fatalf("expected 0 checkpoint calls for explicit empty safe_cursors, got %d", checkpointCalls.Load())
	}
}
