package stratadbconnect_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"

	_ "github.com/bradwestness/stratadb/connectors/redpanda-connect"
	stratadb "github.com/bradwestness/stratadb/sdks/go"
)

func TestStrataInputSnapshotHandoffAndCheckpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var (
		mu          sync.Mutex
		checkpoints []map[string]any
		subCalls    int
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/strata.v1.StrataAdmin/EnsureConsumer":
			_ = json.NewEncoder(w).Encode(map[string]any{"created": true})
		case "/strata.v1.StrataAdmin/GetRouting":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"routing_version": 1,
				"partitions":      []map[string]any{{"partition_id": "p0"}},
			})
		case "/strata.v1.StrataFeed/GetCheckpoints":
			_ = json.NewEncoder(w).Encode(map[string]any{"cursors": []any{}})
		case "/strata.v1.StrataData/Snapshot":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"documents": []map[string]any{
					{
						"key":               []any{"acme", "ord-1"},
						"json":              map[string]any{"total": 42},
						"version":           map[string]any{"epoch": 1, "position": 2},
						"updated_at_micros": 1000,
					},
				},
				"snapshot_position": map[string]any{"partition_id": "p0", "epoch": 1, "position": 2},
				"done":              true,
			})
		case "/strata.v1.StrataFeed/Subscribe":
			mu.Lock()
			subCalls++
			call := subCalls
			mu.Unlock()
			if call == 1 {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"items": []map[string]any{
						{
							"type":                "change",
							"cursor":              map[string]any{"partition_id": "p0", "epoch": 1, "position": 3},
							"key":                 []any{"acme", "ord-2"},
							"committed_at_micros": 2000,
							"kind":                "upsert",
							"payload":             map[string]any{"new_json": map[string]any{"total": 99}},
						},
					},
					"safe_cursors": []map[string]any{
						{"partition_id": "p0", "epoch": 1, "position": 3},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		case "/strata.v1.StrataFeed/Checkpoint":
			mu.Lock()
			checkpoints = append(checkpoints, body)
			done := len(checkpoints) >= 2
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"updated": true})
			if done {
				cancel()
			}
		default:
			http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	builder := service.NewStreamBuilder()
	if err := builder.AddInputYAML(`
stratadb:
  endpoint: "` + srv.URL + `"
  namespace: storefront
  keyspace: orders
  consumer_group: rp_test
  start_from: snapshot_handoff
  poll_interval: 20ms
`); err != nil {
		t.Fatalf("add input yaml: %v", err)
	}

	var received []map[string]any
	var recvMu sync.Mutex
	if err := builder.AddConsumerFunc(func(_ context.Context, msg *service.Message) error {
		raw, err := msg.AsBytes()
		if err != nil {
			return err
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			return err
		}
		op, _ := msg.MetaGet("strata_op")
		key, _ := msg.MetaGet("strata_key")
		recvMu.Lock()
		received = append(received, map[string]any{"op": op, "key": key, "doc": doc})
		recvMu.Unlock()
		return nil
	}); err != nil {
		t.Fatalf("add consumer: %v", err)
	}

	stream, err := builder.Build()
	if err != nil {
		t.Fatalf("build stream: %v", err)
	}
	_ = stream.Run(ctx)

	recvMu.Lock()
	defer recvMu.Unlock()
	if len(received) != 2 {
		t.Fatalf("expected 2 messages (snapshot + live change), got %d: %#v", len(received), received)
	}
	if received[0]["op"] != "snapshot" || received[0]["key"] != `["acme","ord-1"]` {
		t.Fatalf("unexpected snapshot message: %#v", received[0])
	}
	if received[1]["op"] != "upsert" || received[1]["key"] != `["acme","ord-2"]` {
		t.Fatalf("unexpected live change message: %#v", received[1])
	}
	mu.Lock()
	defer mu.Unlock()
	if len(checkpoints) < 2 {
		t.Fatalf("expected >= 2 durable checkpoints (snapshot + change), got %d", len(checkpoints))
	}
}

func TestStrataOutputBatchPutAndDelete(t *testing.T) {
	var (
		mu       sync.Mutex
		batchReq map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/strata.v1.StrataData/Batch" {
			mu.Lock()
			batchReq = body
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{}})
			return
		}
		http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
	}))
	defer srv.Close()

	builder := service.NewStreamBuilder()
	sendBatch, err := builder.AddBatchProducerFunc()
	if err != nil {
		t.Fatalf("add producer: %v", err)
	}
	if err := builder.AddOutputYAML(`
stratadb:
  endpoint: "` + srv.URL + `"
  namespace: storefront
  keyspace: orders
  operation: auto
  key_components:
    - '${! json("tenant") }'
    - '${! json("id") }'
  ttl_seconds: 3600
`); err != nil {
		t.Fatalf("add output yaml: %v", err)
	}

	stream, err := builder.Build()
	if err != nil {
		t.Fatalf("build stream: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- stream.Run(runCtx)
	}()

	m1 := service.NewMessage([]byte(`{"tenant":"acme","id":"1","total":55}`))
	m2 := service.NewMessage([]byte(`{"tenant":"acme","id":"2"}`))
	m2.MetaSetMut("strata_op", "delete")

	if err := sendBatch(runCtx, service.MessageBatch{m1, m2}); err != nil {
		t.Fatalf("send batch: %v", err)
	}
	cancel()
	<-doneCh

	mu.Lock()
	defer mu.Unlock()
	if batchReq == nil {
		t.Fatal("expected StrataData/Batch request")
	}
	ops, _ := batchReq["ops"].([]any)
	if len(ops) != 2 {
		t.Fatalf("expected 2 batch ops, got %d: %#v", len(ops), batchReq)
	}
	op0 := ops[0].(map[string]any)
	op1 := ops[1].(map[string]any)
	if op0["op"] != "put" || op0["ttl_seconds"] != float64(3600) {
		t.Fatalf("unexpected op0: %#v", op0)
	}
	if op1["op"] != "delete" {
		t.Fatalf("unexpected op1: %#v", op1)
	}
}

func TestStrataInputMultiPageSnapshotEnvelopeAndRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var (
		mu          sync.Mutex
		snapCalls   int
		checkpoints int
		failOnce    = true
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/strata.v1.StrataAdmin/EnsureConsumer":
			_ = json.NewEncoder(w).Encode(map[string]any{"created": true})
		case "/strata.v1.StrataAdmin/GetRouting":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"routing_version": 1,
				"partitions":      []map[string]any{{"partition_id": "p0"}},
			})
		case "/strata.v1.StrataFeed/GetCheckpoints":
			_ = json.NewEncoder(w).Encode(map[string]any{"cursors": []any{}})
		case "/strata.v1.StrataData/Snapshot":
			mu.Lock()
			snapCalls++
			mu.Unlock()
			resume, _ := body["resume_after"].(string)
			if resume == "" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"documents": []map[string]any{
						{
							"key":               []any{"t1", "a"},
							"json":              map[string]any{"v": 1},
							"version":           map[string]any{"epoch": 1, "position": 1},
							"updated_at_micros": 100,
						},
					},
					"snapshot_position": map[string]any{"partition_id": "p0", "epoch": 1, "position": 2},
					"resume_after":      "aabb",
					"done":              false,
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"documents": []map[string]any{
					{
						"key":               []any{"t1", "b"},
						"json":              map[string]any{"v": 2},
						"version":           map[string]any{"epoch": 1, "position": 2},
						"updated_at_micros": 200,
					},
				},
				"snapshot_position": map[string]any{"partition_id": "p0", "epoch": 1, "position": 2},
				"done":              true,
			})
		case "/strata.v1.StrataFeed/Subscribe":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		case "/strata.v1.StrataFeed/Checkpoint":
			mu.Lock()
			checkpoints++
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"updated": true})
			cancel()
		default:
			http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	builder := service.NewStreamBuilder()
	if err := builder.AddInputYAML(`
stratadb:
  endpoint: "` + srv.URL + `"
  namespace: ns
  keyspace: ks
  consumer_group: rp_multi_page
  start_from: snapshot_handoff
  emit_envelope: true
  poll_interval: 20ms
`); err != nil {
		t.Fatalf("add input yaml: %v", err)
	}

	var envelopes []map[string]any
	var recvMu sync.Mutex
	if err := builder.AddConsumerFunc(func(_ context.Context, msg *service.Message) error {
		mu.Lock()
		shouldFail := failOnce
		failOnce = false
		mu.Unlock()
		if shouldFail {
			return http.ErrHandlerTimeout
		}
		raw, err := msg.AsBytes()
		if err != nil {
			return err
		}
		var env map[string]any
		if err := json.Unmarshal(raw, &env); err != nil {
			return err
		}
		recvMu.Lock()
		envelopes = append(envelopes, env)
		recvMu.Unlock()
		return nil
	}); err != nil {
		t.Fatalf("add consumer: %v", err)
	}

	stream, err := builder.Build()
	if err != nil {
		t.Fatalf("build stream: %v", err)
	}
	_ = stream.Run(ctx)

	recvMu.Lock()
	defer recvMu.Unlock()
	if len(envelopes) != 2 {
		t.Fatalf("expected 2 envelopes after nack retry + page 2, got %d: %#v", len(envelopes), envelopes)
	}
	if envelopes[0]["op"] != "snapshot" || envelopes[1]["op"] != "snapshot" {
		t.Fatalf("expected snapshot envelopes, got %#v", envelopes)
	}
	mu.Lock()
	defer mu.Unlock()
	if snapCalls < 3 || checkpoints != 1 {
		t.Fatalf("expected >=3 snapshot calls (page1 nack + page1 retry + page2) and 1 final checkpoint, got snapCalls=%d checkpoints=%d", snapCalls, checkpoints)
	}
}

// TestLiveRedpandaPipelineRoundTrip runs when STRATA_LIVE_TEST_URL points at a running strata-node.
func TestLiveRedpandaPipelineRoundTrip(t *testing.T) {
	url := os.Getenv("STRATA_LIVE_TEST_URL")
	if url == "" {
		t.Skip("set STRATA_LIVE_TEST_URL to run live Redpanda Connect -> StrataDB integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	client := stratadb.NewClient(stratadb.ClientConfig{
		BaseURL:   url,
		Namespace: "default",
		Keyspace:  "default",
	})
	defer client.Close()

	// Seed a document into the default keyspace.
	if _, err := client.Put(ctx, map[string]any{
		"key":  []any{"rp-src", "order-1"},
		"json": map[string]any{"id": "order-1", "amount": 125},
	}); err != nil {
		t.Fatalf("seed source doc: %v", err)
	}

	builder := service.NewStreamBuilder()
	if err := builder.AddInputYAML(`
stratadb:
  endpoint: "` + url + `"
  namespace: default
  keyspace: default
  consumer_group: rp_live_test
  start_from: snapshot_handoff
  poll_interval: 50ms
`); err != nil {
		t.Fatalf("add input: %v", err)
	}
	if err := builder.AddProcessorYAML(`
mapping: |
  root = if meta("strata_key").contains("rp-sink") {
    deleted()
  } else {
    this.merge({"enriched": true, "sink_id": this.id})
  }
`); err != nil {
		t.Fatalf("add processor: %v", err)
	}
	if err := builder.AddOutputYAML(`
stratadb:
  endpoint: "` + url + `"
  namespace: default
  keyspace: default
  operation: put
  key_components:
    - "rp-sink"
    - '${! json("sink_id") }'
`); err != nil {
		t.Fatalf("add output: %v", err)
	}

	stream, err := builder.Build()
	if err != nil {
		t.Fatalf("build live stream: %v", err)
	}
	streamCtx, streamCancel := context.WithCancel(ctx)
	go func() { _ = stream.Run(streamCtx) }()
	defer streamCancel()

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		res, err := client.Get(ctx, map[string]any{"key": []any{"rp-sink", "order-1"}})
		if err == nil && res.Value["document"] != nil {
			doc := res.Value["document"].(map[string]any)["json"].(map[string]any)
			amt, _ := doc["amount"].(json.Number)
			if doc["enriched"] == true && amt.String() == "125" {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("timed out waiting for Redpanda Connect pipeline to propagate enriched doc to rp-sink/order-1")
}
