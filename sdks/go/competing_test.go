package stratadb

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestCompetingFeedConsumerPullSplitAckNackExtendDrain(t *testing.T) {
	var mu sync.Mutex
	seen := make([]string, 0)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		pid, _ := body["partition_id"].(string)
		mu.Lock()
		seen = append(seen, r.URL.Path+":"+pid)
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/strata.v1.StrataAdmin/GetRouting":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"routing_version": 1,
				"partitions":      []map[string]any{{"partition_id": "p0"}},
			})
		case "/strata.v1.StrataFeed/ConsumePull":
			if pid == "p0" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"records": []map[string]any{
						{"delivery_id": 1, "op_index": 0, "attempt": 1, "lease_expires_at_ms": 9000, "change": map[string]any{"key": []any{"ok"}}},
						{"delivery_id": 2, "op_index": 0, "attempt": 1, "lease_expires_at_ms": 9000, "change": map[string]any{"key": []any{"bad"}}},
					},
					"sealed":      map[string]any{"partition_id": "p0", "split_at_position": 2, "child_partition_ids": []string{"p1"}},
					"acked_floor": 0,
					"lag_entries": 2,
					"in_flight":   2,
				})
			} else {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"records": []map[string]any{
						{"delivery_id": 3, "op_index": 0, "attempt": 1, "lease_expires_at_ms": 9000, "change": map[string]any{"key": []any{"child"}}},
					},
					"acked_floor": 0,
					"lag_entries": 1,
					"in_flight":   1,
				})
			}
		case "/strata.v1.StrataFeed/ConsumeAck":
			ids, _ := body["delivery_ids"].([]any)
			_ = json.NewEncoder(w).Encode(map[string]any{"acked_count": len(ids), "acked_floor": 1, "lag_entries": 0})
		case "/strata.v1.StrataFeed/ConsumeNack":
			_ = json.NewEncoder(w).Encode(map[string]any{"outcome": "requeued", "attempts": 1})
		case "/strata.v1.StrataFeed/ConsumeExtendLease":
			ids, _ := body["delivery_ids"].([]any)
			_ = json.NewEncoder(w).Encode(map[string]any{"extended_count": len(ids)})
		case "/strata.v1.StrataFeed/ConsumeRelease":
			rel := 0
			if pid == "p1" {
				rel = 1
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"released_count": rel})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(ClientConfig{BaseURL: srv.URL})
	consumer := NewCompetingFeedConsumer(client, CompetingConsumerConfig{
		ConsumerGroup: "orders",
		WorkerID:      "pod-1",
		Mode:          ConsumeModeKeySticky,
	})
	ctx := context.Background()

	out, err := consumer.PollAndProcess(ctx, 4, func(rec LeasedFeedRecord) error {
		if rec.DeliveryID == 2 {
			return errors.New("boom")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("PollAndProcess: %v", err)
	}
	if out.Processed != 1 || out.Nacked != 1 {
		t.Fatalf("unexpected outcome: %+v", out)
	}

	recs, err := consumer.Pull(ctx, 4)
	if err != nil || len(recs) != 1 || recs[0].PartitionID != "p1" {
		t.Fatalf("expected split child p1 record, got recs=%+v err=%v", recs, err)
	}
	ext, err := consumer.ExtendLease(ctx, "p1", []uint64{3})
	if err != nil || ext != 1 {
		t.Fatalf("ExtendLease: ext=%d err=%v", ext, err)
	}
	rel, err := consumer.Drain(ctx, true)
	if err != nil || rel != 1 {
		t.Fatalf("Drain: rel=%d err=%v", rel, err)
	}
}
