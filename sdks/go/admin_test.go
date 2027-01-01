package stratadb

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func TestAdminRPCsDispatchExpectedPathsAndPayloads(t *testing.T) {
	type recorded struct {
		path string
		body map[string]any
	}
	var seen []recorded

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		seen = append(seen, recorded{path: r.URL.Path, body: body})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	client := NewClient(ClientConfig{
		BaseURL:    srv.URL,
		Namespace:  "retail",
		Keyspace:   "products",
		MaxRetries: 0,
	})
	ctx := context.Background()

	grace := uint64(60)
	if _, err := client.CreateKeyspace(ctx, map[string]any{"keyspace": "products"}, true); err != nil {
		t.Fatal(err)
	}
	if _, err := client.ApplySchema(ctx, map[string]any{"keyspaces": []any{}}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListKeyspaces(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := client.DropKeyspace(ctx, "", "", &grace); err != nil {
		t.Fatal(err)
	}
	if _, err := client.UndropKeyspace(ctx, "", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListConsumers(ctx, "", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := client.DropConsumer(ctx, "cg-1", true, "", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetIndexAdvice(ctx, "", ""); err != nil {
		t.Fatal(err)
	}

	gotPaths := make([]string, len(seen))
	for i, s := range seen {
		gotPaths[i] = s.path
	}
	wantPaths := []string{
		"/strata.v1.StrataAdmin/CreateKeyspace",
		"/strata.v1.StrataAdmin/ApplySchema",
		"/strata.v1.StrataAdmin/ListKeyspaces",
		"/strata.v1.StrataAdmin/DropKeyspace",
		"/strata.v1.StrataAdmin/UndropKeyspace",
		"/strata.v1.StrataAdmin/ListConsumers",
		"/strata.v1.StrataAdmin/DropConsumer",
		"/strata.v1.StrataAdmin/GetIndexAdvice",
	}
	if !reflect.DeepEqual(gotPaths, wantPaths) {
		t.Fatalf("unexpected admin paths: got %v, want %v", gotPaths, wantPaths)
	}
	if seen[1].body["namespace"] != "retail" || seen[6].body["consumer_group"] != "cg-1" {
		t.Fatalf("unexpected admin payload fields: %#v", seen)
	}

	if _, err := client.SetUpgradeGate(ctx, true, "1.0.0-rc.1", "rollout"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetUpgradeGate(ctx); err != nil {
		t.Fatal(err)
	}
	ks := OpenKeyspace[map[string]any](client, "retail", "products")
	if _, err := ks.DeleteRange(ctx, DeleteRangeOptions{StartKey: Key("a"), EndKey: Key("z"), MaxDeletes: 50}); err != nil {
		t.Fatal(err)
	}
	last3 := []string{seen[len(seen)-3].path, seen[len(seen)-2].path, seen[len(seen)-1].path}
	wantLast3 := []string{"/strata.v1.StrataAdmin/SetUpgradeGate", "/strata.v1.StrataAdmin/GetUpgradeGate", "/strata.v1.StrataData/DeleteRange"}
	if !reflect.DeepEqual(last3, wantLast3) {
		t.Fatalf("unexpected paths: got %v want %v", last3, wantLast3)
	}
}

func TestArchivedDurabilityJsonNumberAndIndexScanParity(t *testing.T) {
	var seenScans []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/strata.v1.StrataData/Put":
			if body["idempotency_key"] == "confirmed" {
				_, _ = w.Write([]byte(`{"version":{"epoch":1,"position":1},"achieved_durability":2}`))
			} else {
				_, _ = w.Write([]byte(`{"version":{"epoch":1,"position":1},"achieved_durability":1}`))
			}
		case "/strata.v1.StrataAdmin/DescribeKeyspace":
			_, _ = w.Write([]byte(`{"routing_version":1,"schema_version":2,"spec":{"indexes":[{"name":"g_idx","scope":2,"state":2},{"name":"l_idx","scope":1,"state":2}]}}`))
		case "/strata.v1.StrataData/Scan":
			seenScans = append(seenScans, body)
			ksObj, _ := body["keyspace"].(map[string]any)
			if ksObj["keyspace"] == "products.index.g_idx" {
				_, _ = w.Write([]byte(`{"documents":[` +
					`{"key":["cp"],"encoded_key":"00000001fe1000","json":{"sourceKey":["skip"]},"version":{"epoch":1,"position":1}},` +
					`{"key":["x","1"],"encoded_key":"010201","json":{"sourceKey":["dead"],"dead":true,"sourceEpoch":1,"sourcePosition":5},"version":{"epoch":1,"position":2}},` +
					`{"key":["x","2"],"encoded_key":"010202","json":{"source_key_hex":"0262616400","sourceEpoch":9,"sourcePosition":5},"version":{"epoch":1,"position":3}},` +
					`{"key":["x","3"],"encoded_key":"010203","json":{"source_key_hex":"02676f6f6400","sourceEpoch":2,"sourcePosition":7},"version":{"epoch":1,"position":4}}` +
					`]}`))
			} else {
				_, _ = w.Write([]byte(`{"documents":[{"key":["loc"],"json":{"name":"Local"},"version":{"epoch":1,"position":1},"expires_at_micros":9876543210}]}`))
			}
		case "/strata.v1.StrataData/GetMany":
			// Out-of-order request_index + expires_at_micros to verify json.Number parsing!
			_, _ = w.Write([]byte(`{"items":[` +
				`{"request_index":1,"document":{"key":["good"],"json":{"name":"Good"},"version":{"epoch":2,"position":7},"expires_at_micros":1234567890123}},` +
				`{"request_index":0,"document":{"key":["bad_ep"],"json":{"name":"Bad"},"version":{"epoch":2,"position":5}}}` +
				`]}`))
		default:
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer srv.Close()

	client := NewClient(ClientConfig{BaseURL: srv.URL, Namespace: "retail", Keyspace: "products", MaxRetries: 0})
	ctx := context.Background()
	type doc struct {
		Name string `json:"name"`
	}
	ks := OpenKeyspace[doc](client, "retail", "products")

	if _, err := ks.Put(ctx, Key("k"), doc{Name: "x"}, WithDurability("archived"), WithIdempotencyKey("legacy")); err == nil {
		t.Fatal("expected unconfirmed archived durability error")
	}
	if _, err := ks.Put(ctx, Key("k"), doc{Name: "x"}, WithDurability("archived"), WithIdempotencyKey("confirmed")); err != nil {
		t.Fatalf("confirmed archived put failed: %v", err)
	}

	gDocs, err := ks.IndexScan(ctx, "g_idx", "*", IndexScanOptions{})
	if err != nil || len(gDocs) != 1 || gDocs[0].Value.Name != "Good" {
		t.Fatalf("unexpected global indexScan result: %v %+v", err, gDocs)
	}
	if gDocs[0].ExpiresAtMicros == nil || *gDocs[0].ExpiresAtMicros != 1234567890123 {
		t.Fatalf("expected ExpiresAtMicros decoded from json.Number, got %v", gDocs[0].ExpiresAtMicros)
	}

	lDocs, err := ks.IndexScan(ctx, "l_idx", "*", IndexScanOptions{})
	if err != nil || len(lDocs) != 1 || lDocs[0].Value.Name != "Local" {
		t.Fatalf("unexpected local indexScan result: %v %+v", err, lDocs)
	}
	if seenScans[1]["index_hint"] != "l_idx" {
		t.Fatalf("expected local index_hint, got %#v", seenScans[1])
	}
}
