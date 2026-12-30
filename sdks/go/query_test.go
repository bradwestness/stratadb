package stratadb

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func TestQueryExtensionRPCsDispatchExpectedPathsAndPayloads(t *testing.T) {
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

	if _, err := client.GetAsOf(ctx, []any{"electronics", "sku-1"}, 123456, "", "", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := client.History(ctx, map[string]any{
		"key":     []any{"electronics", "sku-1"},
		"reverse": true,
		"limit":   25,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Aggregate(ctx, map[string]any{
		"pattern":    []any{"electronics", "*"},
		"group_by":   []string{"doc.brand"},
		"filter_cel": "doc.stock > 0",
		"metrics":    []map[string]any{{"alias": "n", "op": "COUNT"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.WatchBatch(ctx, map[string]any{
		"pattern":         []any{"electronics", "*"},
		"filter_cel":      "doc.stock <= 5",
		"include_initial": true,
	}); err != nil {
		t.Fatal(err)
	}

	gotPaths := make([]string, len(seen))
	for i, s := range seen {
		gotPaths[i] = s.path
	}
	wantPaths := []string{
		"/strata.v1.StrataData/Get",
		"/strata.v1.StrataData/History",
		"/strata.v1.StrataData/Aggregate",
		"/strata.v1.StrataFeed/Watch",
	}
	if !reflect.DeepEqual(gotPaths, wantPaths) {
		t.Fatalf("unexpected query ext paths: got %v, want %v", gotPaths, wantPaths)
	}
	if seen[0].body["as_of_micros"] != float64(123456) || seen[3].body["include_initial"] != true {
		t.Fatalf("unexpected query ext payloads: %#v", seen)
	}
}
