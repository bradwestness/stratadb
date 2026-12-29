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
}
