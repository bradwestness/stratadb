package stratadb

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRoutingPolicyBlocksCrossHostAndTLSDowngrade(t *testing.T) {
	r := newRoutingState("https://db.internal:8080", nil, "")
	if got, ok := r.validateRouteEndpoint("https://db.internal:8081"); !ok || got != "https://db.internal:8081" {
		t.Fatalf("expected same-host HTTPS redirect to pass, got %q ok=%v", got, ok)
	}
	for _, bad := range []string{
		"http://db.internal:8081",
		"https://evil.example:8080",
		"https://169.254.169.254",
		"https://user:pass@db.internal:8080",
		"file:///etc/passwd",
	} {
		if got, ok := r.validateRouteEndpoint(bad); ok {
			t.Fatalf("expected %q to be rejected, got %q", bad, got)
		}
	}
}

func TestClientDoesNotFollowHTTP3xxRedirects(t *testing.T) {
	stolen := false
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stolen = true
		w.WriteHeader(http.StatusOK)
	}))
	defer sink.Close()

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, sink.URL, http.StatusTemporaryRedirect)
	}))
	defer redirector.Close()

	cli := NewClient(ClientConfig{
		BaseURL:     redirector.URL,
		BearerToken: "secret-bearer",
		MaxRetries:  0,
	})
	defer func() { _ = cli.Close() }()

	_, err := cli.Health(context.Background())
	if err == nil {
		t.Fatal("expected HTTP 307 response to fail without following redirect")
	}
	if stolen {
		t.Fatal("HTTP 3xx redirect was followed and leaked request to sink")
	}

	tok := AccessToken{Token: "super-secret-go-jwt"}
	if strings.Contains(tok.String(), "super-secret-go-jwt") {
		t.Fatalf("AccessToken.String leaked secret: %s", tok.String())
	}
	cfg := ClientConfig{BaseURL: "https://db.internal:8080", BearerToken: "super-secret-go-jwt"}
	if strings.Contains(cfg.String(), "super-secret-go-jwt") {
		t.Fatalf("ClientConfig.String leaked secret: %s", cfg.String())
	}
}
