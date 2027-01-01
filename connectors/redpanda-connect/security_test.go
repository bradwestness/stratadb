package stratadbconnect

import (
	"strings"
	"testing"
)

func TestBearerTokenEnvRestrictedToStrataPrefixAndValidatesEndpoint(t *testing.T) {
	t.Setenv("AWS_SECRET_ACCESS_KEY", "top-secret-aws-key")
	t.Setenv("STRATA_TEST_TOKEN", "strata-jwt-123")

	spec := inputConfigSpec()

	// Arbitrary host env vars must be rejected.
	parsedBadEnv, err := spec.ParseYAML(`
endpoint: "http://127.0.0.1:8080"
bearer_token_env: "AWS_SECRET_ACCESS_KEY"
`, nil)
	if err != nil {
		t.Fatalf("parse yaml: %v", err)
	}
	if _, err := parseBaseClientConfig(parsedBadEnv); err == nil || !strings.Contains(err.Error(), "STRATA_") {
		t.Fatalf("expected STRATA_ prefix rejection for AWS_SECRET_ACCESS_KEY, got %v", err)
	}

	// Non-HTTP/userinfo endpoints must be rejected.
	parsedBadUrl, err := spec.ParseYAML(`
endpoint: "file:///etc/passwd"
`, nil)
	if err != nil {
		t.Fatalf("parse yaml: %v", err)
	}
	if _, err := parseBaseClientConfig(parsedBadUrl); err == nil {
		t.Fatal("expected file:// endpoint rejection")
	}

	// STRATA_* env vars are permitted and loaded.
	parsedGood, err := spec.ParseYAML(`
endpoint: "https://db.internal:8080"
bearer_token_env: "STRATA_TEST_TOKEN"
`, nil)
	if err != nil {
		t.Fatalf("parse yaml: %v", err)
	}
	cfg, err := parseBaseClientConfig(parsedGood)
	if err != nil {
		t.Fatalf("expected STRATA_TEST_TOKEN to be accepted, got %v", err)
	}
	if cfg.bearerToken != "strata-jwt-123" {
		t.Fatalf("expected loaded token, got %q", cfg.bearerToken)
	}

	// Oversized batch_size and sub-10ms spin-loop poll_interval must be rejected.
	badBatch, err := spec.ParseYAML(`
endpoint: "http://127.0.0.1:8080"
batch_size: 5000
`, nil)
	if err != nil {
		t.Fatalf("parse yaml: %v", err)
	}
	if _, err := newStrataInput(badBatch, nil); err == nil {
		t.Fatal("expected batch_size > 1000 to be rejected")
	}

	badPoll, err := spec.ParseYAML(`
endpoint: "http://127.0.0.1:8080"
poll_interval: "0s"
`, nil)
	if err != nil {
		t.Fatalf("parse yaml: %v", err)
	}
	if _, err := newStrataInput(badPoll, nil); err == nil {
		t.Fatal("expected poll_interval < 10ms to be rejected")
	}
}
