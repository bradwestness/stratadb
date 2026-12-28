package stratadb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// MaxClientDocBytes is the client-side 2 MiB document pre-check limit (`EX-02`).
const MaxClientDocBytes = 2 * 1024 * 1024

// ClientConfig configures a Connect/HTTP-JSON StrataDB Go client.
type ClientConfig struct {
	BaseURL           string
	Namespace         string
	Keyspace          string
	MaxRetries        int
	Timeout           time.Duration
	BearerToken       string
	TokenProvider     TokenProvider
	TokenRefreshAhead time.Duration
}

// CallResult wraps a decoded RPC response along with the SDK attempt count.
type CallResult struct {
	Value    map[string]any
	Attempts int
}

// Client talks to strata-server over Connect/HTTP-JSON with retries and UUIDv7 idempotency.
type Client struct {
	baseURL         string
	defaultKeyspace map[string]string
	maxRetries      int
	tokens          *tokenCache
	httpClient      *http.Client
}

// NewClient constructs a StrataDB Client using Go's standard net/http transport.
func NewClient(cfg ClientConfig) *Client {
	ns := cfg.Namespace
	if ns == "" {
		ns = "default"
	}
	ks := cfg.Keyspace
	if ks == "" {
		ks = "default"
	}
	retries := cfg.MaxRetries
	if retries <= 0 {
		retries = 3
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &Client{
		baseURL: strings.TrimRight(cfg.BaseURL, "/"),
		defaultKeyspace: map[string]string{
			"namespace": ns,
			"keyspace":  ks,
		},
		maxRetries: retries,
		tokens:     newTokenCache(cfg.BearerToken, cfg.TokenProvider, cfg.TokenRefreshAhead),
		httpClient: &http.Client{Timeout: timeout},
	}
}

func (c *Client) Health(ctx context.Context) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataAdmin/Health", map[string]any{})
}

func (c *Client) GetRouting(ctx context.Context) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataAdmin/GetRouting", map[string]any{
		"keyspace": c.defaultKeyspace,
	})
}

func (c *Client) Put(ctx context.Context, args map[string]any) (CallResult, error) {
	rawDoc, err := json.Marshal(args["json"])
	if err != nil {
		return CallResult{}, &StrataError{Kind: "InvalidArgument", Reason: "BAD_JSON", Message: err.Error(), Attempts: 1}
	}
	if len(rawDoc) > MaxClientDocBytes {
		return CallResult{}, &StrataError{
			Kind:     "LimitExceeded",
			Reason:   "DOCUMENT_TOO_LARGE",
			Message:  fmt.Sprintf("document size %d exceeds 2 MiB limit", len(rawDoc)),
			Attempts: 1,
		}
	}
	return c.postRPC(ctx, "/strata.v1.StrataData/Put", c.withDefaults(args, true))
}

func (c *Client) Get(ctx context.Context, args map[string]any) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataData/Get", c.withDefaults(args, false))
}

func (c *Client) GetMany(ctx context.Context, args map[string]any) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataData/GetMany", c.withDefaults(args, false))
}

func (c *Client) Patch(ctx context.Context, args map[string]any) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataData/Patch", c.withDefaults(args, true))
}

func (c *Client) Delete(ctx context.Context, args map[string]any) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataData/Delete", c.withDefaults(args, true))
}

func (c *Client) Scan(ctx context.Context, args map[string]any) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataData/Scan", c.withDefaults(args, false))
}

func (c *Client) Explain(ctx context.Context, args map[string]any) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataData/Explain", c.withDefaults(args, false))
}

func (c *Client) withDefaults(args map[string]any, addIdempotency bool) map[string]any {
	out := make(map[string]any, len(args)+2)
	for k, v := range args {
		out[k] = v
	}
	if _, ok := out["keyspace"]; !ok {
		out["keyspace"] = c.defaultKeyspace
	}
	if addIdempotency {
		if _, ok := out["idempotency_key"]; !ok {
			out["idempotency_key"] = GenerateUUIDv7(0)
		}
	}
	return out
}

func (c *Client) postRPC(ctx context.Context, path string, payload map[string]any) (CallResult, error) {
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return CallResult{}, &StrataError{Kind: "InvalidArgument", Reason: "BAD_JSON", Message: err.Error(), Attempts: 1}
	}
	attempts := 0
	authRefreshed := false
	for {
		attempts++
		token, err := c.tokens.getToken(ctx, false)
		if err != nil {
			return CallResult{}, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(bodyBytes))
		if err != nil {
			return CallResult{}, &StrataError{Kind: "InvalidArgument", Reason: "BAD_URL", Message: err.Error(), Attempts: attempts}
		}
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			if attempts <= c.maxRetries {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			return CallResult{}, &StrataError{
				Kind:           "Unavailable",
				Reason:         "CONNECTION_ERROR",
				Message:        err.Error(),
				OutcomeUnknown: true,
				Attempts:       attempts,
			}
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()

		parsed := map[string]any{}
		if len(raw) > 0 {
			_ = json.Unmarshal(raw, &parsed)
		}
		if resp.StatusCode == http.StatusOK {
			if mode, _ := parsed["mode"].(string); mode == "UNSPECIFIED" {
				return CallResult{}, &StrataError{
					Kind:     "Internal",
					Reason:   "UNSPECIFIED_ENUM",
					Message:  "server returned UNSPECIFIED enum value",
					Attempts: attempts,
				}
			}
			return CallResult{Value: parsed, Attempts: attempts}, nil
		}
		if resp.StatusCode == http.StatusUnauthorized && c.tokens.canRefresh() && !authRefreshed {
			authRefreshed = true
			if _, refreshErr := c.tokens.getToken(ctx, true); refreshErr != nil {
				return CallResult{}, refreshErr
			}
			continue
		}
		se := MapHTTPStatusToError(resp.StatusCode, parsed, attempts)
		if (resp.StatusCode == 429 || resp.StatusCode == 503) && attempts <= c.maxRetries {
			waitMs := se.RetryAfterMs
			if waitMs <= 0 {
				waitMs = 10
			}
			if waitMs > 200 {
				waitMs = 200
			}
			time.Sleep(time.Duration(waitMs) * time.Millisecond)
			continue
		}
		return CallResult{}, se
	}
}
