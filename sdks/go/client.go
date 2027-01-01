package stratadb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

// MaxClientDocBytes is the client-side 2 MiB document pre-check limit (`EX-02`).
const MaxClientDocBytes = 2 * 1024 * 1024

// ClientConfig configures a Connect/HTTP-JSON StrataDB Go client.
type ClientConfig struct {
	BaseURL                string
	AdditionalEndpoints    []string
	Zone                   string
	Namespace              string
	Keyspace               string
	MaxRetries             int
	Timeout                time.Duration
	OperationTimeout       time.Duration
	AttemptTimeout         time.Duration
	WriteRetryWindow       time.Duration
	ValidateOnStart        bool
	PreRegisteredKeyspaces []string
	BearerToken            string
	TokenProvider          TokenProvider
	TokenRefreshAhead      time.Duration
}

// String redacts BearerToken so logging ClientConfig never leaks credentials.
func (c ClientConfig) String() string {
	tok := ""
	if c.BearerToken != "" {
		tok = "<redacted>"
	}
	return fmt.Sprintf("ClientConfig{BaseURL:%q, Namespace:%q, Keyspace:%q, BearerToken:%q}", c.BaseURL, c.Namespace, c.Keyspace, tok)
}

// CallResult wraps a decoded RPC response along with the SDK attempt count.
type CallResult struct {
	Value    map[string]any
	Attempts int
}

// Client talks to strata-server over Connect/HTTP-JSON with retries, redirects, and UUIDv7 idempotency.
type Client struct {
	baseURL                string
	zone                   string
	defaultKeyspace        map[string]string
	maxRetries             int
	operationTimeout       time.Duration
	attemptTimeout         time.Duration
	writeRetryWindow       time.Duration
	validateOnStart        bool
	preRegisteredKeyspaces []string
	tokens                 *tokenCache
	routing                *routingState
	httpClient             *http.Client
	closed                 atomic.Bool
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
		retries = 49
	}
	opTimeout := cfg.OperationTimeout
	if opTimeout <= 0 {
		if cfg.Timeout > 0 {
			opTimeout = cfg.Timeout
		} else {
			opTimeout = 30 * time.Second
		}
	}
	attemptTimeout := cfg.AttemptTimeout
	if attemptTimeout <= 0 {
		attemptTimeout = 5 * time.Second
	}
	writeWindow := cfg.WriteRetryWindow
	if writeWindow <= 0 {
		writeWindow = 4 * time.Minute
	}
	baseURL := normalizeEndpointURL(cfg.BaseURL)
	return &Client{
		baseURL:                baseURL,
		zone:                   cfg.Zone,
		defaultKeyspace:        map[string]string{"namespace": ns, "keyspace": ks},
		maxRetries:             retries,
		operationTimeout:       opTimeout,
		attemptTimeout:         attemptTimeout,
		writeRetryWindow:       writeWindow,
		validateOnStart:        cfg.ValidateOnStart,
		preRegisteredKeyspaces: append([]string(nil), cfg.PreRegisteredKeyspaces...),
		tokens:                 newTokenCache(cfg.BearerToken, cfg.TokenProvider, cfg.TokenRefreshAhead),
		routing: newRoutingState(baseURL, cfg.AdditionalEndpoints, cfg.Zone),
		httpClient: &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

// Close closes idle HTTP connections and prevents subsequent requests on this client.
func (c *Client) Close() error {
	if c.closed.CompareAndSwap(false, true) {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// Start validates pre-registered keyspaces at startup when ValidateOnStart is enabled (`EX-06`).
func (c *Client) Start(ctx context.Context) error {
	if !c.validateOnStart {
		return nil
	}
	for _, raw := range c.preRegisteredKeyspaces {
		ns := c.defaultKeyspace["namespace"]
		ks := raw
		if idx := strings.IndexByte(raw, '/'); idx > 0 {
			ns = raw[:idx]
			ks = raw[idx+1:]
		}
		if _, err := c.DescribeKeyspace(ctx, ns, ks); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) Health(ctx context.Context) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataAdmin/Health", map[string]any{}, false)
}

func (c *Client) GetRouting(ctx context.Context) (CallResult, error) {
	res, err := c.postRPC(ctx, "/strata.v1.StrataAdmin/GetRouting", map[string]any{
		"keyspace": c.defaultKeyspace,
	}, false)
	if err == nil {
		ksKey := c.defaultKeyspace["namespace"] + "/" + c.defaultKeyspace["keyspace"]
		c.routing.updateRoutes(ksKey, res.Value)
	}
	return res, err
}

func (c *Client) DescribeKeyspace(ctx context.Context, namespace, keyspace string) (CallResult, error) {
	if namespace == "" {
		namespace = c.defaultKeyspace["namespace"]
	}
	if keyspace == "" {
		keyspace = c.defaultKeyspace["keyspace"]
	}
	return c.postRPC(ctx, "/strata.v1.StrataAdmin/DescribeKeyspace", map[string]any{
		"keyspace": map[string]string{"namespace": namespace, "keyspace": keyspace},
	}, false)
}

func (c *Client) Put(ctx context.Context, args map[string]any) (CallResult, error) {
	if err := validateRawTTL(args); err != nil {
		return CallResult{}, err
	}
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
	return c.postRPC(ctx, "/strata.v1.StrataData/Put", c.withDefaults(args, true), true)
}

func (c *Client) Get(ctx context.Context, args map[string]any) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataData/Get", c.withDefaults(args, false), false)
}

func (c *Client) GetMany(ctx context.Context, args map[string]any) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataData/GetMany", c.withDefaults(args, false), false)
}

func (c *Client) Patch(ctx context.Context, args map[string]any) (CallResult, error) {
	if err := validateRawTTL(args); err != nil {
		return CallResult{}, err
	}
	return c.postRPC(ctx, "/strata.v1.StrataData/Patch", c.withDefaults(args, true), true)
}

func (c *Client) Delete(ctx context.Context, args map[string]any) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataData/Delete", c.withDefaults(args, true), true)
}

func (c *Client) Batch(ctx context.Context, args map[string]any) (CallResult, error) {
	if ops, ok := args["ops"].([]map[string]any); ok {
		for _, op := range ops {
			if err := validateRawTTL(op); err != nil {
				return CallResult{}, err
			}
		}
	} else if opsAny, ok := args["ops"].([]any); ok {
		for _, raw := range opsAny {
			if op, ok := raw.(map[string]any); ok {
				if err := validateRawTTL(op); err != nil {
					return CallResult{}, err
				}
			}
		}
	}
	return c.postRPC(ctx, "/strata.v1.StrataData/Batch", c.withDefaults(args, true), true)
}

func (c *Client) Scan(ctx context.Context, args map[string]any) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataData/Scan", c.withDefaults(args, false), false)
}

func (c *Client) Explain(ctx context.Context, args map[string]any) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataData/Explain", c.withDefaults(args, false), false)
}

func (c *Client) Snapshot(ctx context.Context, args map[string]any) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataData/Snapshot", c.withDefaults(args, false), false)
}

func (c *Client) EnsureConsumer(ctx context.Context, consumerGroup, principal, namespace, keyspace string) (CallResult, error) {
	if principal == "" {
		principal = "go-sdk"
	}
	if namespace == "" {
		namespace = c.defaultKeyspace["namespace"]
	}
	if keyspace == "" {
		keyspace = c.defaultKeyspace["keyspace"]
	}
	return c.postRPC(ctx, "/strata.v1.StrataAdmin/EnsureConsumer", map[string]any{
		"keyspace":       map[string]string{"namespace": namespace, "keyspace": keyspace},
		"consumer_group": consumerGroup,
		"principal":      principal,
	}, false)
}

func (c *Client) SubscribeBatch(ctx context.Context, args map[string]any) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataFeed/Subscribe", c.withDefaults(args, false), false)
}

func (c *Client) Checkpoint(ctx context.Context, args map[string]any) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataFeed/Checkpoint", c.withDefaults(args, false), false)
}

func (c *Client) GetCheckpoints(ctx context.Context, consumerGroup, namespace, keyspace string) (CallResult, error) {
	if namespace == "" {
		namespace = c.defaultKeyspace["namespace"]
	}
	if keyspace == "" {
		keyspace = c.defaultKeyspace["keyspace"]
	}
	return c.postRPC(ctx, "/strata.v1.StrataFeed/GetCheckpoints", map[string]any{
		"keyspace":       map[string]string{"namespace": namespace, "keyspace": keyspace},
		"consumer_group": consumerGroup,
	}, false)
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

func validateRawTTL(args map[string]any) error {
	raw, exists := args["ttl_seconds"]
	if !exists || raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case uint64:
		if v == 0 {
			return &StrataError{Kind: "InvalidArgument", Reason: "INVALID_TTL", Message: "ttl_seconds must be >= 1", Attempts: 1}
		}
	case int:
		if v < 1 {
			return &StrataError{Kind: "InvalidArgument", Reason: "INVALID_TTL", Message: "ttl_seconds must be >= 1", Attempts: 1}
		}
	case int64:
		if v < 1 {
			return &StrataError{Kind: "InvalidArgument", Reason: "INVALID_TTL", Message: "ttl_seconds must be >= 1", Attempts: 1}
		}
	case float64:
		if v < 1 || float64(int64(v)) != v {
			return &StrataError{Kind: "InvalidArgument", Reason: "INVALID_TTL", Message: "ttl_seconds must be a whole integer >= 1", Attempts: 1}
		}
	}
	return nil
}

func (c *Client) postRPC(ctx context.Context, path string, payload map[string]any, isWrite bool) (CallResult, error) {
	return c.postRPCWithMode(ctx, path, payload, isWrite, true)
}

func (c *Client) postRPCWithMode(ctx context.Context, path string, payload map[string]any, isWrite, idempotent bool) (CallResult, error) {
	if c.closed.Load() {
		return CallResult{}, &StrataError{Kind: "InvalidArgument", Reason: "CLIENT_CLOSED", Message: "StrataDB client has been closed", Attempts: 0}
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return CallResult{}, &StrataError{Kind: "InvalidArgument", Reason: "BAD_JSON", Message: err.Error(), Attempts: 1}
	}
	ksKey := c.extractKsKey(payload)
	partitionID, _ := payload["partition_id"].(string)
	consistencyStr, _ := payload["consistency"].(string)
	eventual := !isWrite && strings.EqualFold(consistencyStr, "eventual")
	endpoint := c.routing.selectEndpoint(ksKey, partitionID, eventual)
	maxAttempts := c.maxRetries + 1
	deadline := c.operationTimeout
	if isWrite && c.writeRetryWindow < deadline {
		deadline = c.writeRetryWindow
	}
	started := time.Now()
	attempts := 0
	immediateRedirects := 0
	authRefreshed := false
	ambiguousWrite := false
	var pendingFresh string
	hasPendingFresh := false
	lastErr := "operation timed out"

	for (attempts < maxAttempts || hasPendingFresh) && time.Since(started) < deadline {
		attempts++
		var usedToken string
		if hasPendingFresh {
			usedToken = pendingFresh
			pendingFresh = ""
			hasPendingFresh = false
		} else {
			usedToken, err = c.tokens.getToken(ctx, false)
			if err != nil {
				return CallResult{}, err
			}
		}

		attemptCtx, cancel := context.WithTimeout(ctx, c.attemptTimeout)
		req, reqErr := http.NewRequestWithContext(attemptCtx, http.MethodPost, endpoint+path, bytes.NewReader(bodyBytes))
		if reqErr != nil {
			cancel()
			return CallResult{}, &StrataError{Kind: "InvalidArgument", Reason: "BAD_URL", Message: reqErr.Error(), Attempts: attempts}
		}
		req.Header.Set("Content-Type", "application/json")
		if usedToken != "" {
			req.Header.Set("Authorization", "Bearer "+usedToken)
		}
		resp, doErr := c.httpClient.Do(req)
		if doErr != nil {
			cancel()
			if errors.Is(ctx.Err(), context.Canceled) {
				return CallResult{}, ctx.Err()
			}
			ambiguousWrite = ambiguousWrite || isWrite
			lastErr = doErr.Error()
			if c.routing.recordFailure(endpoint) {
				endpoint = c.routing.nextAlternateSeed(endpoint)
			}
			if (!isWrite || idempotent) && attempts < maxAttempts && time.Since(started) < deadline {
				if err := sleepCtx(ctx, computeBackoff(attempts, 0)); err != nil {
					return CallResult{}, err
				}
				continue
			}
			return CallResult{}, &StrataError{Kind: "Timeout", Reason: "TIMEOUT", Message: lastErr, OutcomeUnknown: ambiguousWrite, Attempts: attempts}
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024+1))
		_ = resp.Body.Close()
		cancel()
		if len(raw) > 16*1024*1024 {
			return CallResult{}, &StrataError{Kind: "LimitExceeded", Reason: "RESPONSE_TOO_LARGE", Message: "HTTP response exceeds 16 MiB limit", Attempts: attempts}
		}

		var parsed map[string]any
		validJSON := len(bytes.TrimSpace(raw)) == 0
		if validJSON {
			parsed = map[string]any{}
		} else {
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			validJSON = dec.Decode(&parsed) == nil
		}

		if resp.StatusCode == http.StatusOK {
			c.routing.recordSuccess(endpoint)
			if !validJSON {
				return CallResult{}, &StrataError{Kind: "Deserialization", Reason: "BAD_JSON", Message: "HTTP 200 response was not valid JSON", Attempts: attempts}
			}
			if mode, _ := parsed["mode"].(string); mode == "UNSPECIFIED" {
				return CallResult{}, &StrataError{Kind: "Internal", Reason: "UNSPECIFIED_ENUM", Message: "server returned UNSPECIFIED enum value", Attempts: attempts}
			}
			if isWrite {
				if durErr := verifyAchievedDurability(payload["durability"], parsed, attempts); durErr != nil {
					return CallResult{}, durErr
				}
			}
			return CallResult{Value: parsed, Attempts: attempts}, nil
		}

		if resp.StatusCode == http.StatusUnauthorized && c.tokens.canRefresh() && !authRefreshed {
			authRefreshed = true
			fresh, refreshErr := c.tokens.refreshIfMatches(ctx, usedToken)
			if refreshErr != nil {
				return CallResult{}, refreshErr
			}
			pendingFresh = fresh
			hasPendingFresh = true
			continue
		}

		se := MapHTTPStatusToError(resp.StatusCode, parsed, attempts)
		if se.Kind == "Moved" || se.Kind == "NotOwner" {
			lastErr = se.Message
			prevEP := endpoint
			if cand := c.routing.resolveRedirect(ksKey, partitionID, parsed, se.RedirectEndpoint); cand != "" && cand != prevEP {
				endpoint = cand
			} else {
				if path != "/strata.v1.StrataAdmin/GetRouting" {
					if ksMap, ok := payload["keyspace"]; ok {
						if r, rerr := c.postRPC(ctx, "/strata.v1.StrataAdmin/GetRouting", map[string]any{"keyspace": ksMap}, false); rerr == nil {
							c.routing.updateRoutes(ksKey, r.Value)
						}
					}
				}
				refreshed := c.routing.selectEndpoint(ksKey, partitionID, eventual)
				if refreshed != prevEP {
					endpoint = refreshed
				} else {
					endpoint = c.routing.selectFallbackEndpoint(ksKey, partitionID, prevEP)
				}
			}
			if immediateRedirects < MaxImmediateRedirects {
				immediateRedirects++
			} else if err := sleepCtx(ctx, computeBackoff(attempts, se.RetryAfterMs)); err != nil {
				return CallResult{}, err
			}
			continue
		}
		if resp.StatusCode == 503 && isWrite && !idempotent {
			return CallResult{}, &StrataError{Kind: "Unavailable", Reason: se.Reason, Message: se.Message, OutcomeUnknown: true, Attempts: attempts}
		}
		if (resp.StatusCode == 429 || resp.StatusCode == 503) && attempts < maxAttempts {
			ambiguousWrite = ambiguousWrite || isWrite
			lastErr = se.Message
			if c.routing.recordFailure(endpoint) {
				endpoint = c.routing.nextAlternateSeed(endpoint)
			}
			if err := sleepCtx(ctx, computeBackoff(attempts, se.RetryAfterMs)); err != nil {
				return CallResult{}, err
			}
			continue
		}
		return CallResult{}, se
	}
	return CallResult{}, &StrataError{Kind: "Timeout", Reason: "TIMEOUT", Message: lastErr, OutcomeUnknown: ambiguousWrite, Attempts: attempts}
}
