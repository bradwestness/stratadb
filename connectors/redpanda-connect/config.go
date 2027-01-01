// Package stratadbconnect registers Redpanda Connect (Benthos) input and output
// plugins for StrataDB backed by the official Go SDK (sdks/go).
//
// Import this package with a blank identifier (`_ "github.com/bradwestness/stratadb/connectors/redpanda-connect"`)
// to make both the `stratadb` input and `stratadb` output available in any Redpanda Connect pipeline.
package stratadbconnect

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"

	stratadb "github.com/bradwestness/stratadb/sdks/go"
)

var (
	registerOnce      sync.Once
	validTokenEnvName = regexp.MustCompile(`^STRATA_[A-Z0-9_]+$`)
)

func init() {
	if err := RegisterAll(); err != nil {
		panic(fmt.Sprintf("register stratadb Redpanda Connect plugins: %v", err))
	}
}

// RegisterAll registers the `stratadb` input and output components with the global
// Redpanda Connect environment. Calling it multiple times is a no-op.
func RegisterAll() error {
	var regErr error
	registerOnce.Do(func() {
		if err := service.RegisterBatchInput(
			"stratadb",
			inputConfigSpec(),
			newStrataInput,
		); err != nil {
			regErr = err
			return
		}
		if err := service.RegisterBatchOutput(
			"stratadb",
			outputConfigSpec(),
			newStrataOutput,
		); err != nil {
			regErr = err
		}
	})
	return regErr
}

func commonClientFields() []*service.ConfigField {
	return []*service.ConfigField{
		service.NewStringField("endpoint").
			Description("StrataDB Connect/HTTP-JSON gateway URL (e.g. http://127.0.0.1:8080).").
			Default("http://127.0.0.1:8080"),
		service.NewStringListField("additional_endpoints").
			Description("Optional additional cluster node URLs for failover and routing discovery.").
			Default([]string{}),
		service.NewStringField("namespace").
			Description("StrataDB namespace name.").
			Default("default"),
		service.NewStringField("keyspace").
			Description("StrataDB keyspace name.").
			Default("default"),
		service.NewStringField("bearer_token").
			Description("Optional static OIDC/JWT bearer token.").
			Secret().
			Default(""),
		service.NewStringField("bearer_token_env").
			Description("Optional STRATA_* environment variable holding the OIDC/JWT bearer token (for other variables use Benthos ${VAR} interpolation).").
			Default(""),
		service.NewDurationField("timeout").
			Description("Per-operation timeout for StrataDB RPCs.").
			Default("30s"),
		service.NewIntField("max_retries").
			Description("Maximum SDK retry attempts on transient 429/503/MOVED responses.").
			Default(10),
	}
}

type baseClientConfig struct {
	endpoint            string
	additionalEndpoints []string
	namespace           string
	keyspace            string
	bearerToken         string
	timeout             time.Duration
	maxRetries          int
}

func parseBaseClientConfig(conf *service.ParsedConfig) (baseClientConfig, error) {
	endpoint, err := conf.FieldString("endpoint")
	if err != nil {
		return baseClientConfig{}, err
	}
	additional, err := conf.FieldStringList("additional_endpoints")
	if err != nil {
		return baseClientConfig{}, err
	}
	namespace, err := conf.FieldString("namespace")
	if err != nil {
		return baseClientConfig{}, err
	}
	keyspace, err := conf.FieldString("keyspace")
	if err != nil {
		return baseClientConfig{}, err
	}
	token, err := conf.FieldString("bearer_token")
	if err != nil {
		return baseClientConfig{}, err
	}
	tokenEnv, err := conf.FieldString("bearer_token_env")
	if err != nil {
		return baseClientConfig{}, err
	}
	if trimmedEnv := strings.TrimSpace(tokenEnv); trimmedEnv != "" {
		if !validTokenEnvName.MatchString(trimmedEnv) {
			return baseClientConfig{}, fmt.Errorf(
				"bearer_token_env %q must match ^STRATA_[A-Z0-9_]+$ (use Benthos ${VAR} interpolation for other environment variables)",
				trimmedEnv,
			)
		}
		if strings.TrimSpace(token) == "" {
			token = os.Getenv(trimmedEnv)
		}
	}
	timeout, err := conf.FieldDuration("timeout")
	if err != nil {
		return baseClientConfig{}, err
	}
	maxRetries, err := conf.FieldInt("max_retries")
	if err != nil {
		return baseClientConfig{}, err
	}
	if err := validateEndpointOrigin(endpoint); err != nil {
		return baseClientConfig{}, fmt.Errorf("invalid stratadb endpoint: %w", err)
	}
	for _, ep := range additional {
		if strings.TrimSpace(ep) == "" {
			continue
		}
		if err := validateEndpointOrigin(ep); err != nil {
			return baseClientConfig{}, fmt.Errorf("invalid stratadb additional_endpoint: %w", err)
		}
	}
	return baseClientConfig{
		endpoint:            endpoint,
		additionalEndpoints: additional,
		namespace:           namespace,
		keyspace:            keyspace,
		bearerToken:         token,
		timeout:             timeout,
		maxRetries:          maxRetries,
	}, nil
}

func validateEndpointOrigin(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fmt.Errorf("endpoint must be non-empty")
	}
	for _, r := range trimmed {
		if r <= 0x20 || r == 0x7f {
			return fmt.Errorf("endpoint contains whitespace or control characters")
		}
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return err
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("unsupported scheme %q; expected http or https", u.Scheme)
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") || u.Hostname() == "" {
		return fmt.Errorf("endpoint must be an http/https origin without userinfo, path, query, or fragment")
	}
	return nil
}

func (c baseClientConfig) newClient() *stratadb.Client {
	return stratadb.NewClient(stratadb.ClientConfig{
		BaseURL:             c.endpoint,
		AdditionalEndpoints: c.additionalEndpoints,
		Namespace:           c.namespace,
		Keyspace:            c.keyspace,
		BearerToken:         c.bearerToken,
		OperationTimeout:    c.timeout,
		MaxRetries:          c.maxRetries,
	})
}

func toUint64(v any) uint64 {
	switch n := v.(type) {
	case json.Number:
		if u, err := strconv.ParseUint(n.String(), 10, 64); err == nil {
			return u
		}
		if f, err := n.Float64(); err == nil && f >= 0 {
			return uint64(f)
		}
		return 0
	case string:
		if u, err := strconv.ParseUint(n, 10, 64); err == nil {
			return u
		}
		return 0
	case float64:
		if n < 0 {
			return 0
		}
		return uint64(n)
	case int:
		if n < 0 {
			return 0
		}
		return uint64(n)
	case int64:
		if n < 0 {
			return 0
		}
		return uint64(n)
	case uint64:
		return n
	default:
		return 0
	}
}

func toInt64(v any) int64 {
	switch n := v.(type) {
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return i
		}
		if f, err := n.Float64(); err == nil {
			return int64(f)
		}
		return 0
	case string:
		if i, err := strconv.ParseInt(n, 10, 64); err == nil {
			return i
		}
		return 0
	case float64:
		return int64(n)
	case int:
		return int64(n)
	case int64:
		return n
	case uint64:
		return int64(n)
	default:
		return 0
	}
}
