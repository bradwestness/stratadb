package stratadb

import (
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"sync"
	"time"
)

const (
	// MaxImmediateRedirects is the cap on immediate Moved/NotOwner redirects before backoff.
	MaxImmediateRedirects = 3
	// SchemaCacheTTL is the 10 s DescribeKeyspace schema cache TTL (`IX-01`..`IX-06`).
	SchemaCacheTTL = 10 * time.Second
)

// QueryRecommendation is a local query-metrics advisor suggestion (`QM-03`..`QM-04`).
type QueryRecommendation struct {
	Code     string
	Severity string
	Message  string
}

// ValidateTTL enforces whole seconds >= 1 (`TT-05`), rejecting zero or sub-second durations.
func ValidateTTL(d time.Duration) (uint64, error) {
	if d < time.Second || d%time.Second != 0 {
		return 0, &StrataError{
			Kind:     "InvalidArgument",
			Reason:   "INVALID_TTL",
			Message:  fmt.Sprintf("TTL must be whole seconds >= 1s (got %s)", d),
			Attempts: 1,
		}
	}
	return uint64(d / time.Second), nil
}

// NormalizeKeyComponents converts time.Time to UTC `$ts` micros and rejects NaN / u64 > i64::MAX.
func NormalizeKeyComponents(key []any) ([]any, error) {
	out := make([]any, len(key))
	for i, part := range key {
		switch v := part.(type) {
		case time.Time:
			out[i] = map[string]any{"$ts": v.UTC().UnixMicro()}
		case float64:
			if math.IsNaN(v) {
				return nil, &StrataError{Kind: "InvalidArgument", Reason: "INVALID_FLOAT", Message: "NaN is rejected in tuple keys", Attempts: 1}
			}
			out[i] = v
		case float32:
			if math.IsNaN(float64(v)) {
				return nil, &StrataError{Kind: "InvalidArgument", Reason: "INVALID_FLOAT", Message: "NaN is rejected in tuple keys", Attempts: 1}
			}
			out[i] = v
		case uint64:
			if v > math.MaxInt64 {
				return nil, &StrataError{Kind: "InvalidArgument", Reason: "INT_OVERFLOW", Message: "uint64 values exceeding MaxInt64 are rejected in tuple keys", Attempts: 1}
			}
			out[i] = int64(v)
		default:
			out[i] = part
		}
	}
	return out, nil
}

// AnalyzeQuery evaluates server scan metrics and emits local recommendations (`QM-03`..`QM-04`).
func AnalyzeQuery(metrics *QueryMetrics, hasFilter bool) []QueryRecommendation {
	if metrics == nil {
		return nil
	}
	var recs []QueryRecommendation
	minDenom := metrics.DocsReturned
	if minDenom < 1 {
		minDenom = 1
	}
	if hasFilter && metrics.KeysExamined >= 100 && metrics.KeysExamined >= minDenom*10 {
		recs = append(recs, QueryRecommendation{
			Code:     "LOW_SELECTIVITY_FILTER",
			Severity: "warn",
			Message:  fmt.Sprintf("Filter examined %d keys for %d returned docs; consider a secondary index or tighter key prefix.", metrics.KeysExamined, metrics.DocsReturned),
		})
	}
	if metrics.Seeks > 16 {
		recs = append(recs, QueryRecommendation{
			Code:     "HIGH_SEEK_COUNT",
			Severity: "info",
			Message:  fmt.Sprintf("Scan performed %d seeks; consider narrowing wildcard positions.", metrics.Seeks),
		})
	}
	return recs
}

func computeBackoff(attempt int, retryAfterMs int) time.Duration {
	if retryAfterMs > 0 {
		jitter := 1.0 + rand.Float64()*0.2
		ms := int(math.Round(float64(retryAfterMs) * jitter))
		if ms < 1 {
			ms = 1
		}
		return time.Duration(ms) * time.Millisecond
	}
	shift := attempt - 1
	if shift < 0 {
		shift = 0
	}
	if shift > 6 {
		shift = 6
	}
	ceiling := min(50*(1<<shift), 2000)
	ms := rand.IntN(ceiling) + 1
	return time.Duration(ms) * time.Millisecond
}

func normalizeEndpointURL(raw string) string {
	return strings.TrimRight(strings.TrimSpace(raw), "/")
}

func isHTTPEndpoint(raw string) bool {
	lower := strings.ToLower(strings.TrimSpace(raw))
	return strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://")
}

type cachedSchema struct {
	spec      map[string]any
	fetchedAt time.Time
}

type routingState struct {
	mu       sync.Mutex
	seeds    []string
	failures map[string]int
	owners   map[string]string
	schemas  map[string]cachedSchema
	cursor   int
}

func newRoutingState(primary string, additional []string) *routingState {
	seeds := []string{normalizeEndpointURL(primary)}
	seen := map[string]bool{seeds[0]: true}
	for _, ep := range additional {
		norm := normalizeEndpointURL(ep)
		if norm != "" && !seen[norm] {
			seeds = append(seeds, norm)
			seen[norm] = true
		}
	}
	return &routingState{
		seeds:    seeds,
		failures: map[string]int{},
		owners:   map[string]string{},
		schemas:  map[string]cachedSchema{},
	}
}

func (r *routingState) selectEndpoint(ksKey string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if owner, ok := r.owners[ksKey]; ok && owner != "" {
		return owner
	}
	return r.seeds[r.cursor%len(r.seeds)]
}

func (r *routingState) updateRoutes(ksKey string, resp map[string]any) {
	parts, ok := resp["partitions"].([]any)
	if !ok {
		return
	}
	for _, p := range parts {
		if m, ok := p.(map[string]any); ok {
			if owner, ok := m["owner_addr"].(string); ok && isHTTPEndpoint(owner) {
				r.mu.Lock()
				r.owners[ksKey] = normalizeEndpointURL(owner)
				r.mu.Unlock()
				return
			}
		}
	}
}

func (r *routingState) recordSuccess(endpoint string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.failures, endpoint)
}

func (r *routingState) recordFailure(endpoint string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures[endpoint]++
	if r.failures[endpoint] >= 2 && len(r.seeds) > 1 {
		r.failures[endpoint] = 0
		return true
	}
	return false
}

func (r *routingState) nextAlternateSeed(current string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.seeds) <= 1 {
		return current
	}
	for i := 0; i < len(r.seeds); i++ {
		r.cursor = (r.cursor + 1) % len(r.seeds)
		if r.seeds[r.cursor] != current {
			return r.seeds[r.cursor]
		}
	}
	return current
}

func (r *routingState) getCachedSchema(ksKey string) (map[string]any, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.schemas[ksKey]
	if !ok {
		return nil, false
	}
	if time.Since(entry.fetchedAt) > SchemaCacheTTL {
		delete(r.schemas, ksKey)
		return nil, false
	}
	return entry.spec, true
}

func (r *routingState) putCachedSchema(ksKey string, spec map[string]any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.schemas[ksKey] = cachedSchema{spec: spec, fetchedAt: time.Now()}
}
