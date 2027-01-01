package stratadb

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"net/url"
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

func parseValidatedEndpoint(raw string) (string, string, string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", "", "", false
	}
	for i := 0; i < len(trimmed); i++ {
		if trimmed[i] <= 0x20 || trimmed[i] == 0x7f {
			return "", "", "", false
		}
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", "", "", false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", "", "", false
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return "", "", "", false
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return "", "", "", false
	}
	return scheme + "://" + u.Host, scheme, host, true
}

func normalizeEndpointURL(raw string) string {
	if norm, _, _, ok := parseValidatedEndpoint(raw); ok {
		return norm
	}
	return strings.TrimRight(strings.TrimSpace(raw), "/")
}

func isHTTPEndpoint(raw string) bool {
	_, _, _, ok := parseValidatedEndpoint(raw)
	return ok
}

type cachedSchema struct {
	spec      map[string]any
	fetchedAt time.Time
}

type replicaEndpoint struct {
	addr string
	zone string
}

type partitionRouteEntry struct {
	partitionID string
	ownerAddr   string
	ownerZone   string
	replicas    []replicaEndpoint
}

type routingState struct {
	mu           sync.Mutex
	seeds        []string
	trustedHosts map[string]bool
	requireTLS   bool
	zone         string
	failures     map[string]int
	routes       map[string][]partitionRouteEntry
	schemas      map[string]cachedSchema
	cursor       int
}

func newRoutingState(primary string, additional []string, zone string) *routingState {
	seeds := []string{normalizeEndpointURL(primary)}
	seen := map[string]bool{seeds[0]: true}
	for _, ep := range additional {
		norm := normalizeEndpointURL(ep)
		if norm != "" && !seen[norm] {
			seeds = append(seeds, norm)
			seen[norm] = true
		}
	}
	trusted := map[string]bool{}
	requireTLS := false
	for _, s := range seeds {
		if _, scheme, host, ok := parseValidatedEndpoint(s); ok {
			if scheme == "https" {
				requireTLS = true
			}
			trusted[host] = true
			if host == "localhost" || host == "127.0.0.1" || host == "::1" {
				trusted["localhost"] = true
				trusted["127.0.0.1"] = true
				trusted["::1"] = true
			}
		}
	}
	return &routingState{
		seeds:        seeds,
		trustedHosts: trusted,
		requireTLS:   requireTLS,
		zone:         strings.TrimSpace(zone),
		failures:     map[string]int{},
		routes:       map[string][]partitionRouteEntry{},
		schemas:      map[string]cachedSchema{},
	}
}

func (r *routingState) validateRouteEndpoint(raw string) (string, bool) {
	norm, scheme, host, ok := parseValidatedEndpoint(raw)
	if !ok {
		return "", false
	}
	if r.requireTLS && scheme != "https" {
		return "", false
	}
	if !r.trustedHosts[host] {
		return "", false
	}
	return norm, true
}

func (r *routingState) selectEndpoint(ksKey, partitionID string, eventual bool) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if parts := r.routes[ksKey]; len(parts) > 0 {
		chosen := parts[0]
		if partitionID != "" {
			for _, p := range parts {
				if p.partitionID == partitionID {
					chosen = p
					break
				}
			}
		}
		if eventual {
			if r.zone != "" {
				for _, rep := range chosen.replicas {
					if rep.zone == r.zone && rep.addr != "" {
						return rep.addr
					}
				}
				if chosen.ownerZone == r.zone && chosen.ownerAddr != "" {
					return chosen.ownerAddr
				}
			}
			for _, rep := range chosen.replicas {
				if rep.addr != "" {
					return rep.addr
				}
			}
		}
		if chosen.ownerAddr != "" {
			return chosen.ownerAddr
		}
	}
	return r.seeds[r.cursor%len(r.seeds)]
}

func (r *routingState) selectFallbackEndpoint(ksKey, partitionID, prevEndpoint string) string {
	owner := r.selectEndpoint(ksKey, partitionID, false)
	if owner != prevEndpoint {
		return owner
	}
	r.mu.Lock()
	for _, p := range r.routes[ksKey] {
		if p.ownerAddr != "" && p.ownerAddr != prevEndpoint {
			r.mu.Unlock()
			return p.ownerAddr
		}
	}
	r.mu.Unlock()
	return r.nextAlternateSeed(prevEndpoint)
}

func (r *routingState) updateRoutes(ksKey string, resp map[string]any) {
	parts, ok := resp["partitions"].([]any)
	if !ok {
		return
	}
	var parsed []partitionRouteEntry
	for _, p := range parts {
		m, ok := p.(map[string]any)
		if !ok {
			continue
		}
		if sealed, _ := m["sealed"].(bool); sealed {
			continue
		}
		pid, _ := m["partition_id"].(string)
		ownerRaw, _ := m["owner_addr"].(string)
		ownerAddr := ""
		if valid, ok := r.validateRouteEndpoint(ownerRaw); ok {
			ownerAddr = valid
		}
		ownerZone, _ := m["owner_zone"].(string)
		repAddrs, _ := m["replica_addrs"].([]any)
		repZones, _ := m["replica_zones"].([]any)
		var replicas []replicaEndpoint
		for i, ra := range repAddrs {
			if s, ok := ra.(string); ok {
				if valid, vok := r.validateRouteEndpoint(s); vok {
					rz := ""
					if i < len(repZones) {
						rz, _ = repZones[i].(string)
					}
					replicas = append(replicas, replicaEndpoint{addr: valid, zone: rz})
				}
			}
		}
		if ownerAddr != "" || len(replicas) > 0 {
			parsed = append(parsed, partitionRouteEntry{
				partitionID: pid,
				ownerAddr:   ownerAddr,
				ownerZone:   ownerZone,
				replicas:    replicas,
			})
		}
	}
	if len(parsed) > 0 {
		r.mu.Lock()
		r.routes[ksKey] = parsed
		r.mu.Unlock()
	}
}

func (r *routingState) resolveRedirect(ksKey, partitionID string, parsed map[string]any, fallback string) string {
	if moved, ok := parsed["moved"].(map[string]any); ok {
		r.updateRoutes(ksKey, moved)
	}
	if valid, ok := r.validateRouteEndpoint(fallback); ok {
		return valid
	}
	if no, ok := parsed["not_owner"].(map[string]any); ok {
		if owner, ok := no["owner_node"].(string); ok {
			if valid, vok := r.validateRouteEndpoint(owner); vok {
				return valid
			}
		}
		if hints, ok := no["replica_hints"].([]any); ok {
			for _, h := range hints {
				if hs, ok := h.(string); ok {
					if valid, vok := r.validateRouteEndpoint(hs); vok {
						return valid
					}
				}
			}
		}
	}
	return r.selectEndpoint(ksKey, partitionID, false)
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
	if r.failures[endpoint] >= 2 && (len(r.seeds) > 1 || (len(r.seeds) == 1 && endpoint != r.seeds[0])) {
		r.failures[endpoint] = 0
		r.evictEndpointLocked(endpoint)
		return true
	}
	return false
}

func (r *routingState) evictEndpointLocked(endpoint string) {
	for ksKey, parts := range r.routes {
		kept := parts[:0]
		for _, p := range parts {
			if p.ownerAddr == endpoint {
				p.ownerAddr = ""
			}
			if len(p.replicas) > 0 {
				keptReps := p.replicas[:0]
				for _, rep := range p.replicas {
					if rep.addr != endpoint {
						keptReps = append(keptReps, rep)
					}
				}
				p.replicas = keptReps
			}
			if p.ownerAddr != "" || len(p.replicas) > 0 {
				kept = append(kept, p)
			}
		}
		if len(kept) == 0 {
			delete(r.routes, ksKey)
		} else {
			r.routes[ksKey] = kept
		}
	}
}

func (r *routingState) nextAlternateSeed(current string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.seeds) == 0 {
		return current
	}
	if len(r.seeds) == 1 {
		if r.seeds[0] != "" && r.seeds[0] != current {
			return r.seeds[0]
		}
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

func (c *Client) extractKsKey(payload map[string]any) string {
	switch ks := payload["keyspace"].(type) {
	case map[string]string:
		return ks["namespace"] + "/" + ks["keyspace"]
	case map[string]any:
		ns, _ := ks["namespace"].(string)
		k, _ := ks["keyspace"].(string)
		if ns != "" && k != "" {
			return ns + "/" + k
		}
	}
	return c.defaultKeyspace["namespace"] + "/" + c.defaultKeyspace["keyspace"]
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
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
