package stratadb

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// AccessToken holds a bearer token with an optional expiry timestamp.
type AccessToken struct {
	Token     string
	ExpiresAt time.Time
}

// String redacts the raw bearer token so accidental %s/%v logging never exposes credentials.
func (t AccessToken) String() string {
	return fmt.Sprintf("AccessToken{Token:<redacted>, ExpiresAt:%s}", t.ExpiresAt.Format(time.RFC3339))
}

// GoString redacts the raw bearer token for %#v formatting.
func (t AccessToken) GoString() string {
	return t.String()
}

// TokenProvider acquires or refreshes bearer tokens. When forceRefresh is true,
// the provider must bypass any local cache (e.g., after an HTTP 401 response).
type TokenProvider func(ctx context.Context, forceRefresh bool) (AccessToken, error)

// ValidateBearerToken enforces non-empty visible ASCII (`0x21..=0x7E`, no whitespace or CTLs).
func ValidateBearerToken(token string) error {
	if token == "" {
		return &StrataError{
			Kind:     "Unauthenticated",
			Reason:   "EMPTY_TOKEN",
			Message:  "bearer token must not be empty",
			Attempts: 1,
		}
	}
	for i := 0; i < len(token); i++ {
		b := token[i]
		if b < 0x21 || b > 0x7E {
			return &StrataError{
				Kind:     "Unauthenticated",
				Reason:   "INVALID_TOKEN",
				Message:  "bearer token contains invalid non-ASCII or whitespace characters",
				Attempts: 1,
			}
		}
	}
	return nil
}

type tokenCache struct {
	staticToken  string
	staticErr    error
	provider     TokenProvider
	refreshAhead time.Duration
	mu           sync.Mutex
	cached       AccessToken
	hasCached    bool
}

func newTokenCache(staticToken string, provider TokenProvider, refreshAhead time.Duration) *tokenCache {
	if refreshAhead <= 0 {
		refreshAhead = 5 * time.Minute
	}
	var staticErr error
	if staticToken != "" {
		staticErr = ValidateBearerToken(staticToken)
	}
	return &tokenCache{
		staticToken:  staticToken,
		staticErr:    staticErr,
		provider:     provider,
		refreshAhead: refreshAhead,
	}
}

func (tc *tokenCache) canRefresh() bool {
	return tc.provider != nil
}

func (tc *tokenCache) getToken(ctx context.Context, forceRefresh bool) (string, error) {
	if tc.provider == nil {
		if tc.staticErr != nil {
			return "", tc.staticErr
		}
		return tc.staticToken, nil
	}
	tc.mu.Lock()
	defer tc.mu.Unlock()

	if !forceRefresh && tc.hasCached && !tc.isExpiring(tc.cached) {
		return tc.cached.Token, nil
	}
	if forceRefresh {
		tc.hasCached = false
		tc.cached = AccessToken{}
	}
	return tc.fetchLocked(ctx, forceRefresh)
}

// refreshIfMatches coalesces concurrent 401 storms: if another goroutine already rotated away
// from rejectedToken to a non-expired token, returns the rotated token without re-calling provider.
func (tc *tokenCache) refreshIfMatches(ctx context.Context, rejectedToken string) (string, error) {
	if tc.provider == nil {
		if tc.staticErr != nil {
			return "", tc.staticErr
		}
		return tc.staticToken, nil
	}
	tc.mu.Lock()
	defer tc.mu.Unlock()

	if tc.hasCached &&
		tc.cached.Token != rejectedToken &&
		(tc.cached.ExpiresAt.IsZero() || time.Now().Before(tc.cached.ExpiresAt)) {
		return tc.cached.Token, nil
	}
	tc.hasCached = false
	tc.cached = AccessToken{}
	return tc.fetchLocked(ctx, true)
}

func (tc *tokenCache) fetchLocked(ctx context.Context, forceRefresh bool) (string, error) {
	fresh, err := tc.provider(ctx, forceRefresh)
	if err != nil {
		return "", &StrataError{
			Kind:     "Unauthenticated",
			Reason:   "TOKEN_PROVIDER_ERROR",
			Message:  err.Error(),
			Attempts: 1,
		}
	}
	if err := ValidateBearerToken(fresh.Token); err != nil {
		return "", err
	}
	tc.cached = fresh
	tc.hasCached = true
	return fresh.Token, nil
}

func (tc *tokenCache) isExpiring(tok AccessToken) bool {
	return !tok.ExpiresAt.IsZero() && !time.Now().Add(tc.refreshAhead).Before(tok.ExpiresAt)
}
