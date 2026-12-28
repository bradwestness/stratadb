package stratadb

import (
	"context"
	"strings"
	"sync"
	"time"
)

// AccessToken holds a bearer token with an optional expiry timestamp.
type AccessToken struct {
	Token     string
	ExpiresAt time.Time
}

// TokenProvider acquires or refreshes bearer tokens. When forceRefresh is true,
// the provider must bypass any local cache (e.g., after an HTTP 401 response).
type TokenProvider func(ctx context.Context, forceRefresh bool) (AccessToken, error)

type tokenCache struct {
	staticToken  string
	provider     TokenProvider
	refreshAhead time.Duration
	mu           sync.Mutex
	cached       AccessToken
	hasCached    bool
}

func newTokenCache(staticToken string, provider TokenProvider, refreshAhead time.Duration) *tokenCache {
	if refreshAhead <= 0 {
		refreshAhead = 60 * time.Second
	}
	return &tokenCache{
		staticToken:  staticToken,
		provider:     provider,
		refreshAhead: refreshAhead,
	}
}

func (tc *tokenCache) canRefresh() bool {
	return tc.provider != nil
}

func (tc *tokenCache) getToken(ctx context.Context, forceRefresh bool) (string, error) {
	if tc.provider == nil {
		return tc.staticToken, nil
	}
	tc.mu.Lock()
	defer tc.mu.Unlock()

	if !forceRefresh && tc.hasCached && !tc.isExpiring(tc.cached) {
		return tc.cached.Token, nil
	}
	fresh, err := tc.provider(ctx, forceRefresh)
	if err != nil {
		return "", &StrataError{
			Kind:     "Unauthenticated",
			Reason:   "TOKEN_PROVIDER_ERROR",
			Message:  err.Error(),
			Attempts: 1,
		}
	}
	if strings.TrimSpace(fresh.Token) == "" {
		return "", &StrataError{
			Kind:     "Unauthenticated",
			Reason:   "EMPTY_TOKEN",
			Message:  "token provider returned an empty token",
			Attempts: 1,
		}
	}
	tc.cached = fresh
	tc.hasCached = true
	return fresh.Token, nil
}

func (tc *tokenCache) isExpiring(tok AccessToken) bool {
	return !tok.ExpiresAt.IsZero() && !time.Now().Add(tc.refreshAhead).Before(tok.ExpiresAt)
}
