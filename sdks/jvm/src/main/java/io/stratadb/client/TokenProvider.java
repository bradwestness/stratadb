package io.stratadb.client;

import java.time.Duration;
import java.time.Instant;

/**
 * Functional OIDC/JWT token provider supporting proactive expiry refresh and forced refresh on
 * HTTP 401 Unauthenticated ({@code AC-01}..{@code AC-06}).
 */
@FunctionalInterface
public interface TokenProvider {
    record AccessToken(String token, Instant expiresAt) {
        public static AccessToken of(String token) {
            return new AccessToken(token, null);
        }

        public static AccessToken of(String token, Instant expiresAt) {
            return new AccessToken(token, expiresAt);
        }

        @Override
        public String toString() {
            return "AccessToken[token=<redacted>, expiresAt=" + expiresAt + "]";
        }
    }

    AccessToken getToken(boolean forceRefresh) throws Exception;

    final class TokenCache {
        private final String staticToken;
        private final TokenProvider provider;
        private final Duration refreshAhead;
        private AccessToken cached;

        public TokenCache(String staticToken, TokenProvider provider, Duration refreshAhead) {
            this.staticToken = staticToken;
            this.provider = provider;
            this.refreshAhead =
                    refreshAhead == null || refreshAhead.isNegative()
                            ? Duration.ofMinutes(5)
                            : refreshAhead;
        }

        public boolean canRefresh() {
            return provider != null;
        }

        public synchronized String getToken(boolean forceRefresh) {
            if (provider == null) {
                if (staticToken == null) {
                    return null;
                }
                validateToken(staticToken);
                return staticToken;
            }
            if (!forceRefresh && cached != null && !isExpiring(cached)) {
                return cached.token();
            }
            if (forceRefresh) {
                cached = null;
            }
            return fetchAndCache(forceRefresh);
        }

        /**
         * Forces a token refresh only when the cached token still matches {@code failedToken}
         * (or is absent/expired), coalescing concurrent 401 refresh storms.
         */
        public synchronized String refreshIfMatches(String failedToken) {
            if (provider == null) {
                if (staticToken == null) {
                    return null;
                }
                validateToken(staticToken);
                return staticToken;
            }
            if (failedToken != null
                    && cached != null
                    && !cached.token().equals(failedToken)
                    && !isExpired(cached)) {
                return cached.token();
            }
            cached = null;
            return fetchAndCache(true);
        }

        static void validateToken(String token) {
            if (token == null || token.isEmpty()) {
                throw new StrataException(
                        "Unauthenticated",
                        "invalid bearer token",
                        "INVALID_TOKEN",
                        false,
                        1,
                        null);
            }
            for (int i = 0; i < token.length(); i++) {
                char ch = token.charAt(i);
                if (ch < 0x21 || ch > 0x7E) {
                    throw new StrataException(
                            "Unauthenticated",
                            "bearer token contains invalid characters",
                            "INVALID_TOKEN",
                            false,
                            1,
                            null);
                }
            }
        }

        private String fetchAndCache(boolean forceRefresh) {
            try {
                AccessToken fresh = provider.getToken(forceRefresh);
                if (fresh == null || fresh.token() == null || fresh.token().isBlank()) {
                    throw new StrataException(
                            "Unauthenticated",
                            "token provider returned an empty token",
                            "EMPTY_TOKEN",
                            false,
                            1,
                            null);
                }
                validateToken(fresh.token());
                cached = fresh;
                return fresh.token();
            } catch (StrataException se) {
                throw se;
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new StrataException(
                        "Unauthenticated",
                        ex.getMessage() == null ? "token provider interrupted" : ex.getMessage(),
                        "INTERRUPTED",
                        false,
                        1,
                        null);
            } catch (Exception ex) {
                throw new StrataException(
                        "Unauthenticated",
                        ex.getMessage() == null ? ex.toString() : ex.getMessage(),
                        "TOKEN_PROVIDER_ERROR",
                        false,
                        1,
                        null);
            }
        }

        private boolean isExpiring(AccessToken tok) {
            return tok.expiresAt() != null
                    && !Instant.now().plus(refreshAhead).isBefore(tok.expiresAt());
        }

        private static boolean isExpired(AccessToken tok) {
            return tok.expiresAt() != null && !Instant.now().isBefore(tok.expiresAt());
        }
    }
}
