//! Single-flight OIDC/JWT bearer token provider and cache (`AC-01`..`AC-06`).

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use tokio::sync::Mutex;

use crate::error::ClientError;

/// Bearer access token returned by a [`TokenProvider`] with optional expiration timestamp.
#[derive(Clone, PartialEq, Eq)]
pub struct AccessToken {
    pub token: String,
    pub expires_at: Option<SystemTime>,
}

impl fmt::Debug for AccessToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AccessToken")
            .field("token", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

impl AccessToken {
    /// Creates an [`AccessToken`] with no expiry (cached until forced refresh).
    #[must_use]
    pub fn permanent(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
            expires_at: None,
        }
    }

    /// Creates an [`AccessToken`] that expires at `expires_at`.
    #[must_use]
    pub fn with_expiry(token: impl Into<String>, expires_at: SystemTime) -> Self {
        Self {
            token: token.into(),
            expires_at: Some(expires_at),
        }
    }
}

/// Boxed future returned by [`TokenProvider::get_token`].
pub type TokenFuture<'a> =
    Pin<Box<dyn Future<Output = Result<AccessToken, ClientError>> + Send + 'a>>;

/// Async bearer token provider supporting proactive refresh and forced refresh on `Unauthenticated`.
pub trait TokenProvider: Send + Sync {
    /// Returns a bearer token. When `force_refresh` is `true`, the provider must bypass any
    /// local cache and acquire a fresh token (e.g., after an `UNAUTHENTICATED` response).
    fn get_token(&self, force_refresh: bool) -> TokenFuture<'_>;
}

/// Wraps an async closure `Fn(bool) -> Fut` as a [`TokenProvider`].
pub struct FnTokenProvider<F> {
    func: F,
}

impl<F, Fut> FnTokenProvider<F>
where
    F: Fn(bool) -> Fut + Send + Sync,
    Fut: Future<Output = Result<AccessToken, ClientError>> + Send + 'static,
{
    /// Constructs a [`TokenProvider`] from an async closure.
    #[must_use]
    pub fn new(func: F) -> Arc<Self> {
        Arc::new(Self { func })
    }
}

impl<F, Fut> TokenProvider for FnTokenProvider<F>
where
    F: Fn(bool) -> Fut + Send + Sync,
    Fut: Future<Output = Result<AccessToken, ClientError>> + Send + 'static,
{
    fn get_token(&self, force_refresh: bool) -> TokenFuture<'_> {
        Box::pin((self.func)(force_refresh))
    }
}

/// Single-flight bearer token cache with proactive expiry refresh.
pub struct TokenCache {
    static_token: Option<String>,
    provider: Option<Arc<dyn TokenProvider>>,
    refresh_ahead: Duration,
    cached: Mutex<Option<AccessToken>>,
}

impl fmt::Debug for TokenCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenCache")
            .field("has_static_token", &self.static_token.is_some())
            .field("has_provider", &self.provider.is_some())
            .field("refresh_ahead", &self.refresh_ahead)
            .finish_non_exhaustive()
    }
}

/// Validates that a bearer token is non-empty visible ASCII without whitespace or control bytes.
pub(crate) fn validate_bearer_token(token: &str) -> Result<(), ClientError> {
    if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(ClientError::Unauthenticated {
            message:
                "bearer token must be non-empty visible ASCII without whitespace or control bytes"
                    .to_owned(),
        });
    }
    Ok(())
}

impl TokenCache {
    /// Creates a [`TokenCache`] from an optional static token and optional dynamic provider.
    #[must_use]
    pub fn new(
        static_token: Option<String>,
        provider: Option<Arc<dyn TokenProvider>>,
        refresh_ahead: Duration,
    ) -> Self {
        Self {
            static_token,
            provider,
            refresh_ahead,
            cached: Mutex::new(None),
        }
    }

    /// Returns `true` when a dynamic [`TokenProvider`] is configured.
    #[must_use]
    pub fn can_refresh(&self) -> bool {
        self.provider.is_some()
    }

    /// Returns the active bearer token, refreshing proactively when near expiry or when forced.
    pub async fn get_token(&self, force_refresh: bool) -> Result<Option<String>, ClientError> {
        let Some(provider) = &self.provider else {
            return self.validated_static_token();
        };
        let mut guard = self.cached.lock().await;
        if !force_refresh
            && let Some(existing) = guard.as_ref()
            && !self.is_expiring(existing)
        {
            return Ok(Some(existing.token.clone()));
        }
        if force_refresh {
            *guard = None;
        }
        Self::fetch_and_cache(provider.as_ref(), &mut guard, force_refresh).await
    }

    /// Forces a token refresh only when the cached token still matches `failed_token` (or is
    /// absent/expired), coalescing concurrent `UNAUTHENTICATED` retries into a single refresh.
    pub async fn refresh_if_matches(
        &self,
        failed_token: Option<&str>,
    ) -> Result<Option<String>, ClientError> {
        let Some(provider) = &self.provider else {
            return self.validated_static_token();
        };
        let mut guard = self.cached.lock().await;
        if let Some(failed) = failed_token
            && let Some(existing) = guard.as_ref()
            && existing.token != failed
            && !Self::is_expired(existing)
        {
            return Ok(Some(existing.token.clone()));
        }
        *guard = None;
        Self::fetch_and_cache(provider.as_ref(), &mut guard, true).await
    }

    fn validated_static_token(&self) -> Result<Option<String>, ClientError> {
        let Some(tok) = &self.static_token else {
            return Ok(None);
        };
        validate_bearer_token(tok)?;
        Ok(Some(tok.clone()))
    }

    async fn fetch_and_cache(
        provider: &dyn TokenProvider,
        guard: &mut Option<AccessToken>,
        force_refresh: bool,
    ) -> Result<Option<String>, ClientError> {
        let fresh = provider.get_token(force_refresh).await?;
        validate_bearer_token(&fresh.token)?;
        let token_str = fresh.token.clone();
        *guard = Some(fresh);
        Ok(Some(token_str))
    }

    fn is_expiring(&self, tok: &AccessToken) -> bool {
        tok.expires_at.is_some_and(|exp| {
            let threshold = SystemTime::now()
                .checked_add(self.refresh_ahead)
                .unwrap_or(exp);
            exp <= threshold
        })
    }

    fn is_expired(tok: &AccessToken) -> bool {
        tok.expires_at.is_some_and(|exp| exp <= SystemTime::now())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use std::time::{Duration, SystemTime};

    use tokio::sync::{Barrier, Notify};

    use super::{AccessToken, FnTokenProvider, TokenCache, validate_bearer_token};
    use crate::error::ClientError;

    #[tokio::test]
    async fn refresh_if_matches_coalesces_concurrent_unauthenticated_storm() {
        let calls = Arc::new(AtomicU32::new(0));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let calls_cl = Arc::clone(&calls);
        let started_cl = Arc::clone(&started);
        let release_cl = Arc::clone(&release);
        let provider = FnTokenProvider::new(move |force_refresh: bool| {
            let calls_cl = Arc::clone(&calls_cl);
            let started_cl = Arc::clone(&started_cl);
            let release_cl = Arc::clone(&release_cl);
            async move {
                let n = calls_cl.fetch_add(1, Ordering::SeqCst) + 1;
                if force_refresh {
                    started_cl.notify_one();
                    release_cl.notified().await;
                    // Short TTL (< refresh_ahead) must still coalesce concurrent callers.
                    return Ok(AccessToken::with_expiry(
                        format!("fresh-{n}"),
                        SystemTime::now() + Duration::from_secs(15),
                    ));
                }
                Ok(AccessToken::with_expiry(
                    format!("stale-{n}"),
                    SystemTime::now() + Duration::from_secs(3600),
                ))
            }
        });

        let cache = Arc::new(TokenCache::new(
            None,
            Some(provider),
            Duration::from_secs(60),
        ));
        assert_eq!(
            cache.get_token(false).await.unwrap().as_deref(),
            Some("stale-1")
        );

        let workers = 12;
        let barrier = Arc::new(Barrier::new(workers + 1));
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            let cache_cl = Arc::clone(&cache);
            let barrier_cl = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                barrier_cl.wait().await;
                cache_cl.refresh_if_matches(Some("stale-1")).await
            }));
        }

        barrier.wait().await;
        started.notified().await;
        release.notify_one();

        for h in handles {
            assert_eq!(h.await.unwrap().unwrap().as_deref(), Some("fresh-2"));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn refresh_evicts_rejected_token_on_error_and_cancellation() {
        let fail_next = Arc::new(AtomicBool::new(false));
        let block_next = Arc::new(AtomicBool::new(false));
        let entered = Arc::new(Notify::new());
        let calls = Arc::new(AtomicU32::new(0));

        let fail_cl = Arc::clone(&fail_next);
        let block_cl = Arc::clone(&block_next);
        let entered_cl = Arc::clone(&entered);
        let calls_cl = Arc::clone(&calls);
        let provider = FnTokenProvider::new(move |_force_refresh: bool| {
            let fail = fail_cl.swap(false, Ordering::SeqCst);
            let block = block_cl.swap(false, Ordering::SeqCst);
            let entered_cl = Arc::clone(&entered_cl);
            let n = calls_cl.fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                if block {
                    entered_cl.notify_one();
                    std::future::pending::<()>().await;
                }
                if fail {
                    return Err(ClientError::Unauthenticated {
                        message: "idp down".to_owned(),
                    });
                }
                Ok(AccessToken::permanent(format!("tok-{n}")))
            }
        });

        let cache = Arc::new(TokenCache::new(
            None,
            Some(provider),
            Duration::from_secs(60),
        ));
        assert_eq!(
            cache.get_token(false).await.unwrap().as_deref(),
            Some("tok-1")
        );

        // 1. Error during forced refresh must evict tok-1.
        fail_next.store(true, Ordering::SeqCst);
        assert!(cache.refresh_if_matches(Some("tok-1")).await.is_err());
        assert_eq!(
            cache.get_token(false).await.unwrap().as_deref(),
            Some("tok-3")
        );

        // 2. Cancellation during forced refresh must evict tok-3.
        block_next.store(true, Ordering::SeqCst);
        let cache_cl = Arc::clone(&cache);
        let handle = tokio::spawn(async move { cache_cl.refresh_if_matches(Some("tok-3")).await });
        entered.notified().await;
        handle.abort();
        let _ = handle.await;

        assert_eq!(
            cache.get_token(false).await.unwrap().as_deref(),
            Some("tok-5")
        );
        assert_eq!(calls.load(Ordering::SeqCst), 5);
    }

    #[tokio::test]
    async fn validates_static_and_dynamic_bearer_tokens() {
        for bad in ["", "   ", "tok\n", "tok\r\nX-Injected: 1", "a b", "tök"] {
            assert!(matches!(
                validate_bearer_token(bad),
                Err(ClientError::Unauthenticated { .. })
            ));
            let static_cache = TokenCache::new(Some(bad.to_owned()), None, Duration::from_secs(60));
            assert!(matches!(
                static_cache.get_token(false).await,
                Err(ClientError::Unauthenticated { .. })
            ));
        }

        let bad_first = Arc::new(AtomicBool::new(true));
        let bad_cl = Arc::clone(&bad_first);
        let provider = FnTokenProvider::new(move |_| {
            let bad = bad_cl.swap(false, Ordering::SeqCst);
            async move {
                if bad {
                    Ok(AccessToken::permanent("bad\ntoken"))
                } else {
                    Ok(AccessToken::permanent("good.jwt-token_123"))
                }
            }
        });
        let cache = TokenCache::new(None, Some(provider), Duration::from_secs(60));
        assert!(matches!(
            cache.get_token(false).await,
            Err(ClientError::Unauthenticated { .. })
        ));
        assert_eq!(
            cache.get_token(false).await.unwrap().as_deref(),
            Some("good.jwt-token_123")
        );
    }
}
