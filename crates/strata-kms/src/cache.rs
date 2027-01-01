//! Optional TTL- and capacity-bounded DEK unwrap cache decorating any [`KeyManagementService`].

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use strata_node::security::{
    DEK_LEN, KeyManagementService, SecurityError, WrappedDek, zeroize_bytes,
};

/// Default maximum cached unwrapped DEKs held in memory.
pub const DEFAULT_CACHE_CAPACITY: usize = 4_096;

#[derive(Hash, PartialEq, Eq)]
struct CacheKey {
    key_id: String,
    wrapped_key: Vec<u8>,
}

struct CacheEntry {
    dek: [u8; DEK_LEN],
    expires_at: Instant,
}

impl Drop for CacheEntry {
    fn drop(&mut self) {
        zeroize_bytes(&mut self.dek);
    }
}

/// Thread-safe, TTL-bounded DEK unwrap cache reducing round-trips to remote cloud KMS APIs.
///
/// `wrap_dek` always forwards to the inner KMS and caches the newly wrapped DEK for `ttl`;
/// `unwrap_dek` serves cached entries for `ttl` up to `max_entries`. Setting `ttl = ZERO`
/// disables caching cleanly. All cached plaintext DEKs are zeroized on eviction or drop.
pub struct CachingKms<K> {
    inner: K,
    ttl: Duration,
    max_entries: usize,
    entries: Mutex<HashMap<CacheKey, CacheEntry>>,
}

impl<K: KeyManagementService> CachingKms<K> {
    /// Wraps `inner` with a DEK unwrap cache expiring after `ttl` (bounded to `max_entries`).
    #[must_use]
    pub fn new(inner: K, ttl: Duration, max_entries: usize) -> Self {
        Self {
            inner,
            ttl,
            max_entries: max_entries.max(1),
            entries: Mutex::new(HashMap::new()),
        }
    }

    /// Clears all cached plaintext DEKs immediately (e.g., on key rotation or revocation).
    pub fn clear(&self) {
        let mut guard = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.clear();
    }

    /// Returns the number of currently cached DEK entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// Returns `true` when no DEK entries are cached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<K: KeyManagementService> KeyManagementService for CachingKms<K> {
    fn wrap_dek(
        &self,
        key_id: &str,
        plaintext_dek: &[u8; DEK_LEN],
    ) -> Result<WrappedDek, SecurityError> {
        let wrapped = self.inner.wrap_dek(key_id, plaintext_dek)?;
        if !self.ttl.is_zero() {
            let now = Instant::now();
            self.insert_cached(&wrapped, *plaintext_dek, now);
        }
        Ok(wrapped)
    }

    fn unwrap_dek(&self, wrapped: &WrappedDek) -> Result<[u8; DEK_LEN], SecurityError> {
        if self.ttl.is_zero() {
            return self.inner.unwrap_dek(wrapped);
        }
        let now = Instant::now();
        let lookup = CacheKey {
            key_id: wrapped.key_id.clone(),
            wrapped_key: wrapped.wrapped_key.clone(),
        };
        {
            let mut guard = self
                .entries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(entry) = guard.get(&lookup) {
                if now < entry.expires_at {
                    return Ok(entry.dek);
                }
                guard.remove(&lookup);
            }
        }
        let dek = self.inner.unwrap_dek(wrapped)?;
        self.insert_cached(wrapped, dek, now);
        Ok(dek)
    }
}

impl<K> CachingKms<K> {
    fn insert_cached(&self, wrapped: &WrappedDek, dek: [u8; DEK_LEN], now: Instant) {
        let mut guard = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.len() >= self.max_entries {
            guard.retain(|_, v| now < v.expires_at);
            if guard.len() >= self.max_entries {
                guard.clear();
            }
        }
        guard.insert(
            CacheKey {
                key_id: wrapped.key_id.clone(),
                wrapped_key: wrapped.wrapped_key.clone(),
            },
            CacheEntry {
                dek,
                expires_at: now + self.ttl,
            },
        );
    }
}
