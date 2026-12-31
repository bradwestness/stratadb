//! Deterministic bounded LRU document cache and memory policy for stateless `oblog` partitions.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use strata_substrate::{Epoch, LogPosition};

use super::WarmDocument;

/// Default bounded LRU read-cache capacity per stateless partition (`16 MiB`).
pub const DEFAULT_OBLOG_MAX_CACHED_BYTES: usize = 16 * 1024 * 1024;

/// Default maximum in-memory committed frames retained for fast tailing (`4096`).
pub const DEFAULT_OBLOG_MAX_COMMITTED_FRAMES: usize = 4_096;

/// Default dirty-overlay document count that triggers automatic SST folding (`256`).
pub const DEFAULT_OBLOG_FOLD_THRESHOLD_ENTRIES: usize = 256;

/// Default dirty-overlay byte size that triggers automatic SST folding (`4 MiB`).
pub const DEFAULT_OBLOG_FOLD_THRESHOLD_BYTES: usize = 4 * 1024 * 1024;

/// Memory and SST-folding thresholds for one stateless [`super::OblogOwner`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OblogMemoryPolicy {
    pub max_cached_bytes: usize,
    pub max_committed_frames: usize,
    pub fold_threshold_entries: usize,
    pub fold_threshold_bytes: usize,
}

impl Default for OblogMemoryPolicy {
    fn default() -> Self {
        Self {
            max_cached_bytes: DEFAULT_OBLOG_MAX_CACHED_BYTES,
            max_committed_frames: DEFAULT_OBLOG_MAX_COMMITTED_FRAMES,
            fold_threshold_entries: DEFAULT_OBLOG_FOLD_THRESHOLD_ENTRIES,
            fold_threshold_bytes: DEFAULT_OBLOG_FOLD_THRESHOLD_BYTES,
        }
    }
}

/// One uncommitted-to-SST mutation in a stateless partition's active memtable overlay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OblogOverlayEntry {
    Put(WarmDocument),
    Delete {
        epoch: Epoch,
        position: LogPosition,
        updated_at_micros: i64,
    },
}

impl OblogOverlayEntry {
    /// Approximate heap footprint in bytes for fold-threshold accounting.
    #[must_use]
    pub fn approx_bytes(&self, key_len: usize) -> usize {
        let base = key_len.saturating_add(64);
        match self {
            Self::Put(doc) => base.saturating_add(doc.json.len()),
            Self::Delete { .. } => base,
        }
    }
}

#[derive(Clone, Debug)]
struct CacheSlot {
    doc: WarmDocument,
    last_access: u64,
    approx_bytes: usize,
}

/// Deterministic bounded LRU cache of cold documents loaded from folded SSTs.
///
/// Uses `BTreeMap` and a monotonic logical access counter rather than ambient wall clocks so
/// eviction order is 100% deterministic in `strata-sim`.
#[derive(Clone, Debug)]
pub struct OblogLruCache {
    max_bytes: usize,
    current_bytes: usize,
    tick: u64,
    evictions: u64,
    entries: BTreeMap<Bytes, CacheSlot>,
    lru_order: BTreeSet<(u64, Bytes)>,
}

impl OblogLruCache {
    /// Creates an empty LRU cache bounded to `max_bytes`.
    #[must_use]
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            current_bytes: 0,
            tick: 0,
            evictions: 0,
            entries: BTreeMap::new(),
            lru_order: BTreeSet::new(),
        }
    }

    /// Returns the configured maximum byte capacity.
    #[must_use]
    pub const fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    /// Returns the approximate bytes currently retained in the cache.
    #[must_use]
    pub const fn current_bytes(&self) -> usize {
        self.current_bytes
    }

    /// Returns the number of cached documents.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` when the cache holds no entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns cumulative LRU evictions since construction.
    #[must_use]
    pub const fn evictions(&self) -> u64 {
        self.evictions
    }

    /// Updates the maximum capacity and immediately evicts least-recently-used entries if over.
    pub fn set_max_bytes(&mut self, max_bytes: usize) {
        self.max_bytes = max_bytes;
        self.evict_to_budget();
    }

    /// Reads `key` without modifying LRU recency.
    #[must_use]
    pub fn peek(&self, key: &[u8]) -> Option<&WarmDocument> {
        self.entries.get(key).map(|slot| &slot.doc)
    }

    /// Reads `key` and promotes it to most-recently-used.
    pub fn get(&mut self, key: &[u8]) -> Option<&WarmDocument> {
        let old_tick = self.entries.get(key)?.last_access;
        let next_tick = self.next_tick();
        let owned_key = Bytes::copy_from_slice(key);
        self.lru_order.remove(&(old_tick, owned_key.clone()));
        self.lru_order.insert((next_tick, owned_key));
        let slot = self.entries.get_mut(key)?;
        slot.last_access = next_tick;
        Some(&slot.doc)
    }

    /// Inserts or replaces `key`, evicting least-recently-used entries to stay within `max_bytes`.
    pub fn insert(&mut self, key: Bytes, doc: WarmDocument) {
        let approx_bytes = key.len().saturating_add(doc.json.len()).saturating_add(64);
        self.remove(&key);
        if self.max_bytes == 0 || approx_bytes > self.max_bytes {
            return;
        }
        let access = self.next_tick();
        self.current_bytes = self.current_bytes.saturating_add(approx_bytes);
        self.lru_order.insert((access, key.clone()));
        self.entries.insert(
            key,
            CacheSlot {
                doc,
                last_access: access,
                approx_bytes,
            },
        );
        self.evict_to_budget();
    }

    /// Removes `key` from the cache if present.
    pub fn remove(&mut self, key: &[u8]) {
        if let Some(prev) = self.entries.remove(key) {
            self.current_bytes = self.current_bytes.saturating_sub(prev.approx_bytes);
            self.lru_order
                .remove(&(prev.last_access, Bytes::copy_from_slice(key)));
        }
    }

    /// Clears all cached documents without resetting cumulative eviction counts.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.lru_order.clear();
        self.current_bytes = 0;
    }

    /// Iterates over cached `(key, doc)` pairs in ascending key order.
    pub fn iter(&self) -> impl Iterator<Item = (&Bytes, &WarmDocument)> {
        self.entries.iter().map(|(k, slot)| (k, &slot.doc))
    }

    fn next_tick(&mut self) -> u64 {
        self.tick = self.tick.saturating_add(1);
        self.tick
    }

    fn evict_to_budget(&mut self) {
        while self.current_bytes > self.max_bytes {
            let Some((oldest_tick, oldest_key)) = self.lru_order.pop_first() else {
                break;
            };
            if let Some(removed) = self.entries.remove(&oldest_key) {
                self.current_bytes = self.current_bytes.saturating_sub(removed.approx_bytes);
                self.evictions = self.evictions.saturating_add(1);
            } else {
                let _ = oldest_tick;
            }
        }
    }
}
