//! Bounded committed-key index with exact lookup of displaced journal positions.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use strata_substrate::{LogEntry, LogPosition};

use super::CachedIdempotency;
use crate::doc::{DocError, DocLogRecord, DocumentVersion};
use crate::repl::{LogRecord, ReplicaState};

// Journal decoding limits the key to 128 bytes. This cap also bounds both trees.
const MAX_INDEX_ENTRIES: usize = 16_384;
// The five-minute committed-HLC window spans at most eleven buckets.
const OVERFLOW_BUCKET_US: i64 = 30 * 1_000_000;
const SCAN_PAGE: u64 = 64;
const MAX_SCAN_POSITIONS: u64 = 65_536;
const FILTER_WORDS: usize = 4096;

#[derive(Clone, Copy, Debug)]
pub(super) struct IndexedCommit {
    pub(super) version: DocumentVersion,
    pub(super) timestamp: i64,
}

#[derive(Clone, Debug, Default)]
pub(super) struct IdempotencyIndex {
    pub(super) by_key: BTreeMap<Arc<str>, IndexedCommit>,
    by_time: BTreeSet<(i64, Arc<str>)>,
    overflow: BTreeMap<i64, OverflowBucket>,
}

impl IdempotencyIndex {
    pub(super) fn expire_before(&mut self, cutoff: i64) {
        while let Some((timestamp, _)) = self.by_time.first() {
            if *timestamp >= cutoff {
                break;
            }
            self.remove_oldest();
        }
        self.overflow
            .retain(|_, bucket| bucket.range.latest_timestamp >= cutoff);
    }

    pub(super) fn record(&mut self, key: &str, commit: IndexedCommit, cutoff: i64) {
        if let Some((key, old)) = self.by_key.remove_entry(key) {
            self.by_time.remove(&(old.timestamp, key));
        }
        if commit.timestamp < cutoff {
            return;
        }
        let key: Arc<str> = Arc::from(key);
        self.by_time.insert((commit.timestamp, Arc::clone(&key)));
        self.by_key.insert(key, commit);
        if self.by_key.len() > MAX_INDEX_ENTRIES
            && let Some((key, evicted)) = self.remove_oldest()
        {
            let range = OverflowRange::from(evicted);
            self.overflow
                .entry(evicted.timestamp.div_euclid(OVERFLOW_BUCKET_US))
                .or_insert_with(|| OverflowBucket::new(range))
                .record(&key, range);
        }
    }

    pub(super) fn overflow_range(&self, key: &str) -> Option<OverflowRange> {
        let probes = filter_probes(key);
        self.overflow
            .values()
            .filter(|bucket| bucket.may_contain(probes))
            .map(|bucket| bucket.range)
            .reduce(OverflowRange::cover)
    }

    fn remove_oldest(&mut self) -> Option<(Arc<str>, IndexedCommit)> {
        let (_, key) = self.by_time.pop_first()?;
        self.by_key.remove_entry(&key)
    }
}

/// Tracks possible keys in this bucket so fresh keys can skip an overflow scan.
/// A positive result still requires matching the exact key in the journal.
#[derive(Clone, Debug)]
struct OverflowBucket {
    range: OverflowRange,
    keys: Box<[u64]>,
}

impl OverflowBucket {
    fn new(range: OverflowRange) -> Self {
        Self {
            range,
            keys: vec![0; FILTER_WORDS].into_boxed_slice(),
        }
    }

    fn record(&mut self, key: &str, range: OverflowRange) {
        self.range = self.range.cover(range);
        for (word, mask) in filter_probes(key) {
            self.keys[word] |= mask;
        }
    }

    fn may_contain(&self, probes: [(usize, u64); 3]) -> bool {
        probes
            .into_iter()
            .all(|(word, mask)| self.keys[word] & mask != 0)
    }
}

fn filter_probes(key: &str) -> [(usize, u64); 3] {
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    let hash = hasher.finish();
    // Three disjoint 18-bit positions in a 2^18-bit filter.
    [0, 18, 36].map(|shift| {
        let [lo, mid, hi, ..] = (hash >> shift).to_le_bytes();
        let index = usize::from(u16::from_le_bytes([lo, mid])) | (usize::from(hi & 3) << 16);
        (index / 64, 1 << (index % 64))
    })
}

/// Bounds omitted positions in one committed-HLC bucket. Expiration drops
/// older buckets even while new keys continue overflowing the index.
#[derive(Clone, Copy, Debug)]
pub(super) struct OverflowRange {
    first: LogPosition,
    last: LogPosition,
    latest_timestamp: i64,
}

impl From<IndexedCommit> for OverflowRange {
    fn from(commit: IndexedCommit) -> Self {
        Self {
            first: commit.version.position,
            last: commit.version.position,
            latest_timestamp: commit.timestamp,
        }
    }
}

impl OverflowRange {
    fn cover(self, other: Self) -> Self {
        Self {
            first: self.first.min(other.first),
            last: self.last.max(other.last),
            latest_timestamp: self.latest_timestamp.max(other.latest_timestamp),
        }
    }

    pub(super) async fn find(
        self,
        replica: &ReplicaState,
        key: &str,
        cutoff: i64,
    ) -> Result<Option<CachedIdempotency>, DocError> {
        let lower = self
            .first
            .0
            .max(self.last.0.saturating_sub(MAX_SCAN_POSITIONS - 1));
        let mut end = self.last.0;
        loop {
            let start = lower.max(end.saturating_sub(SCAN_PAGE - 1));
            let count = usize::try_from(end - start + 1)
                .map_err(|_| DocError::IdempotencyLookupUnavailable)?;
            let entries = replica.entries_from(LogPosition(start), count).await;
            if let Some(cached) = find_in_page(entries, start, end, key, cutoff)? {
                return Ok(Some(cached));
            }
            if start == lower {
                return if lower == self.first.0 {
                    Ok(None)
                } else {
                    Err(DocError::IdempotencyLookupUnavailable)
                };
            }
            end = start - 1;
            tokio::task::yield_now().await;
        }
    }
}

fn find_in_page(
    entries: Vec<LogEntry>,
    start: u64,
    end: u64,
    key: &str,
    cutoff: i64,
) -> Result<Option<CachedIdempotency>, DocError> {
    if u64::try_from(entries.len()).ok() != Some(end - start + 1) {
        return Err(DocError::IdempotencyLookupUnavailable);
    }
    for (entry, position) in entries.into_iter().rev().zip((start..=end).rev()) {
        if entry.position != LogPosition(position) {
            return Err(DocError::IdempotencyLookupUnavailable);
        }
        let Some(payload) = LogRecord::data_payload(&entry.payload)? else {
            continue;
        };
        if DocLogRecord::has_active_key(payload, key, cutoff)? {
            let version = DocumentVersion {
                epoch: entry.epoch,
                position: entry.position,
            };
            return Ok(Some(CachedIdempotency::from_record(
                version,
                &DocLogRecord::decode(payload)?,
            )));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use strata_substrate::Epoch;

    use super::*;

    #[test]
    fn caps_both_trees_and_expires_only_old_overflow_buckets() {
        let mut index = IdempotencyIndex::default();
        for n in 0..MAX_INDEX_ENTRIES + 2 {
            let i = i64::try_from(n).unwrap();
            let timestamp = (i * OVERFLOW_BUCKET_US).min(2 * OVERFLOW_BUCKET_US);
            index.record(
                &format!("{n:0128}"),
                IndexedCommit {
                    version: DocumentVersion {
                        epoch: Epoch(1),
                        position: LogPosition(u64::try_from(n + 1).unwrap()),
                    },
                    timestamp,
                },
                0,
            );
        }
        assert_eq!(index.by_key.len(), MAX_INDEX_ENTRIES);
        assert_eq!(index.by_time.len(), MAX_INDEX_ENTRIES);
        let first = format!("{:0128}", 0);
        let second = format!("{:0128}", 1);
        assert_eq!(index.overflow_range(&first).unwrap().first, LogPosition(1));
        assert_eq!(index.overflow_range(&second).unwrap().first, LogPosition(2));
        assert!(index.overflow_range("fresh-idempotency-key").is_none());

        index.expire_before(1);
        assert!(index.overflow_range(&first).is_none());
        let known = index.overflow_range(&second).unwrap();
        assert_eq!(known.first, LogPosition(2));
        assert_eq!(known.last, LogPosition(2));
        index.expire_before(OVERFLOW_BUCKET_US + 1);
        assert!(index.overflow_range(&second).is_none());
    }

    #[test]
    fn a_fresh_key_skips_overflow_spanning_more_than_the_scan_budget() {
        let mut index = IdempotencyIndex::default();
        for n in 0..MAX_INDEX_ENTRIES + 2 {
            let position = if n == 0 {
                1
            } else {
                MAX_SCAN_POSITIONS + u64::try_from(n).unwrap()
            };
            index.record(
                &format!("key-{n}"),
                IndexedCommit {
                    version: DocumentVersion {
                        epoch: Epoch(1),
                        position: LogPosition(position),
                    },
                    timestamp: i64::try_from(n).unwrap(),
                },
                0,
            );
        }
        let range = index.overflow_range("key-0").unwrap();
        assert_eq!(range.first, LogPosition(1));
        assert_eq!(range.last, LogPosition(MAX_SCAN_POSITIONS + 1));
        assert!(index.overflow_range("new-key-outside-overflow").is_none());
    }

    #[tokio::test]
    async fn an_incomplete_journal_range_cannot_prove_a_key_is_new() {
        let log = strata_substrate::memory::MemoryLogDevice::default();
        let replica = ReplicaState::open("p0", &log).await.unwrap();
        let range = OverflowRange {
            first: LogPosition(2),
            last: LogPosition(6),
            latest_timestamp: 1,
        };
        assert!(matches!(
            range.find(&replica, "missing", 0).await,
            Err(DocError::IdempotencyLookupUnavailable)
        ));
    }
}
