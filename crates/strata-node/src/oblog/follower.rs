//! Warm non-quorum `memory-object` follower state machine and failover prioritization (`O2`).
//!
//! Warm followers (`0..=2`, default `1`, listed in `head.followers`) tail strictly committed
//! `STLE` frames from the partition owner via `Follow` streams to maintain a hot in-memory
//! read cache for sub-millisecond `EVENTUAL` reads and near-instant failover without joining
//! write quorums or serving uncommitted entries.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use bytes::Bytes;
use strata_substrate::{Env, Epoch, LogPosition};

use crate::archive::ArchivePartition;
use crate::coord::{LivenessRecord, PartitionHead};
use crate::doc::{DocLogRecord, DocumentExpiry, ScanPage, ScanRequest};
use crate::repl::{StleKind, decode_stle};
use crate::sst::{BaseSnapshot, manifest::ManifestScope};

use super::cache::{
    DEFAULT_OBLOG_MAX_CACHED_BYTES, DEFAULT_OBLOG_MAX_COMMITTED_FRAMES, OblogLruCache,
    OblogOverlayEntry,
};
use super::storage::record_to_warm;
use super::{CommittedOblogFrame, OblogError, OblogOwner};

/// Default warm follower count for `memory-object` partitions (`specs/protocol.md` §6).
pub const DEFAULT_MEMORY_OBJECT_FOLLOWERS: usize = 1;

/// Maximum warm followers permitted for `memory-object` partitions (`0..=2`).
pub const MAX_MEMORY_OBJECT_FOLLOWERS: usize = 2;

/// One hot document cached by a `memory-object` warm follower for sub-ms `EVENTUAL` reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WarmDocument {
    pub json: Bytes,
    pub epoch: Epoch,
    pub position: LogPosition,
    pub updated_at_micros: i64,
    pub expiry: DocumentExpiry,
}

/// Non-quorum `memory-object` warm follower tailing committed `STLE` frames (`O2`).
///
/// Guarantees:
/// - Applies strictly committed frames (`position <= commit_index`) in contiguous order.
/// - Retains unfolded mutations (`position > base_applied_position`) in `overlay` so LRU
///   eviction of cold SST cache entries can never regress reads back to stale SST versions.
/// - Prunes `overlay` entries once the SST base manifest advances past their position.
/// - Rejects uncommitted frames, gaps, epoch regressions, wrong-partition frames, and bad CRCs.
#[derive(Clone, Debug)]
pub struct OblogFollower {
    partition_id: String,
    partition_frame_id: u64,
    applied_epoch: Epoch,
    applied_position: LogPosition,
    base_applied_position: LogPosition,
    commit_index: LogPosition,
    overlay: BTreeMap<Bytes, OblogOverlayEntry>,
    read_cache: OblogLruCache,
    max_committed_frames: usize,
    committed: Vec<CommittedOblogFrame>,
}

impl OblogFollower {
    /// Creates an empty warm follower for `partition_id` starting at `LogPosition(0)`.
    pub fn new(partition_id: impl Into<String>) -> Result<Self, OblogError> {
        Self::new_at_base(partition_id, Epoch(0), LogPosition(0))
    }

    /// Creates a warm follower anchored at an existing folded SST base (`base_applied_position`),
    /// allowing catch-up to start at `base_applied_position + 1` after SST folding, splits, or
    /// profile switches without hitting a log-position gap.
    pub fn new_at_base(
        partition_id: impl Into<String>,
        base_epoch: Epoch,
        base_applied_position: LogPosition,
    ) -> Result<Self, OblogError> {
        let partition_id = partition_id.into();
        let partition = ArchivePartition::parse(&partition_id)
            .ok_or_else(|| OblogError::InvalidPartition(partition_id.clone()))?;
        Ok(Self {
            partition_id,
            partition_frame_id: partition.frame_id(),
            applied_epoch: base_epoch,
            applied_position: base_applied_position,
            base_applied_position,
            commit_index: base_applied_position,
            overlay: BTreeMap::new(),
            read_cache: OblogLruCache::new(DEFAULT_OBLOG_MAX_CACHED_BYTES),
            max_committed_frames: DEFAULT_OBLOG_MAX_COMMITTED_FRAMES,
            committed: Vec::new(),
        })
    }

    /// Configures the bounded LRU byte budget for this warm follower's cold SST read cache.
    pub fn set_max_cached_bytes(&mut self, max_bytes: usize) {
        self.read_cache.set_max_bytes(max_bytes);
    }

    /// Returns the partition ID tailed by this warm follower.
    #[must_use]
    pub fn partition_id(&self) -> &str {
        &self.partition_id
    }

    /// Returns the highest contiguous committed position applied to this follower's hot view.
    #[must_use]
    pub const fn applied_position(&self) -> LogPosition {
        self.applied_position
    }

    /// Returns the epoch of the latest applied frame.
    #[must_use]
    pub const fn applied_epoch(&self) -> Epoch {
        self.applied_epoch
    }

    /// Returns the highest owner commit index observed by this follower.
    #[must_use]
    pub const fn commit_index(&self) -> LogPosition {
        self.commit_index
    }

    /// Returns the next contiguous log position this follower expects on `Follow`.
    #[must_use]
    pub const fn next_follow_position(&self) -> LogPosition {
        LogPosition(self.applied_position.0.saturating_add(1))
    }

    /// Returns the number of unfolded entries currently held in this follower's overlay.
    #[must_use]
    pub fn overlay_len(&self) -> usize {
        self.overlay.len()
    }

    /// Snapshots this follower's unfolded overlay and applied position so callers can execute
    /// cold SST I/O without holding the follower mutex across async object-store reads.
    #[must_use]
    pub fn scan_snapshot(&self) -> (BTreeMap<Bytes, OblogOverlayEntry>, LogPosition) {
        (self.overlay.clone(), self.applied_position)
    }

    /// Executes an unlocked `EVENTUAL` point lookup against `overlay` + `read_cache` first,
    /// returning `Some(Some(doc))` on hit, `Some(None)` on live overlay tombstone, or `None`
    /// when a cold SST lookup is needed.
    pub fn try_get_local_cached(&mut self, key: &[u8]) -> Option<Option<WarmDocument>> {
        if let Some(entry) = self.overlay.get(key) {
            return Some(match entry {
                OblogOverlayEntry::Put(doc) => Some(doc.clone()),
                OblogOverlayEntry::Delete { .. } => None,
            });
        }
        self.read_cache.get(key).map(|doc| Some(doc.clone()))
    }

    /// Inserts a cold SST document into the bounded LRU cache only if `key` has no newer
    /// overlay entry at or above `doc.position`.
    pub fn cache_cold_sst_doc(&mut self, key: Bytes, doc: WarmDocument) {
        if !self.overlay.contains_key(&key) {
            self.read_cache.insert(key, doc);
        }
    }

    /// Serves a sub-millisecond in-memory `EVENTUAL` read directly from overlay or warm cache (`O2`).
    #[must_use]
    pub fn get_eventual(&self, key: &[u8]) -> Option<&WarmDocument> {
        if let Some(entry) = self.overlay.get(key) {
            return match entry {
                OblogOverlayEntry::Put(doc) => Some(doc),
                OblogOverlayEntry::Delete { .. } => None,
            };
        }
        self.read_cache.peek(key)
    }

    /// Serves an `EVENTUAL` read checking the unfolded overlay first, then the bounded LRU read
    /// cache, and finally the folded SST base on a cold cache miss (`O2`).
    ///
    /// Advances `base_applied_position` and prunes folded overlay entries/tombstones whenever the
    /// loaded SST manifest covers newer positions.
    pub async fn get_eventual_merged<E: Env>(
        &mut self,
        env: &E,
        generation: NonZeroU64,
        key: &[u8],
    ) -> Result<Option<WarmDocument>, OblogError> {
        if let Some(entry) = self.overlay.get(key) {
            return Ok(match entry {
                OblogOverlayEntry::Put(doc) => Some(doc.clone()),
                OblogOverlayEntry::Delete { .. } => None,
            });
        }
        if let Some(doc) = self.read_cache.get(key) {
            return Ok(Some(doc.clone()));
        }
        let scope = ManifestScope::new(generation, &self.partition_id)
            .map_err(crate::doc::FoldError::Manifest)?;
        let snapshot = BaseSnapshot::load(env, scope)
            .await
            .map_err(crate::doc::FoldError::Objects)?;
        self.advance_base(snapshot.applied_position());
        let Some(rec) = snapshot
            .get(key)
            .await
            .map_err(crate::doc::FoldError::Objects)?
        else {
            return Ok(None);
        };
        let Some(warm) = record_to_warm(&rec) else {
            return Ok(None);
        };
        self.read_cache
            .insert(Bytes::copy_from_slice(key), warm.clone());
        Ok(Some(warm))
    }

    /// Executes a pattern-pruned / skip-scan `EVENTUAL` query over this warm follower's
    /// unfolded overlay merged with its folded SST base (`O2`).
    pub async fn scan_eventual_merged<E: Env>(
        &self,
        env: &E,
        generation: NonZeroU64,
        req: &ScanRequest,
        now_us: u64,
    ) -> Result<ScanPage, OblogError> {
        let scope = ManifestScope::new(generation, &self.partition_id)
            .map_err(crate::doc::FoldError::Manifest)?;
        super::scan::scan_overlay_and_sst(
            env,
            Some(scope),
            &self.overlay,
            self.applied_position,
            req,
            now_us,
        )
        .await
    }

    /// Advances the known folded SST base position and prunes overlay entries & tombstones now
    /// durably covered by SSTs, keeping follower memory bounded and preventing stale overlay
    /// entries from resurrecting deletes or overwriting newer SST versions.
    pub fn advance_base(&mut self, sst_applied_position: LogPosition) {
        if sst_applied_position <= self.base_applied_position {
            return;
        }
        self.base_applied_position = sst_applied_position;
        if sst_applied_position > self.applied_position {
            self.applied_position = sst_applied_position;
            self.commit_index = self.commit_index.max(sst_applied_position);
            self.committed.clear();
        }
        self.overlay.retain(|_, entry| match entry {
            OblogOverlayEntry::Put(doc) => doc.position > sst_applied_position,
            OblogOverlayEntry::Delete { position, .. } => *position > sst_applied_position,
        });
        self.read_cache.clear();
    }

    /// Returns a snapshot of currently resident warm documents (cache merged with overlay) in key order.
    #[must_use]
    pub fn documents(&self) -> BTreeMap<Bytes, WarmDocument> {
        let mut docs: BTreeMap<Bytes, WarmDocument> = self
            .read_cache
            .iter()
            .map(|(k, d)| (k.clone(), d.clone()))
            .collect();
        for (k, entry) in &self.overlay {
            match entry {
                OblogOverlayEntry::Put(doc) => {
                    docs.insert(k.clone(), doc.clone());
                }
                OblogOverlayEntry::Delete { .. } => {
                    docs.remove(k);
                }
            }
        }
        docs
    }

    /// Returns all applied committed frames in ascending position order.
    #[must_use]
    pub fn committed_frames(&self) -> &[CommittedOblogFrame] {
        &self.committed
    }

    /// Validates and applies one committed `STLE` frame received over a `Follow` stream (`O2`).
    pub fn apply_committed_stle(
        &mut self,
        raw_stle: Bytes,
        owner_commit_index: LogPosition,
    ) -> Result<bool, OblogError> {
        let frame = decode_stle(&raw_stle)?;
        if frame.header.partition_id != self.partition_frame_id {
            return Err(OblogError::InvalidPartition(format!(
                "frame partition {} does not match follower partition {:?}",
                frame.header.partition_id, self.partition_id
            )));
        }
        if frame.header.position > owner_commit_index {
            return Err(OblogError::Repl(crate::repl::ReplError::InvalidRequest(
                format!(
                    "warm follower refused uncommitted frame at pos {} > commit_index {}",
                    frame.header.position.0, owner_commit_index.0
                ),
            )));
        }
        if frame.header.position <= self.applied_position {
            self.commit_index = self.commit_index.max(owner_commit_index);
            return Ok(false);
        }
        let expected_pos = self.next_follow_position();
        if frame.header.position != expected_pos {
            return Err(OblogError::Repl(crate::repl::ReplError::InvalidRequest(
                format!(
                    "warm follower gap: expected pos {}, got {}",
                    expected_pos.0, frame.header.position.0
                ),
            )));
        }
        if frame.header.epoch < self.applied_epoch {
            return Err(OblogError::Repl(crate::repl::ReplError::InvalidRequest(
                format!(
                    "warm follower epoch regression: applied {:?}, got {:?}",
                    self.applied_epoch, frame.header.epoch
                ),
            )));
        }

        if frame.header.kind == StleKind::Write
            && frame.header.position > self.base_applied_position
            && let Ok(doc_rec) = DocLogRecord::decode(&frame.payload)
        {
            self.apply_doc_record(frame.header.epoch, frame.header.position, &doc_rec);
        }

        self.applied_epoch = frame.header.epoch;
        self.applied_position = frame.header.position;
        self.commit_index = self.commit_index.max(owner_commit_index);
        self.committed.push(CommittedOblogFrame {
            epoch: frame.header.epoch,
            position: frame.header.position,
            kind: frame.header.kind,
            hlc_us: frame.header.hlc_us,
            payload: frame.payload,
            raw_stle,
        });
        if self.committed.len() > self.max_committed_frames {
            let excess = self
                .committed
                .len()
                .saturating_sub(self.max_committed_frames);
            self.committed.drain(0..excess);
        }
        Ok(true)
    }

    /// Catches up synchronously from an in-process [`OblogOwner`]'s committed history.
    ///
    /// Automatically advances the follower's SST base whenever the owner has folded past
    /// `self.base_applied_position` (keeping memory bounded and preventing catch-up gaps after
    /// owner tail trimming).
    pub fn catch_up_from_owner(&mut self, owner: &OblogOwner) -> Result<usize, OblogError> {
        let owner_base = owner.base_applied_position();
        if owner.has_sst_base() && owner_base > self.base_applied_position {
            self.advance_base(owner_base);
            if self.applied_position < owner_base {
                self.applied_position = owner_base;
                self.commit_index = self.commit_index.max(owner_base);
                self.committed.clear();
            }
        }
        let commit_index = owner.commit_index();
        let mut applied = 0usize;
        for frame in owner.committed_frames_from(self.next_follow_position()) {
            if self.apply_committed_stle(frame.raw_stle, commit_index)? {
                applied += 1;
            }
        }
        Ok(applied)
    }

    fn apply_doc_record(&mut self, epoch: Epoch, position: LogPosition, record: &DocLogRecord) {
        for (key, value) in record
            .mutations
            .iter()
            .filter_map(crate::doc::CommittedMutation::effect_with_expiry)
        {
            self.read_cache.remove(key);
            if let Some((json, expiry)) = value {
                self.overlay.insert(
                    key.clone(),
                    OblogOverlayEntry::Put(WarmDocument {
                        json: json.clone(),
                        epoch,
                        position,
                        updated_at_micros: record.updated_at_micros,
                        expiry,
                    }),
                );
            } else {
                self.overlay.insert(
                    key.clone(),
                    OblogOverlayEntry::Delete {
                        epoch,
                        position,
                        updated_at_micros: record.updated_at_micros,
                    },
                );
            }
        }
    }
}

/// Computes deterministic takeover priority for a stateless `object`/`memory-object` partition
/// (`specs/protocol.md` §6):
/// 1. Live warm `head.followers` strictly in head order (for fast failover with warm cache).
/// 2. Live pods actively warm-following this partition via `LivenessRecord.warm_following` (`O2`).
/// 3. Remaining live capable nodes in deterministic lexicographical order (excluding `head.owner`).
#[must_use]
pub fn select_oblog_takeover_order(
    head: &PartitionHead,
    live_peers: &BTreeMap<String, LivenessRecord>,
) -> Vec<String> {
    let mut ordered = Vec::new();
    let mut seen = BTreeSet::new();
    for follower in &head.followers {
        if follower != &head.owner
            && live_peers.contains_key(follower)
            && seen.insert(follower.clone())
        {
            ordered.push(follower.clone());
        }
    }
    for (node_id, rec) in live_peers {
        if node_id != &head.owner
            && rec.warm_following.iter().any(|p| p == &head.partition_id)
            && seen.insert(node_id.clone())
        {
            ordered.push(node_id.clone());
        }
    }
    for node_id in live_peers.keys() {
        if node_id != &head.owner && seen.insert(node_id.clone()) {
            ordered.push(node_id.clone());
        }
    }
    ordered
}
