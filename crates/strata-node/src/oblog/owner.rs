//! Stateless `object` and `memory-object` partition owner driving contiguous-prefix commits (`O1`).

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use bytes::Bytes;
use rand::RngCore;
use strata_substrate::{Clock, Env, Epoch, LogPosition, VersionToken};
use tokio::sync::broadcast;

use crate::archive::{ArchivePartition, UploadHandle};
use crate::coord::{A5ArchiveMode, HeadCasOutcome, PartitionHead, cas_update_head, head_path};
use crate::repl::{LogRecord, StleKind};

use super::cache::{OblogLruCache, OblogMemoryPolicy, OblogOverlayEntry};
use super::owner_frames::{
    PendingOblogCommit, apply_frame_to_overlay, encode_stle_frame, invalidate_read_cache_for_frame,
    map_upload_error, prepare_write_frames, scan_profile_seal, scan_split_seal,
    trim_committed_tail,
};
use super::{CommittedOblogFrame, OblogError, WarmDocument, require_stateless_profile};

/// Broadcast channel capacity for committed frames tailed by `memory-object` warm followers.
const FOLLOWER_BROADCAST_CAPACITY: usize = 1024;

/// Partition owner for stateless `object` and `memory-object` profiles (`specs/protocol.md` §6).
pub struct OblogOwner {
    node_id: String,
    node_epoch: NonZeroU64,
    partition_frame_id: u64,
    pub(super) head: PartitionHead,
    head_token: VersionToken,
    upload: UploadHandle,
    next_position: LogPosition,
    prev_epoch: Epoch,
    pub(super) commit_index: LogPosition,
    pub(super) base_applied_position: LogPosition,
    pub(super) has_sst_base: bool,
    pub(super) policy: OblogMemoryPolicy,
    pub(super) committed: Vec<CommittedOblogFrame>,
    pub(super) overlay: BTreeMap<Bytes, OblogOverlayEntry>,
    pub(super) overlay_bytes: usize,
    pub(super) read_cache: OblogLruCache,
    follower_tx: broadcast::Sender<CommittedOblogFrame>,
    pub(super) stepped_down: bool,
}

impl OblogOwner {
    /// Creates an owner for a stateless `object` or `memory-object` partition head.
    ///
    /// Call [`Self::activate`] before committing if `head.activated` is `false`.
    pub fn new(
        node_id: impl Into<String>,
        node_epoch: NonZeroU64,
        head: PartitionHead,
        head_token: VersionToken,
        upload: UploadHandle,
        replayed: Vec<CommittedOblogFrame>,
    ) -> Result<Self, OblogError> {
        Self::new_with_base(
            node_id,
            node_epoch,
            head,
            head_token,
            upload,
            replayed,
            false,
            LogPosition(0),
            OblogMemoryPolicy::default(),
        )
    }

    /// Creates an owner aware of a pre-existing SST base (e.g. after fold recovery or split
    /// child inheritance), replaying only frames strictly above `base_applied_position` into the
    /// active dirty overlay while keeping memory bounded by `policy`.
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_base(
        node_id: impl Into<String>,
        node_epoch: NonZeroU64,
        head: PartitionHead,
        head_token: VersionToken,
        upload: UploadHandle,
        replayed: Vec<CommittedOblogFrame>,
        has_sst_base: bool,
        base_applied_position: LogPosition,
        policy: OblogMemoryPolicy,
    ) -> Result<Self, OblogError> {
        require_stateless_profile(head.tier_profile)?;
        let node_id = node_id.into();
        let node_epoch_matches = head.owner_node_epoch == node_epoch.get()
            || (!head.activated && head.owner_node_epoch == 0);
        if head.owner != node_id || !node_epoch_matches {
            return Err(OblogError::Fenced);
        }
        let partition = ArchivePartition::parse(&head.partition_id)
            .ok_or_else(|| OblogError::InvalidPartition(head.partition_id.clone()))?;
        let (last_replayed_pos, prev_epoch) = replayed
            .last()
            .map_or((LogPosition(0), Epoch(0)), |f| (f.position, f.epoch));
        let last_pos = last_replayed_pos.max(base_applied_position);
        let stepped_down = scan_split_seal(&replayed).is_some();
        let mut overlay = BTreeMap::new();
        let mut overlay_bytes = 0usize;
        for frame in &replayed {
            if frame.position > base_applied_position {
                apply_frame_to_overlay(&mut overlay, &mut overlay_bytes, frame);
            }
        }
        let (follower_tx, _) = broadcast::channel(FOLLOWER_BROADCAST_CAPACITY);
        let mut owner = Self {
            node_id,
            node_epoch,
            partition_frame_id: partition.frame_id(),
            head,
            head_token,
            upload,
            next_position: LogPosition(last_pos.0.saturating_add(1)),
            prev_epoch,
            commit_index: last_pos,
            base_applied_position,
            has_sst_base,
            policy,
            committed: replayed,
            overlay,
            overlay_bytes,
            read_cache: OblogLruCache::new(policy.max_cached_bytes),
            follower_tx,
            stepped_down,
        };
        owner.trim_committed_frames();
        Ok(owner)
    }

    /// Updates memory & folding thresholds on this owner.
    pub fn set_memory_policy(&mut self, policy: OblogMemoryPolicy) {
        self.policy = policy;
        self.read_cache.set_max_bytes(policy.max_cached_bytes);
        self.trim_committed_frames();
    }

    /// Returns the `OblogOverlay` / memory statistics getters.
    #[must_use]
    pub const fn head(&self) -> &PartitionHead {
        &self.head
    }
    #[must_use]
    pub const fn head_token(&self) -> &VersionToken {
        &self.head_token
    }
    /// Updates the owner's cached head & token after an authoritative head CAS (e.g. split intent).
    pub fn adopt_head_update(&mut self, head: PartitionHead, token: VersionToken) {
        self.head = head;
        self.head_token = token;
    }
    #[must_use]
    pub const fn commit_index(&self) -> LogPosition {
        self.commit_index
    }
    #[must_use]
    pub const fn base_applied_position(&self) -> LogPosition {
        self.base_applied_position
    }
    #[must_use]
    pub const fn has_sst_base(&self) -> bool {
        self.has_sst_base
    }
    #[must_use]
    pub const fn overlay_bytes(&self) -> usize {
        self.overlay_bytes
    }
    #[must_use]
    pub fn overlay_len(&self) -> usize {
        self.overlay.len()
    }
    #[must_use]
    pub const fn read_cache_bytes(&self) -> usize {
        self.read_cache.current_bytes()
    }
    #[must_use]
    pub const fn read_cache_evictions(&self) -> u64 {
        self.read_cache.evictions()
    }
    #[must_use]
    pub const fn is_stepped_down(&self) -> bool {
        self.stepped_down
    }

    /// Returns the latest in-memory document at `key` (overlay or LRU cache) without object-store I/O.
    #[must_use]
    pub fn get_document(&self, key: &[u8]) -> Option<&WarmDocument> {
        if let Some(entry) = self.overlay.get(key) {
            return match entry {
                OblogOverlayEntry::Put(doc) => Some(doc),
                OblogOverlayEntry::Delete { .. } => None,
            };
        }
        self.read_cache.peek(key)
    }

    /// Returns all committed frames retained in memory in ascending position order.
    #[must_use]
    pub fn committed_frames(&self) -> &[CommittedOblogFrame] {
        &self.committed
    }

    /// Returns committed frames starting at `from_position` for `Follow` stream catch-up (`O2`).
    #[must_use]
    pub fn committed_frames_from(&self, from_position: LogPosition) -> Vec<CommittedOblogFrame> {
        self.committed
            .iter()
            .filter(|frame| frame.position >= from_position)
            .cloned()
            .collect()
    }

    /// Scans retained committed frames at or above `base_applied_position` for the latest
    /// `ProfileSeal` control record, returning `(seal_epoch, position, from, to)`.
    #[must_use]
    pub fn find_profile_seal(
        &self,
    ) -> Option<(Epoch, LogPosition, crate::TierProfile, crate::TierProfile)> {
        scan_profile_seal(&self.committed, self.base_applied_position)
    }

    /// Scans retained committed frames for a `Seal` split control record.
    #[must_use]
    pub fn find_split_seal(&self) -> Option<(LogPosition, LogRecord)> {
        scan_split_seal(&self.committed)
    }

    /// Subscribes to newly committed `STLE` frames for `memory-object` warm follower streaming.
    #[must_use]
    pub fn subscribe_committed(&self) -> broadcast::Receiver<CommittedOblogFrame> {
        self.follower_tx.subscribe()
    }

    /// Uploads the epoch-start `Barrier` frame via the unified [`crate::archive::SegmentUploader`], awaits
    /// contiguous `seq` prefix durability, and CAS-activates `head.activated = true` (`O1`).
    pub async fn activate<E: Env>(&mut self, env: &E) -> Result<LogPosition, OblogError> {
        if self.stepped_down {
            return Err(OblogError::Fenced);
        }
        if self.head.activated {
            return Ok(self.commit_index);
        }
        let barrier_pos = self.next_position;
        let hlc_us = env.clock().wall().0;
        let raw_stle = encode_stle_frame(
            self.partition_frame_id,
            self.head.epoch,
            self.prev_epoch,
            StleKind::Barrier,
            barrier_pos,
            hlc_us,
            &[],
        )?;
        self.upload_and_wait_single(raw_stle.clone()).await?;
        let nonce = env.with_rng(RngCore::next_u64);
        let activated = self.head.next_activate_with_node_epoch(
            nonce,
            Some(barrier_pos),
            Some(self.node_epoch),
            A5ArchiveMode::Legacy,
        )?;
        match cas_update_head(env.primary_store(), &self.head_token, &activated).await? {
            HeadCasOutcome::Committed { head, token } => {
                self.head = head;
                self.head_token = token;
            }
            HeadCasOutcome::Conflict { .. } => {
                self.stepped_down = true;
                return Err(OblogError::HeadConflict(head_path(
                    &self.head.partition_id,
                )?));
            }
        }
        let frame = CommittedOblogFrame {
            epoch: self.head.epoch,
            position: barrier_pos,
            kind: StleKind::Barrier,
            hlc_us,
            payload: Bytes::new(),
            raw_stle,
        };
        self.next_position = LogPosition(barrier_pos.0.saturating_add(1));
        self.prev_epoch = self.head.epoch;
        self.record_committed_frame(frame);
        Ok(barrier_pos)
    }

    /// Queues a batch of data payloads into the unified segment uploader without blocking on
    /// segment landing, enabling callers to drive up to `max_in_flight = 4` parallel puts (`O1`).
    pub async fn submit_batch<E: Env>(
        &mut self,
        env: &E,
        payloads: Vec<Bytes>,
    ) -> Result<PendingOblogCommit, OblogError> {
        self.require_active()?;
        if payloads.is_empty() {
            return Err(OblogError::Repl(crate::repl::ReplError::InvalidRequest(
                "oblog commit requires at least one payload".into(),
            )));
        }
        // Pre-encode and validate every frame before queueing any segment so an invalid
        // payload cannot orphan earlier queued frames while leaving the owner active.
        let (prepared, cursor_pos, cursor_prev_epoch) = prepare_write_frames(
            self.partition_frame_id,
            self.head.epoch,
            self.prev_epoch,
            self.next_position,
            env.clock().wall().0,
            payloads,
        )?;
        let mut last_receipt = None;
        for frame in &prepared {
            let receipt = match self
                .upload
                .queue(self.head.epoch, frame.raw_stle.clone())
                .await
            {
                Ok(receipt) => receipt,
                Err(err) => {
                    self.stepped_down = true;
                    return Err(map_upload_error(err));
                }
            };
            last_receipt = Some(receipt);
        }
        self.next_position = cursor_pos;
        self.prev_epoch = cursor_prev_epoch;
        Ok(PendingOblogCommit {
            receipt: last_receipt.expect("non-empty batch"),
            frames: prepared,
        })
    }

    /// Commits a batch of payloads and awaits contiguous `seq` prefix confirmation (`O1`).
    pub async fn commit_batch<E: Env>(
        &mut self,
        env: &E,
        payloads: Vec<Bytes>,
    ) -> Result<Vec<LogPosition>, OblogError> {
        let pending = self.submit_batch(env, payloads).await?;
        let frames = match pending.wait().await {
            Ok(frames) => frames,
            Err(err) => {
                self.stepped_down = true;
                return Err(err);
            }
        };
        let positions = frames.iter().map(|f| f.position).collect();
        self.acknowledge_committed(frames);
        Ok(positions)
    }

    /// Commits an idempotent `ProfileSeal` control frame (`R1`) through the unified uploader.
    pub async fn commit_profile_seal<E: Env>(
        &mut self,
        env: &E,
        from: crate::TierProfile,
        to: crate::TierProfile,
    ) -> Result<LogPosition, OblogError> {
        self.require_active()?;
        if let Some((seal_epoch, pos, f, t)) = self.find_profile_seal()
            && seal_epoch == self.head.epoch
            && f == from
            && t == to
        {
            return Ok(pos);
        }
        let payload = LogRecord::ProfileSeal { from, to }.encode()?;
        self.commit_control_frame(env, StleKind::ProfileSeal, payload)
            .await
    }

    /// Commits a `Seal` split control frame (`I7`) and immediately steps down so no post-Seal
    /// mutation can commit on the parent partition.
    pub async fn commit_split_seal<E: Env>(
        &mut self,
        env: &E,
        split_key: Bytes,
        left_child_id: String,
        right_child_id: String,
    ) -> Result<LogPosition, OblogError> {
        self.require_active()?;
        let payload = LogRecord::Seal {
            split_key,
            left_child_id,
            right_child_id,
        }
        .encode()?;
        let res = self
            .commit_control_frame(env, StleKind::Seal, payload)
            .await;
        self.stepped_down = true;
        res
    }

    /// Records confirmed contiguous-prefix frames into committed history and notifies followers.
    pub fn acknowledge_committed(&mut self, frames: Vec<CommittedOblogFrame>) {
        for frame in frames {
            self.record_committed_frame(frame);
        }
    }

    /// Marks this owner stepped down (for example, when a pipelined commit observed fencing).
    pub const fn mark_fenced(&mut self) {
        self.stepped_down = true;
    }

    /// Returns this owner's `(node_id, node_epoch)`.
    #[must_use]
    pub fn identity(&self) -> (&str, NonZeroU64) {
        (&self.node_id, self.node_epoch)
    }

    pub(super) fn require_active(&self) -> Result<(), OblogError> {
        if self.stepped_down {
            return Err(OblogError::Fenced);
        }
        if !self.head.activated {
            return Err(OblogError::NotActivated(self.head.epoch));
        }
        Ok(())
    }

    pub(super) fn mark_folded(&mut self, applied_position: LogPosition) {
        self.has_sst_base = true;
        self.base_applied_position = self.base_applied_position.max(applied_position);
        self.overlay.clear();
        self.overlay_bytes = 0;
        self.read_cache.clear();
        self.trim_committed_frames();
    }

    fn trim_committed_frames(&mut self) {
        trim_committed_tail(
            &mut self.committed,
            self.has_sst_base,
            self.base_applied_position,
            self.policy.max_committed_frames,
        );
    }

    async fn commit_control_frame<E: Env>(
        &mut self,
        env: &E,
        kind: StleKind,
        payload: Bytes,
    ) -> Result<LogPosition, OblogError> {
        let pos = self.next_position;
        let hlc_us = env.clock().wall().0;
        let raw_stle = encode_stle_frame(
            self.partition_frame_id,
            self.head.epoch,
            self.prev_epoch,
            kind,
            pos,
            hlc_us,
            &payload,
        )?;
        self.upload_and_wait_single(raw_stle.clone()).await?;
        self.next_position = LogPosition(pos.0.saturating_add(1));
        self.prev_epoch = self.head.epoch;
        self.record_committed_frame(CommittedOblogFrame {
            epoch: self.head.epoch,
            position: pos,
            kind,
            hlc_us,
            payload,
            raw_stle,
        });
        Ok(pos)
    }

    async fn upload_and_wait_single(&mut self, raw_stle: Bytes) -> Result<(), OblogError> {
        let receipt = match self.upload.queue(self.head.epoch, raw_stle).await {
            Ok(receipt) => receipt,
            Err(err) => {
                self.stepped_down = true;
                return Err(map_upload_error(err));
            }
        };
        if let Err(err) = receipt.wait().await {
            self.stepped_down = true;
            return Err(map_upload_error(err));
        }
        Ok(())
    }

    fn record_committed_frame(&mut self, frame: CommittedOblogFrame) {
        self.commit_index = self.commit_index.max(frame.position);
        apply_frame_to_overlay(&mut self.overlay, &mut self.overlay_bytes, &frame);
        invalidate_read_cache_for_frame(&mut self.read_cache, &frame);
        let _ = self.follower_tx.send(frame.clone());
        self.committed.push(frame);
        self.trim_committed_frames();
    }
}
