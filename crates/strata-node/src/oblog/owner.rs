//! Stateless `object` and `memory-object` partition owner driving contiguous-prefix commits (`O1`).

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use bytes::Bytes;
use rand::RngCore;
use strata_substrate::{Clock, Env, Epoch, LogPosition, VersionToken};
use tokio::sync::broadcast;

use crate::archive::{ArchivePartition, UploadError, UploadHandle, UploadReceipt};
use crate::coord::{HeadCasOutcome, PartitionHead, cas_update_head, head_path};
use crate::doc::DocLogRecord;
use crate::repl::{STLE_VERSION_V1, StleHeader, StleKind, encode_stle};

use super::{CommittedOblogFrame, OblogError, WarmDocument, require_stateless_profile};

/// Broadcast channel capacity for committed frames tailed by `memory-object` warm followers.
const FOLLOWER_BROADCAST_CAPACITY: usize = 1024;

/// A submitted batch awaiting contiguous `seq` prefix confirmation in object storage (`O1`).
pub struct PendingOblogCommit {
    receipt: UploadReceipt,
    frames: Vec<CommittedOblogFrame>,
}

impl PendingOblogCommit {
    /// Returns the assigned log positions for this pending batch.
    #[must_use]
    pub fn positions(&self) -> Vec<LogPosition> {
        self.frames.iter().map(|f| f.position).collect()
    }

    /// Waits until the contiguous landed `seq` prefix covers this batch's segment.
    ///
    /// Returns `Err(OblogError::Fenced)` if the uploader was fenced (`STFN`) or stopped before
    /// the contiguous prefix reached this batch.
    pub async fn wait(self) -> Result<Vec<CommittedOblogFrame>, OblogError> {
        self.receipt.wait().await.map_err(map_upload_error)?;
        Ok(self.frames)
    }
}

/// Partition owner for stateless `object` and `memory-object` profiles (`specs/protocol.md` §6).
pub struct OblogOwner {
    node_id: String,
    node_epoch: NonZeroU64,
    partition_frame_id: u64,
    head: PartitionHead,
    head_token: VersionToken,
    upload: UploadHandle,
    next_position: LogPosition,
    prev_epoch: Epoch,
    commit_index: LogPosition,
    committed: Vec<CommittedOblogFrame>,
    docs: BTreeMap<Bytes, WarmDocument>,
    follower_tx: broadcast::Sender<CommittedOblogFrame>,
    stepped_down: bool,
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
        require_stateless_profile(head.tier_profile)?;
        let node_id = node_id.into();
        if head.owner != node_id {
            return Err(OblogError::Fenced);
        }
        let partition = ArchivePartition::parse(&head.partition_id)
            .ok_or_else(|| OblogError::InvalidPartition(head.partition_id.clone()))?;
        let (last_pos, prev_epoch) = replayed
            .last()
            .map_or((LogPosition(0), Epoch(0)), |f| (f.position, f.epoch));
        let mut docs = BTreeMap::new();
        for frame in &replayed {
            apply_frame_to_docs(&mut docs, frame);
        }
        let (follower_tx, _) = broadcast::channel(FOLLOWER_BROADCAST_CAPACITY);
        Ok(Self {
            node_id,
            node_epoch,
            partition_frame_id: partition.frame_id(),
            head,
            head_token,
            upload,
            next_position: LogPosition(last_pos.0.saturating_add(1)),
            prev_epoch,
            commit_index: last_pos,
            committed: replayed,
            docs,
            follower_tx,
            stepped_down: false,
        })
    }

    /// Returns the authoritative partition head currently held by this owner.
    #[must_use]
    pub const fn head(&self) -> &PartitionHead {
        &self.head
    }

    /// Returns the latest CAS [`VersionToken`] of the partition head.
    #[must_use]
    pub const fn head_token(&self) -> &VersionToken {
        &self.head_token
    }

    /// Returns this owner's current committed log position.
    #[must_use]
    pub const fn commit_index(&self) -> LogPosition {
        self.commit_index
    }

    /// Returns `true` if this owner has been fenced or stepped down.
    #[must_use]
    pub const fn is_stepped_down(&self) -> bool {
        self.stepped_down
    }

    /// Returns the latest committed document at `key`, if present.
    #[must_use]
    pub fn get_document(&self, key: &[u8]) -> Option<&WarmDocument> {
        self.docs.get(key)
    }

    /// Returns all currently materialized committed documents in key order.
    #[must_use]
    pub const fn documents(&self) -> &BTreeMap<Bytes, WarmDocument> {
        &self.docs
    }

    /// Returns all committed frames known to this owner in ascending position order.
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
        let header = StleHeader {
            version: STLE_VERSION_V1,
            kind: StleKind::Barrier,
            flags: 0,
            partition_id: self.partition_frame_id,
            epoch: self.head.epoch,
            position: barrier_pos,
            hlc_us,
            prev_epoch: self.prev_epoch,
        };
        let raw_stle = encode_stle(&header, &[])?;
        let receipt = match self.upload.queue(self.head.epoch, raw_stle.clone()).await {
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
        let nonce = env.with_rng(RngCore::next_u64);
        let activated = self.head.next_activate_at(nonce, Some(barrier_pos))?;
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
    ///
    /// Call [`PendingOblogCommit::wait`] and then [`Self::acknowledge_committed`] (or use
    /// [`Self::commit_batch`] for synchronous commit).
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
        let mut frames = Vec::with_capacity(payloads.len());
        let mut last_receipt = None;
        for payload in payloads {
            let pos = self.next_position;
            let hlc_us = env.clock().wall().0;
            let header = StleHeader {
                version: STLE_VERSION_V1,
                kind: StleKind::Write,
                flags: 0,
                partition_id: self.partition_frame_id,
                epoch: self.head.epoch,
                position: pos,
                hlc_us,
                prev_epoch: self.prev_epoch,
            };
            let raw_stle = encode_stle(&header, &payload)?;
            let receipt = match self.upload.queue(self.head.epoch, raw_stle.clone()).await {
                Ok(receipt) => receipt,
                Err(err) => {
                    self.stepped_down = true;
                    return Err(map_upload_error(err));
                }
            };
            self.next_position = LogPosition(pos.0.saturating_add(1));
            self.prev_epoch = self.head.epoch;
            frames.push(CommittedOblogFrame {
                epoch: self.head.epoch,
                position: pos,
                kind: StleKind::Write,
                hlc_us,
                payload,
                raw_stle,
            });
            last_receipt = Some(receipt);
        }
        Ok(PendingOblogCommit {
            receipt: last_receipt.expect("non-empty batch"),
            frames,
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
        for frame in self.committed.iter().rev() {
            if frame.kind == StleKind::ProfileSeal
                && let Ok(crate::repl::LogRecord::ProfileSeal { from: f, to: t }) =
                    crate::repl::LogRecord::decode(&frame.payload)
                && f == from
                && t == to
            {
                return Ok(frame.position);
            }
        }
        let payload = crate::repl::LogRecord::ProfileSeal { from, to }.encode()?;
        let pos = self.next_position;
        let hlc_us = env.clock().wall().0;
        let header = StleHeader {
            version: STLE_VERSION_V1,
            kind: StleKind::ProfileSeal,
            flags: 0,
            partition_id: self.partition_frame_id,
            epoch: self.head.epoch,
            position: pos,
            hlc_us,
            prev_epoch: self.prev_epoch,
        };
        let raw_stle = encode_stle(&header, &payload)?;
        let receipt = match self.upload.queue(self.head.epoch, raw_stle.clone()).await {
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
        self.next_position = LogPosition(pos.0.saturating_add(1));
        self.prev_epoch = self.head.epoch;
        self.record_committed_frame(CommittedOblogFrame {
            epoch: self.head.epoch,
            position: pos,
            kind: StleKind::ProfileSeal,
            hlc_us,
            payload,
            raw_stle,
        });
        Ok(pos)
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

    fn require_active(&self) -> Result<(), OblogError> {
        if self.stepped_down {
            return Err(OblogError::Fenced);
        }
        if !self.head.activated {
            return Err(OblogError::NotActivated(self.head.epoch));
        }
        Ok(())
    }

    fn record_committed_frame(&mut self, frame: CommittedOblogFrame) {
        self.commit_index = self.commit_index.max(frame.position);
        apply_frame_to_docs(&mut self.docs, &frame);
        let _ = self.follower_tx.send(frame.clone());
        self.committed.push(frame);
    }
}

fn apply_frame_to_docs(docs: &mut BTreeMap<Bytes, WarmDocument>, frame: &CommittedOblogFrame) {
    if frame.kind != StleKind::Write {
        return;
    }
    let Ok(record) = DocLogRecord::decode(&frame.payload) else {
        return;
    };
    for (key, value) in record
        .mutations
        .iter()
        .filter_map(crate::doc::CommittedMutation::effect_with_expiry)
    {
        if let Some((json, expiry)) = value {
            docs.insert(
                key.clone(),
                WarmDocument {
                    json: json.clone(),
                    epoch: frame.epoch,
                    position: frame.position,
                    updated_at_micros: record.updated_at_micros,
                    expiry,
                },
            );
        } else {
            docs.remove(key);
        }
    }
}

fn map_upload_error(err: UploadError) -> OblogError {
    match err {
        UploadError::SlotOccupied(_) | UploadError::Stopped => OblogError::Fenced,
        other => OblogError::Upload(other),
    }
}
