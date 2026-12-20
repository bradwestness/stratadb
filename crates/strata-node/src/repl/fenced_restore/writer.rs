//! Applies the verified replay in bounded replica appends.

use strata_substrate::{LogDevice, LogEntry, LogPoint, LogReplayAnchor, ObjectStore};

use crate::archive::{FencedReplayStep, TakeoverSnapshot};
use crate::coord::PartitionHead;
use crate::repl::quorum_recovery::epoch_barrier_entry;
use crate::repl::{
    AppendRequest, MAX_ENTRIES_PER_RPC, MAX_RPC_ENTRIES_WIRE_BYTES, ReplError, ReplicaState,
    estimated_entry_wire_bytes,
};

use super::{FencedRecoverySource, FencedRestoreError};

pub(super) struct RestoreWriter<'a, L> {
    log: &'a L,
    local: &'a ReplicaState,
    head: &'a PartitionHead,
    appended: LogPoint,
    target: LogPoint,
    pending: Vec<LogEntry>,
    pending_bytes: usize,
    attachment: Option<LogReplayAnchor>,
}

impl<'a, L: LogDevice> RestoreWriter<'a, L> {
    pub(super) fn new(
        log: &'a L,
        local: &'a ReplicaState,
        head: &'a PartitionHead,
        anchor: LogPoint,
        target: LogPoint,
    ) -> Self {
        Self {
            log,
            local,
            head,
            appended: anchor,
            target,
            pending: Vec::new(),
            pending_bytes: 0,
            attachment: None,
        }
    }

    pub(super) async fn replay<'s, S: ObjectStore>(
        &mut self,
        snapshot: &'s TakeoverSnapshot<'s, S>,
        sources: &[FencedRecoverySource<'s, S>],
        mut expected: impl Iterator<Item = LogEntry>,
    ) -> Result<(), FencedRestoreError> {
        for source in sources {
            let mut replay = source.open(snapshot, self.appended).await?;
            loop {
                match replay
                    .next_checking_overlap(None, async |entry| {
                        self.local.matches_entry(entry).await
                    })
                    .await?
                {
                    FencedReplayStep::Entry(entry) => {
                        if expected.next().as_ref() != Some(&entry) {
                            return Err(FencedRestoreError::ReplayChanged);
                        }
                        self.queue(entry).await?;
                    }
                    FencedReplayStep::Continue => tokio::task::yield_now().await,
                    FencedReplayStep::Complete { through } => {
                        source.verify_range_end(through)?;
                        self.flush().await?;
                        if self.appended != through {
                            return Err(FencedRestoreError::ReplayChanged);
                        }
                        break;
                    }
                }
            }
        }
        if self.appended != self.target || expected.next().is_some() {
            return Err(FencedRestoreError::ReplayChanged);
        }
        Ok(())
    }

    pub(super) async fn append_verified(
        &mut self,
        entries: impl IntoIterator<Item = LogEntry>,
        attachment: Option<LogReplayAnchor>,
    ) -> Result<(), FencedRestoreError> {
        self.attachment = attachment;
        for entry in entries {
            self.queue(entry).await?;
        }
        self.flush().await?;
        if self.appended != self.target {
            return Err(FencedRestoreError::ReplayChanged);
        }
        Ok(())
    }

    pub(super) async fn stage_barrier(&self) -> Result<LogPoint, FencedRestoreError> {
        let barrier = epoch_barrier_entry(self.head, self.appended)?;
        let req = AppendRequest {
            partition_id: self.head.partition_id.clone(),
            epoch: self.head.epoch,
            prev: self.appended,
            entries: vec![barrier.clone()],
            leader_commit: self.local.commit_index().await,
            catchup_target: None,
        };
        let tip = self
            .local
            .append_sealed_replay(self.log, &req, self.attachment.as_ref())
            .await?;
        self.local
            .verify_sealed_replay_tip(self.log, &barrier, self.attachment.as_ref())
            .await?;
        Ok(tip)
    }

    async fn queue(&mut self, entry: LogEntry) -> Result<(), FencedRestoreError> {
        let bytes = estimated_entry_wire_bytes(&entry);
        if self.pending.len() == MAX_ENTRIES_PER_RPC
            || self.pending_bytes.saturating_add(bytes) > MAX_RPC_ENTRIES_WIRE_BYTES
        {
            self.flush().await?;
        }
        self.pending_bytes += bytes;
        self.pending.push(entry);
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), ReplError> {
        let Some(last) = self.pending.last() else {
            return Ok(());
        };
        let catchup_target = (last.position < self.target.position).then_some(self.target);
        let req = AppendRequest {
            partition_id: self.head.partition_id.clone(),
            epoch: self.head.epoch,
            prev: self.appended,
            entries: std::mem::take(&mut self.pending),
            leader_commit: self.local.commit_index().await,
            catchup_target,
        };
        self.appended = self
            .local
            .append_sealed_replay(self.log, &req, self.attachment.as_ref())
            .await?;
        self.pending_bytes = 0;
        Ok(())
    }
}
