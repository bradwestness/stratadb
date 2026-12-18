//! Applies the verified replay in bounded replica appends.

use strata_substrate::{LogDevice, LogEntry, LogPoint, ObjectStore};

use crate::archive::{FencedReplayStep, TakeoverSnapshot};
use crate::coord::PartitionHead;
use crate::repl::{
    MAX_ENTRIES_PER_RPC, MAX_RPC_ENTRIES_WIRE_BYTES, ReplError, ReplicaState,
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
    ) -> Result<(), FencedRestoreError> {
        for entry in entries {
            self.queue(entry).await?;
        }
        self.flush().await?;
        if self.appended != self.target {
            return Err(FencedRestoreError::ReplayChanged);
        }
        Ok(())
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
        let remaining = (last.position < self.target.position).then_some(self.target);
        self.appended = self
            .local
            .append_as_owner_with_target(
                self.log,
                &self.head.partition_id,
                self.head.epoch,
                self.appended,
                &self.pending,
                remaining,
            )
            .await?;
        self.pending.clear();
        self.pending_bytes = 0;
        Ok(())
    }
}
