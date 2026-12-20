use std::sync::Mutex;

use strata_substrate::{
    DurabilityClass, Epoch, LogDevice, LogEntry, LogError, LogPoint, LogPosition, LogReplayAnchor,
    LogReplayView, ReplicaMeta,
};

use super::PartitionJournal;

pub(super) enum JournalChange {
    Fence(Epoch),
    Reset(LogPoint),
}

pub(super) enum BusyGuard {
    Initial,
    Combined,
    AfterChange,
}

pub(super) struct ReadRaceJournal<'a> {
    pub(super) log: &'a PartitionJournal,
    pub(super) change: Mutex<Option<JournalChange>>,
    pub(super) busy: Option<BusyGuard>,
    pub(super) reset_before_replay: Option<LogPoint>,
}

impl LogDevice for ReadRaceJournal<'_> {
    fn durability(&self) -> DurabilityClass {
        self.log.durability()
    }

    async fn append(
        &self,
        after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        self.log.append(after, entries).await
    }

    async fn reset(&self, base: LogPoint) -> Result<(), LogError> {
        self.log.reset(base).await
    }

    async fn read(&self, from: LogPosition, max: usize) -> Result<Vec<LogEntry>, LogError> {
        self.log.read(from, max).await
    }

    async fn read_replay_view(
        &self,
        from: LogPosition,
        max: usize,
    ) -> Result<LogReplayView, LogError> {
        if let Some(base) = self.reset_before_replay {
            self.log.reset(base).await?;
        }
        self.log.read_replay_view(from, max).await
    }

    async fn trim_before(&self, position: LogPosition) -> Result<(), LogError> {
        self.log.trim_before(position).await
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        self.log.save_meta(meta).await
    }

    async fn load_meta(&self) -> Result<Option<ReplicaMeta>, LogError> {
        let snapshot = self.log.load_meta().await?;
        // Publish a journal change after the snapshot, with the replica mutex held.
        let change = self.change.lock().unwrap().take();
        match change {
            Some(JournalChange::Fence(epoch)) => {
                let mut meta = snapshot.clone().unwrap();
                meta.promised_epoch = epoch;
                self.log.save_meta(&meta).await?;
            }
            Some(JournalChange::Reset(base)) => self.log.reset(base).await?,
            None => {}
        }
        Ok(snapshot)
    }

    async fn read_replay_metadata(
        &self,
    ) -> Result<Option<(LogReplayAnchor, Option<ReplicaMeta>)>, LogError> {
        // Publish any pending change before the journal takes its guarded view.
        self.load_meta().await?;
        self.log.read_replay_metadata().await
    }

    fn with_replay_anchor<T>(
        &self,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> T,
    ) -> Result<Option<T>, LogError> {
        let busy = match self.busy {
            Some(BusyGuard::Initial) => true,
            Some(BusyGuard::AfterChange) => self.change.lock().unwrap().is_none(),
            _ => false,
        };
        if busy {
            return Ok(None);
        }
        self.log.with_replay_anchor(inspect)
    }

    fn with_promised_replay_anchor(
        &self,
        epoch: Epoch,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> bool,
    ) -> Result<Option<bool>, LogError> {
        if matches!(self.busy, Some(BusyGuard::Combined)) {
            return Ok(None);
        }
        self.log.with_promised_replay_anchor(epoch, inspect)
    }
}
