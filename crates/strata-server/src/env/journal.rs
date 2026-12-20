//! Dispatches journal operations to the configured host log adapter.

use strata_host::{FormattedJournal, PartitionJournal};
use strata_substrate::memory::MemoryLogDevice;
use strata_substrate::{
    DurabilityClass, Epoch, LogDevice, LogEntry, LogError, LogPoint, LogPosition,
    LogRecoveryCheckpoint, LogReplayAnchor, LogReplayPage, LogReplayView, ReplicaMeta,
};

/// Static-dispatch enum over the host journal and memory log adapters.
pub enum ConfiguredLogDevice {
    Formatted(FormattedJournal),
    Shared(PartitionJournal),
    Memory(MemoryLogDevice),
}

impl LogDevice for ConfiguredLogDevice {
    fn durability(&self) -> DurabilityClass {
        match self {
            Self::Formatted(l) => l.durability(),
            Self::Shared(l) => l.durability(),
            Self::Memory(l) => l.durability(),
        }
    }

    async fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        match self {
            Self::Formatted(l) => l.append(truncate_after, entries).await,
            Self::Shared(l) => l.append(truncate_after, entries).await,
            Self::Memory(l) => l.append(truncate_after, entries).await,
        }
    }

    async fn reset(&self, base: LogPoint) -> Result<(), LogError> {
        match self {
            Self::Formatted(l) => l.reset(base).await,
            Self::Shared(l) => l.reset(base).await,
            Self::Memory(l) => l.reset(base).await,
        }
    }

    async fn append_with_replay_anchor(
        &self,
        anchor: &LogReplayAnchor,
        epoch: Epoch,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        match self {
            Self::Shared(log) => {
                log.append_with_replay_anchor(anchor, epoch, truncate_after, entries)
                    .await
            }
            Self::Formatted(_) | Self::Memory(_) => Err(LogError::ReplayAnchorChanged),
        }
    }

    async fn read(&self, from: LogPosition, max: usize) -> Result<Vec<LogEntry>, LogError> {
        match self {
            Self::Formatted(l) => l.read(from, max).await,
            Self::Shared(l) => l.read(from, max).await,
            Self::Memory(l) => l.read(from, max).await,
        }
    }

    async fn read_for_replay(
        &self,
        from: LogPosition,
        max: usize,
    ) -> Result<LogReplayPage, LogError> {
        match self {
            Self::Formatted(log) => log.read_for_replay(from, max).await,
            Self::Shared(log) => log.read_for_replay(from, max).await,
            Self::Memory(log) => log.read_for_replay(from, max).await,
        }
    }

    async fn read_replay_view(
        &self,
        from: LogPosition,
        max: usize,
    ) -> Result<LogReplayView, LogError> {
        match self {
            Self::Formatted(log) => log.read_replay_view(from, max).await,
            Self::Shared(log) => log.read_replay_view(from, max).await,
            Self::Memory(log) => log.read_replay_view(from, max).await,
        }
    }

    fn with_replay_anchor<T>(
        &self,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> T,
    ) -> Result<Option<T>, LogError> {
        match self {
            Self::Shared(log) => log.with_replay_anchor(inspect),
            Self::Formatted(log) => log.with_replay_anchor(inspect),
            Self::Memory(log) => log.with_replay_anchor(inspect),
        }
    }

    async fn trim_before(&self, position: LogPosition) -> Result<(), LogError> {
        match self {
            Self::Formatted(l) => l.trim_before(position).await,
            Self::Shared(l) => l.trim_before(position).await,
            Self::Memory(l) => l.trim_before(position).await,
        }
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        match self {
            Self::Formatted(l) => l.save_meta(meta).await,
            Self::Shared(l) => l.save_meta(meta).await,
            Self::Memory(l) => l.save_meta(meta).await,
        }
    }

    async fn save_meta_with_replay_anchor(
        &self,
        anchor: &LogReplayAnchor,
        meta: &ReplicaMeta,
    ) -> Result<(), LogError> {
        match self {
            Self::Shared(log) => log.save_meta_with_replay_anchor(anchor, meta).await,
            Self::Formatted(_) | Self::Memory(_) => Err(LogError::ReplayAnchorChanged),
        }
    }

    async fn load_meta(&self) -> Result<Option<ReplicaMeta>, LogError> {
        match self {
            Self::Formatted(l) => l.load_meta().await,
            Self::Shared(l) => l.load_meta().await,
            Self::Memory(l) => l.load_meta().await,
        }
    }

    async fn read_replay_metadata(
        &self,
    ) -> Result<Option<(LogReplayAnchor, Option<ReplicaMeta>)>, LogError> {
        match self {
            Self::Shared(log) => log.read_replay_metadata().await,
            Self::Formatted(_) | Self::Memory(_) => Ok(None),
        }
    }

    fn with_promised_epoch(
        &self,
        epoch: Epoch,
        install: impl FnOnce() -> bool,
    ) -> Result<Option<bool>, LogError> {
        match self {
            Self::Formatted(log) => log.with_promised_epoch(epoch, install),
            Self::Shared(log) => log.with_promised_epoch(epoch, install),
            Self::Memory(log) => log.with_promised_epoch(epoch, install),
        }
    }

    fn with_promised_replay_anchor(
        &self,
        epoch: Epoch,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> bool,
    ) -> Result<Option<bool>, LogError> {
        match self {
            Self::Formatted(log) => log.with_promised_replay_anchor(epoch, inspect),
            Self::Shared(log) => log.with_promised_replay_anchor(epoch, inspect),
            Self::Memory(log) => log.with_promised_replay_anchor(epoch, inspect),
        }
    }

    async fn save_recovery_checkpoint(
        &self,
        checkpoint: LogRecoveryCheckpoint,
    ) -> Result<(), LogError> {
        match self {
            Self::Formatted(l) => l.save_recovery_checkpoint(checkpoint).await,
            Self::Shared(l) => l.save_recovery_checkpoint(checkpoint).await,
            Self::Memory(l) => l.save_recovery_checkpoint(checkpoint).await,
        }
    }

    async fn save_recovery_checkpoint_with_replay_anchor(
        &self,
        anchor: &LogReplayAnchor,
        epoch: Epoch,
        checkpoint: LogRecoveryCheckpoint,
    ) -> Result<(), LogError> {
        match self {
            Self::Shared(log) => {
                log.save_recovery_checkpoint_with_replay_anchor(anchor, epoch, checkpoint)
                    .await
            }
            Self::Formatted(_) | Self::Memory(_) => Err(LogError::ReplayAnchorChanged),
        }
    }

    async fn load_recovery_checkpoint(&self) -> Result<Option<LogRecoveryCheckpoint>, LogError> {
        match self {
            Self::Formatted(l) => l.load_recovery_checkpoint().await,
            Self::Shared(l) => l.load_recovery_checkpoint().await,
            Self::Memory(l) => l.load_recovery_checkpoint().await,
        }
    }
}
