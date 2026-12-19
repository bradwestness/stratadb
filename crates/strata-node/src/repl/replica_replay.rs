//! Reconstructs the replica index from confirmed journal pages.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use strata_substrate::{Epoch, LogDevice, LogEntry, LogPoint, LogPosition};

use super::error::ReplError;
use super::replica_log::{JournalResync, ReplicaInner};

const PAGE_SIZE: usize = 1024;

pub(super) struct RecoveredReplicaLog {
    pub(super) base: Option<LogPoint>,
    pub(super) entries: BTreeMap<LogPosition, LogEntry>,
}

impl RecoveredReplicaLog {
    pub(super) async fn open<L: LogDevice>(log: &L, promised: Epoch) -> Result<Self, ReplError> {
        let mut page = log.read_for_replay(LogPosition(1), PAGE_SIZE).await?;
        let base = page.base;
        validate_base(base.unwrap_or_default(), promised)?;
        let mut recovered = Self {
            base,
            entries: BTreeMap::new(),
        };
        let mut next = successor(base.unwrap_or_default().position);
        while !page.entries.is_empty() {
            next = recovered.insert_page(next, page.entries)?;
            let Some(from) = next else { break };
            page = log.read_for_replay(from, PAGE_SIZE).await?;
            require_same_base(base, page.base)?;
        }
        Ok(recovered)
    }

    fn insert_page(
        &mut self,
        mut next: Option<LogPosition>,
        entries: Vec<LogEntry>,
    ) -> Result<Option<LogPosition>, ReplError> {
        for entry in entries {
            let expected = next.ok_or_else(|| {
                ReplError::Codec("journal entries follow the maximum log position".into())
            })?;
            if entry.position < expected || (self.base.is_some() && entry.position != expected) {
                return Err(unexpected_position(expected, entry.position));
            }
            next = successor(entry.position);
            self.entries.insert(entry.position, entry);
        }
        Ok(next)
    }
}

pub(super) async fn reconcile_tail<L: LogDevice>(
    log: &L,
    replica: &mut ReplicaInner,
    mut from: LogPosition,
) -> Result<(), ReplError> {
    let mut page = log.read_for_replay(from, PAGE_SIZE).await?;
    require_same_base(replica.replay_base, page.base)?;
    // The uncertain append cannot have touched the committed prefix. Discard
    // only the affected index suffix before reconstructing it in place.
    drop(replica.entries.split_off(&from));
    while !page.entries.is_empty() {
        for entry in page.entries {
            if entry.position != from {
                return Err(unexpected_position(from, entry.position));
            }
            replica.entries.insert(from, entry);
            let Some(next) = successor(from) else {
                return Ok(());
            };
            from = next;
        }
        replica.resync = JournalResync::Tail(from);
        tokio::task::yield_now().await;
        page = log.read_for_replay(from, PAGE_SIZE).await?;
        require_same_base(replica.replay_base, page.base)?;
    }
    Ok(())
}

fn validate_base(base: LogPoint, promised: Epoch) -> Result<(), ReplError> {
    if (base.position.0 == 0) != (base.epoch.0 == 0) || base.epoch > promised {
        return Err(ReplError::Codec(format!(
            "invalid local journal base ({}, {}) for promised epoch {}",
            base.position.0, base.epoch.0, promised.0,
        )));
    }
    Ok(())
}

fn require_same_base(
    expected: Option<LogPoint>,
    observed: Option<LogPoint>,
) -> Result<(), ReplError> {
    if expected != observed {
        return Err(ReplError::Codec(
            "local journal base changed during replica replay".into(),
        ));
    }
    Ok(())
}

fn successor(position: LogPosition) -> Option<LogPosition> {
    position.0.checked_add(1).map(LogPosition)
}

fn unexpected_position(expected: LogPosition, found: LogPosition) -> ReplError {
    ReplError::Codec(format!(
        "non-contiguous journal tail at position {} (found {})",
        expected.0, found.0,
    ))
}
