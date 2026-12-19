//! Local snapshots for maintaining a replica's applied document view.

use strata_substrate::{LogEntry, LogPosition};

use super::ReplicaState;
use crate::repl::ReplError;
use crate::repl::rpc::{MAX_ENTRIES_PER_RPC, MAX_RPC_ENTRIES_WIRE_BYTES};

impl ReplicaState {
    pub(crate) async fn committed_document_page(
        &self,
        after: LogPosition,
        through: Option<LogPosition>,
    ) -> Result<Vec<LogEntry>, ReplError> {
        let log = self.inner.lock().await;
        let end = through.map_or(log.commit_index, |target| target.min(log.commit_index));
        if log.needs_resync() || after >= end {
            return Ok(Vec::new());
        }
        let from = LogPosition(after.0 + 1);
        let entries = log.collect_bounded_range(
            from,
            Some(end),
            MAX_ENTRIES_PER_RPC,
            MAX_RPC_ENTRIES_WIRE_BYTES,
        )?;
        if entries.first().is_none_or(|entry| entry.position != from) {
            return Err(ReplError::Codec(format!(
                "missing committed replica document entry at position {}",
                from.0
            )));
        }
        Ok(entries)
    }

    pub(crate) async fn document_commit_index(&self) -> LogPosition {
        let log = self.inner.lock().await;
        if log.needs_resync() {
            return LogPosition(0);
        }
        log.commit_index
    }
}
