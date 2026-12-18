//! Exact committed-entry proofs for archive coverage.

use strata_substrate::{Epoch, LogDevice, LogEntry};

use super::{ReplError, ReplicaInner, ReplicaState};

impl ReplicaState {
    /// Compares bytes loaded from the durable journal before a restart. The caller supplies
    /// independent publication evidence because startup has not rebuilt the commit index yet.
    pub async fn matches_restart_entry(&self, expected_epoch: Epoch, entry: &LogEntry) -> bool {
        let guard = self.inner.lock().await;
        !guard.needs_resync
            && guard.promised_epoch == expected_epoch
            && guard.entries.get(&entry.position) == Some(entry)
    }

    /// Compares an archive entry to a cached committed entry without starting journal I/O.
    /// An interrupted write or changed promise makes the cached proof unavailable.
    pub async fn matches_cached_commit(&self, expected_epoch: Epoch, entry: &LogEntry) -> bool {
        let guard = self.inner.lock().await;
        !guard.needs_resync && matches_commit(&guard, expected_epoch, entry)
    }

    /// Checks an exact committed entry and the durable promise for the supplied epoch.
    /// After an interrupted local operation, also checks the entry against the journal.
    pub async fn verify_committed_entry<L: LogDevice>(
        &self,
        log: &L,
        expected_epoch: Epoch,
        entry: &LogEntry,
    ) -> Result<bool, ReplError> {
        let guard = self.inner.lock().await;
        if !matches_commit(&guard, expected_epoch, entry) {
            return Ok(false);
        }
        if guard.needs_resync {
            // Drain queued I/O and recheck just the entry. Leave full suffix
            // recovery to the next operation that needs it.
            log.append(None, &[]).await?;
            if log.read(entry.position, 1).await?.first() != Some(entry) {
                return Ok(false);
            }
        }
        // The coordinator can advance the durable promise without taking the replica lock.
        Ok(log
            .load_meta()
            .await?
            .is_some_and(|meta| meta.promised_epoch == expected_epoch))
    }
}

fn matches_commit(guard: &ReplicaInner, expected_epoch: Epoch, entry: &LogEntry) -> bool {
    guard.promised_epoch == expected_epoch
        && entry.position <= guard.commit_index
        && guard.entries.get(&entry.position) == Some(entry)
}
