//! Exact committed-entry proofs for archive coverage.

use strata_substrate::{Epoch, LogDevice, LogEntry, LogPoint, LogPosition, LogReplayAnchor};

use super::{ReplError, ReplicaInner, ReplicaState};

pub(crate) enum CommitInstall {
    Checked(bool),
    Busy,
    NeedsResync,
}

/// Result of a bounded check of the live journal and replica commit.
pub enum ArchiveCommitProof<T> {
    /// The proof was valid and the guarded callback returned a value.
    Verified(T),
    /// A concurrent operation prevented the check.
    Unavailable,
    /// An interrupted journal operation must be reconciled before checking again.
    NeedsResync,
    /// The promise, journal history, or committed point did not match.
    Rejected,
}

impl ReplicaState {
    /// Checks the local commit and runs a short callback under the live replay
    /// anchor and durable promise. The callback may reject the anchor by returning
    /// `None`. It must neither reenter the log nor wait on other work.
    pub async fn try_with_archive_commit<L: LogDevice, T>(
        &self,
        log: &L,
        epoch: Epoch,
        through: LogPoint,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> Option<T>,
    ) -> Result<ArchiveCommitProof<T>, ReplError> {
        let Ok(guard) = self.inner.try_lock() else {
            return Ok(ArchiveCommitProof::Unavailable);
        };
        let promised_epoch = guard.promised_epoch();
        if promised_epoch > epoch {
            return Err(ReplError::Fenced { promised_epoch });
        }
        let mut proof = None;
        let checked = log.with_promised_replay_anchor(epoch, |anchor| {
            proof = Some(check_archive_commit(
                &guard, epoch, through, anchor, inspect,
            ));
            true
        })?;
        drop(guard);
        // Only the promise guard can return false. Read back the monotonic
        // promise to distinguish a successor from other rejected proofs.
        if checked == Some(false)
            && let Some(meta) = log.load_meta().await?
            && meta.promised_epoch > epoch
        {
            return Err(ReplError::Fenced {
                promised_epoch: meta.promised_epoch,
            });
        }
        Ok(match checked {
            Some(_) => proof.unwrap_or(ArchiveCommitProof::Rejected),
            None => ArchiveCommitProof::Unavailable,
        })
    }

    /// Installs a committed view while replica transitions and durable promise writes are excluded.
    pub(crate) fn try_with_committed_epoch<L: LogDevice>(
        &self,
        log: &L,
        epoch: Epoch,
        through: LogPosition,
        install: impl FnOnce() -> bool,
    ) -> Result<CommitInstall, ReplError> {
        let Ok(guard) = self.inner.try_lock() else {
            return Ok(CommitInstall::Busy);
        };
        if guard.needs_resync() {
            return Ok(CommitInstall::NeedsResync);
        }
        if guard.promised_epoch() != epoch || guard.commit_index < through {
            return Ok(CommitInstall::Checked(false));
        }
        Ok(log
            .with_promised_epoch(epoch, install)?
            .map_or(CommitInstall::Busy, CommitInstall::Checked))
    }

    /// Compares bytes loaded from the durable journal before a restart. The caller supplies
    /// independent publication evidence because startup has not rebuilt the commit index yet.
    pub async fn matches_restart_entry(&self, expected_epoch: Epoch, entry: &LogEntry) -> bool {
        let guard = self.inner.lock().await;
        !guard.needs_resync()
            && guard.promised_epoch() == expected_epoch
            && guard.entries.get(&entry.position) == Some(entry)
    }

    /// Compares an archive entry to a cached committed entry without starting journal I/O.
    /// An interrupted write or changed promise makes the cached proof unavailable.
    pub async fn matches_cached_commit(&self, expected_epoch: Epoch, entry: &LogEntry) -> bool {
        let guard = self.inner.lock().await;
        !guard.needs_resync() && matches_commit(&guard, expected_epoch, entry)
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
        if guard.needs_resync() {
            // Drain queued I/O and recheck just the entry. Leave full suffix
            // recovery to the next operation that needs it.
            log.append(None, &[]).await?;
            if log.read(entry.position, 1).await?.first() != Some(entry) {
                return Ok(false);
            }
        }
        // Both a promise write and a reset can invalidate the cache without taking the replica lock.
        Ok(log
            .with_promised_replay_anchor(expected_epoch, |anchor| {
                anchor
                    .as_ref()
                    .is_none_or(|anchor| guard.matches_replay_anchor(anchor))
            })?
            .unwrap_or(false))
    }
}

fn check_archive_commit<T>(
    guard: &ReplicaInner,
    epoch: Epoch,
    through: LogPoint,
    anchor: Option<LogReplayAnchor>,
    inspect: impl FnOnce(Option<LogReplayAnchor>) -> Option<T>,
) -> ArchiveCommitProof<T> {
    let matches_anchor = anchor.as_ref().map_or_else(
        || guard.replay_point() == LogPoint::default(),
        |anchor| guard.matches_replay_anchor(anchor),
    );
    if !matches_anchor {
        return ArchiveCommitProof::Rejected;
    }
    if guard.needs_resync() {
        return ArchiveCommitProof::NeedsResync;
    }
    if guard.promised_epoch() == epoch
        && guard.commit_index >= through.position
        && guard.point_at(through.position) == Some(through)
        && let Some(value) = inspect(anchor)
    {
        return ArchiveCommitProof::Verified(value);
    }
    ArchiveCommitProof::Rejected
}

fn matches_commit(guard: &ReplicaInner, expected_epoch: Epoch, entry: &LogEntry) -> bool {
    guard.promised_epoch() == expected_epoch
        && entry.position <= guard.commit_index
        && guard.entries.get(&entry.position) == Some(entry)
}
