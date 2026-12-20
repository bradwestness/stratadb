//! Durable fencing and cached promise observation.

use strata_substrate::{Epoch, LogDevice, LogError, LogReplayAnchor, ReplicaMeta};
use tokio::sync::watch;

use super::{
    JournalResync, ReplError, ReplicaInner, ReplicaState, resync_from_log_inner, sync_meta_inner,
};

impl ReplicaState {
    /// Returns the replica's cached `promised_epoch`.
    pub async fn promised_epoch(&self) -> Epoch {
        self.inner.lock().await.promised_epoch()
    }

    /// Watches the latest observed durable promise without acquiring the replica lock.
    #[must_use]
    pub fn watch_promise(&self) -> watch::Receiver<Epoch> {
        self.promise.subscribe()
    }

    /// Synchronizes cached `promised_epoch` (and any interrupted write state) with durable `log`.
    pub async fn sync_promised_epoch<L: LogDevice>(&self, log: &L) -> Result<Epoch, ReplError> {
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await?;
        sync_meta_inner(log, &mut guard).await
    }

    /// Durably advances `promised_epoch` to at least `epoch` (`A1`), synchronizing against
    /// durable [`LogDevice::load_meta`] so external updates (e.g. `coord::attempt_takeover`)
    /// are never masked.
    pub async fn fence_epoch<L: LogDevice>(
        &self,
        log: &L,
        epoch: Epoch,
    ) -> Result<Epoch, ReplError> {
        self.fence_epoch_for_replay(log, epoch, None).await
    }

    pub(in crate::repl) async fn fence_epoch_for_replay(
        &self,
        log: &impl LogDevice,
        epoch: Epoch,
        anchor: Option<&LogReplayAnchor>,
    ) -> Result<Epoch, ReplError> {
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await?;
        match ensure_promise(log, &mut guard, epoch, anchor).await? {
            Ok(promised) | Err(promised) => Ok(promised),
        }
    }
}

pub(crate) async fn ensure_promised_epoch<L: LogDevice>(
    log: &L,
    guard: &mut ReplicaInner,
    epoch: Epoch,
) -> Result<Result<Epoch, Epoch>, ReplError> {
    ensure_promise(log, guard, epoch, None).await
}

async fn ensure_promise(
    log: &impl LogDevice,
    guard: &mut ReplicaInner,
    epoch: Epoch,
    anchor: Option<&LogReplayAnchor>,
) -> Result<Result<Epoch, Epoch>, ReplError> {
    let current = sync_meta_inner(log, guard).await?;
    if epoch < current {
        return Ok(Err(current));
    }
    if epoch > current {
        guard.resync = JournalResync::Metadata;
        let metadata = ReplicaMeta {
            promised_epoch: epoch,
            min_witness_point: guard.min_witness_point,
        };
        match anchor {
            Some(anchor) => log
                .save_meta_with_replay_anchor(anchor, &metadata)
                .await
                .map_err(|err| match err {
                    LogError::ReplayAnchorChanged => ReplError::ReplayAnchorChanged,
                    err => err.into(),
                })?,
            None => log.save_meta(&metadata).await?,
        }
        let after = sync_meta_inner(log, guard).await?;
        guard.resync = JournalResync::Clean;
        if after > epoch {
            return Ok(Err(after));
        }
        if after < epoch {
            guard.promise.send_replace(epoch);
        }
    }
    Ok(Ok(guard.promised_epoch()))
}
