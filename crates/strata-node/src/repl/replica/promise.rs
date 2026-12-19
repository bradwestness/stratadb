//! Durable fencing and cached promise observation.

use strata_substrate::{Epoch, LogDevice};
use tokio::sync::watch;

use super::{
    ReplError, ReplicaState, ensure_promised_epoch, resync_from_log_inner, sync_meta_inner,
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
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await?;
        match ensure_promised_epoch(log, &mut guard, epoch).await? {
            Ok(promised) | Err(promised) => Ok(promised),
        }
    }
}
