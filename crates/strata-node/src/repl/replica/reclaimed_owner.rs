//! Binds a reclaimed owner's prior-quorum witness to its verified startup journal.

use strata_substrate::{LogDevice, LogPoint, LogReplayAnchor};

use super::{ReplicaInner, ReplicaState, resync_from_log_inner};
use crate::repl::{LogRecord, ReplError};

pub(in crate::repl) struct ReclaimedOwnerStartup {
    anchor: LogReplayAnchor,
    barrier: Option<LogPoint>,
}

impl ReplicaState {
    /// Records owner admission and any exact published barrier the startup commit proved.
    pub(crate) async fn record_reclaimed_owner_startup(
        &self,
        log: &impl LogDevice,
        anchor: LogReplayAnchor,
        barrier: Option<LogPoint>,
    ) -> Result<bool, ReplError> {
        let mut state = self.inner.lock().await;
        resync_from_log_inner(log, &mut state).await?;
        if !state.matches_replay_anchor(&anchor) {
            return Err(ReplError::ReplayAnchorChanged);
        }
        let mut witness = ReclaimedOwnerStartup { anchor, barrier };
        let intact = witness.still_intact(log, &state)?;
        if !intact {
            witness.barrier = None;
        }
        state.reclaimed_owner_startup = Some(witness);
        Ok(intact)
    }

    pub(in crate::repl) async fn has_reclaimed_owner_startup(&self) -> bool {
        self.inner.lock().await.reclaimed_owner_startup.is_some()
    }

    pub(in crate::repl) async fn confirms_reclaimed_owner_barrier(
        &self,
        log: &impl LogDevice,
        barrier: LogPoint,
    ) -> Result<bool, ReplError> {
        let mut state = self.inner.lock().await;
        resync_from_log_inner(log, &mut state).await?;
        match &state.reclaimed_owner_startup {
            Some(witness) if witness.barrier == Some(barrier) => witness.still_intact(log, &state),
            _ => Ok(false),
        }
    }
}

impl ReclaimedOwnerStartup {
    fn still_intact(&self, log: &impl LogDevice, state: &ReplicaInner) -> Result<bool, ReplError> {
        let Some(barrier) = self.barrier else {
            return Ok(false);
        };
        if !state.matches_replay_anchor(&self.anchor)
            || state.commit_index < barrier.position
            || !state.is_witness_complete()
            || !state.entries.get(&barrier.position).is_some_and(|entry| {
                entry.epoch == barrier.epoch
                    && LogRecord::decode(&entry.payload).is_ok_and(|record| {
                        record
                            == LogRecord::Barrier {
                                epoch: barrier.epoch,
                            }
                    })
            })
        {
            return Ok(false);
        }
        Ok(
            log.with_promised_replay_anchor(state.promised_epoch(), |current| {
                current.as_ref() == Some(&self.anchor)
            })? == Some(true),
        )
    }
}
