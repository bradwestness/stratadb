//! Keeps bootstrap receipt coverage private until owner installation.

use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, MutexGuard};

use anyhow::{Context, Result, ensure};
use strata_node::archive::UploadAdmission;
use strata_substrate::{LogPoint, LogPosition};
use tokio::sync::watch;

use super::super::{
    resume,
    slot::{SlotStream, VerifiedSlot},
};
use super::{Coverage, MAX_LIVE_SLOTS};

/// Holds receipts privately until startup installs the fenced owner.
pub(in crate::archive_runtime) struct PendingCoverage {
    live: watch::Sender<Coverage>,
    staged: Arc<Mutex<Option<Coverage>>>,
}

impl PendingCoverage {
    pub(in crate::archive_runtime) fn publish(
        &self,
        attach: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let mut staged = lock_staged(&self.staged);
        let state = staged
            .as_mut()
            .context("startup archive coverage already published")?;
        ensure!(
            state.is_open(),
            "startup archive coverage is no longer available"
        );
        attach()?;
        let state = std::mem::take(state);
        let through = state.live.back().map_or_else(
            || {
                state
                    .resumed
                    .as_ref()
                    .map_or(LogPosition(0), |plan| plan.point().position)
            },
            |slot| slot.through,
        );
        self.live.send_modify(|live| {
            live.caught_up(through);
            live.resumed = state.resumed;
            live.live = state.live;
            live.uploader = state.uploader;
        });
        *staged = None;
        Ok(())
    }

    pub(in crate::archive_runtime) fn check_available(&self) -> Result<()> {
        ensure!(
            lock_staged(&self.staged)
                .as_ref()
                .is_none_or(Coverage::is_open),
            "startup archive coverage is no longer available"
        );
        Ok(())
    }

    pub(in crate::archive_runtime) fn discard(&self) {
        if let Some(state) = lock_staged(&self.staged).as_mut() {
            *state = Coverage {
                stopped: true,
                ..Coverage::default()
            };
        }
    }
}

fn lock_staged(staged: &Mutex<Option<Coverage>>) -> MutexGuard<'_, Option<Coverage>> {
    staged
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(crate) struct Reporter {
    live: watch::Sender<Coverage>,
    staged: Option<Arc<Mutex<Option<Coverage>>>>,
}

impl Reporter {
    pub(crate) fn start_dynamic(&self, after: LogPoint, uploader: UploadAdmission) {
        self.start(resume::ResumePlan::from_verified_base(after), uploader);
    }

    pub(crate) fn land_dynamic(
        &self,
        stream: &Arc<SlotStream>,
        sequence: NonZeroU64,
        after: LogPoint,
        through: LogPosition,
    ) {
        self.land(stream, sequence, after, through);
    }

    pub(super) fn new(live: watch::Sender<Coverage>) -> Self {
        Self { live, staged: None }
    }

    pub(super) fn stage(live: watch::Sender<Coverage>) -> (Self, PendingCoverage) {
        let staged = Arc::new(Mutex::new(Some(Coverage::default())));
        let reporter = Self {
            live: live.clone(),
            staged: Some(Arc::clone(&staged)),
        };
        (reporter, PendingCoverage { live, staged })
    }

    fn update(&self, update: impl FnOnce(&mut Coverage)) {
        if let Some(staged) = &self.staged
            && let Some(state) = lock_staged(staged).as_mut()
        {
            if !state.stopped {
                update(state);
            }
            return;
        }
        self.live.send_modify(update);
    }

    pub(in crate::archive_runtime) fn start(
        &self,
        resumed: resume::ResumePlan,
        uploader: UploadAdmission,
    ) {
        self.update(|state| {
            state.stopped = false;
            state.caught_up(resumed.point().position);
            state.resumed = Some(resumed);
            state.uploader = Some(uploader);
        });
    }

    pub(in crate::archive_runtime) fn land(
        &self,
        stream: &Arc<SlotStream>,
        sequence: NonZeroU64,
        after: LogPoint,
        position: LogPosition,
    ) {
        self.update(|state| {
            state.caught_up(position);
            // A successor can upload entries again when the prior epoch never published them.
            state.rewind_live(after.position);
            if let Some(last) = state
                .live
                .back_mut()
                .filter(|last| last.sequence == sequence)
            {
                last.through = position;
                return;
            }
            if state.live.len() == MAX_LIVE_SLOTS {
                state.live.pop_front();
            }
            state.live.push_back(VerifiedSlot {
                stream: Arc::clone(stream),
                sequence,
                after,
                through: position,
            });
        });
    }
}

impl Drop for Reporter {
    fn drop(&mut self) {
        self.update(|state| state.stopped = true);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use strata_host::{TonicPeerTransport, TonicTransportConfig};
    use strata_node::archive::{SegmentUploader, UploaderConfig};
    use strata_node::coord::RetentionClass;
    use strata_substrate::memory::MemoryObjectStore;
    use strata_substrate::{Epoch, LogPoint, LogPosition};

    use crate::env::{ConfiguredObjectStore, ServerEnv};

    use super::super::ArchiveDurability;

    #[test]
    fn c2_reporter_start_clears_stopped_after_prior_worker_drop() {
        let tracker = ArchiveDurability::default();
        let env = Arc::new(ServerEnv::new(
            ConfiguredObjectStore::Memory(MemoryObjectStore::default()),
            None,
            TonicPeerTransport::new(TonicTransportConfig::default()),
        ));
        let cfg = UploaderConfig {
            generation: 1,
            retention_class: RetentionClass::default(),
            node_id: "n1".into(),
            node_epoch: 1,
            flush_tick: Duration::from_millis(25),
            max_in_flight: 1,
        };
        let (handle1, _u1) = SegmentUploader::new(Arc::clone(&env), cfg.clone()).unwrap();
        let r1 = tracker.reporter();
        r1.start_dynamic(
            LogPoint {
                epoch: Epoch(1),
                position: LogPosition(0),
            },
            handle1.admission(),
        );
        assert!(tracker.accepts_new_writes());
        drop(r1);
        assert!(!tracker.accepts_new_writes());

        // Same-boot respawn must re-open admission cleanly.
        let (handle2, _u2) = SegmentUploader::new(env, cfg).unwrap();
        let r2 = tracker.reporter();
        r2.start_dynamic(
            LogPoint {
                epoch: Epoch(2),
                position: LogPosition(5),
            },
            handle2.admission(),
        );
        assert!(tracker.accepts_new_writes());
    }
}
