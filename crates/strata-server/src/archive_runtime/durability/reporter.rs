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
