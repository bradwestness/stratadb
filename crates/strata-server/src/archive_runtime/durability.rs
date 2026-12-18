//! Post-commit acknowledgement from the live archive uploader.

use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use strata_node::TierProfile;
use strata_node::archive::UploadAdmission;
use strata_node::doc::DocumentVersion;
use strata_substrate::{Clock, Env, LogPoint, LogPosition};
use tokio::sync::{Semaphore, SemaphorePermit, watch};
use tonic::Status;

use crate::grpc::status::{archive_backpressure, archive_timeout};
use crate::grpc::{ServerContext, wait_for_shutdown};

use super::resume;
use super::slot::{SlotStream, VerifiedSlot};

const WAIT_LIMIT: Duration = Duration::from_secs(10);
// Outside this index, old live retries fail closed without an object listing.
const MAX_LIVE_SLOTS: usize = 4096;
const MAX_CONCURRENT_RECHECKS: usize = 4;
// Each reply can retain document payloads from a journal record of up to 6 MiB.
const MAX_ARCHIVED_REQUESTS: usize = 8;

#[derive(Default)]
struct Coverage {
    resumed: Option<resume::ResumePlan>,
    live: VecDeque<VerifiedSlot>,
    uploader: Option<UploadAdmission>,
    stopped: bool,
}

pub(crate) struct ArchiveDurability {
    coverage: watch::Sender<Coverage>,
    rechecks: Semaphore,
    admission: Semaphore,
}

impl Coverage {
    fn slot(&self, position: LogPosition) -> Option<VerifiedSlot> {
        if let Some(plan) = self
            .resumed
            .as_ref()
            .filter(|plan| position <= plan.point().position)
        {
            return plan.slot(position);
        }
        let index = self.live.partition_point(|slot| slot.through < position);
        self.live
            .get(index)
            .filter(|slot| slot.after.position < position)
            .cloned()
    }

    fn should_wait(&self, position: LogPosition) -> bool {
        !self.stopped && self.live.back().is_none_or(|slot| position > slot.through)
    }
}

impl Default for ArchiveDurability {
    fn default() -> Self {
        Self {
            coverage: watch::Sender::new(Coverage::default()),
            rechecks: Semaphore::new(MAX_CONCURRENT_RECHECKS),
            admission: Semaphore::new(MAX_ARCHIVED_REQUESTS),
        }
    }
}

impl ArchiveDurability {
    pub(crate) fn check_profile(profile: TierProfile) -> Result<(), Status> {
        if profile != TierProfile::Full {
            return Err(Status::unimplemented(
                "ARCHIVED durability requires a full-profile owner",
            ));
        }
        Ok(())
    }

    pub(crate) fn admit(&self) -> Result<SemaphorePermit<'_>, Status> {
        self.admission
            .try_acquire()
            .map_err(|_| archive_backpressure())
    }

    pub(crate) fn accepts_new_writes(&self) -> bool {
        let state = self.coverage.borrow();
        !state.stopped && state.uploader.as_ref().is_none_or(UploadAdmission::is_open)
    }

    #[cfg(test)]
    pub(super) fn has_slot(&self, position: LogPosition) -> bool {
        self.test_slot(position).is_some()
    }

    #[cfg(test)]
    pub(super) fn test_slot(&self, position: LogPosition) -> Option<VerifiedSlot> {
        self.coverage.borrow().slot(position)
    }

    pub(super) fn reporter(&self) -> Reporter {
        Reporter(self.coverage.clone())
    }

    pub(crate) async fn wait(
        &self,
        ctx: &ServerContext,
        version: DocumentVersion,
    ) -> Result<(), Status> {
        let mut cancel = ctx.subscribe_force_cancel();
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut cancel) => Err(Status::unavailable(
                "server shutting down after commit while waiting for archive",
            )),
            () = ctx.env.clock().sleep(WAIT_LIMIT) => Err(archive_timeout()),
            result = self.wait_for_coverage(ctx, version) => result,
        }
    }

    async fn wait_for_coverage(
        &self,
        ctx: &ServerContext,
        version: DocumentVersion,
    ) -> Result<(), Status> {
        let mut coverage = self.coverage.subscribe();
        loop {
            let (slot, should_wait) = {
                let state = coverage.borrow_and_update();
                (
                    state.slot(version.position),
                    state.should_wait(version.position),
                )
            };
            if let Some(slot) = slot {
                return self.verify_slot(ctx, version, &slot).await;
            }
            if !should_wait {
                let reason = if self.coverage.borrow().stopped {
                    "partition archive uploader stopped after mutation committed"
                } else {
                    "mutation committed but its archive receipt is no longer retained"
                };
                return Err(Status::unavailable(reason));
            }
            coverage.changed().await.map_err(|_| {
                Status::unavailable("partition archive uploader stopped after mutation committed")
            })?;
        }
    }

    async fn verify_slot(
        &self,
        ctx: &ServerContext,
        version: DocumentVersion,
        slot: &VerifiedSlot,
    ) -> Result<(), Status> {
        let _permit = self
            .rechecks
            .acquire()
            .await
            .map_err(|_| Status::unavailable("archive verification stopped"))?;
        if slot.verify(ctx, version).await.unwrap_or(false) {
            Ok(())
        } else {
            Err(Status::unavailable(
                "mutation committed but current archive coverage could not be verified",
            ))
        }
    }
}

/// Publishes only receipts for the live uploader, keeping the startup hint separate.
pub(super) struct Reporter(watch::Sender<Coverage>);

impl Reporter {
    pub(super) fn start(&self, resumed: resume::ResumePlan, uploader: UploadAdmission) {
        self.0.send_modify(|state| {
            state.resumed = Some(resumed);
            state.uploader = Some(uploader);
        });
    }

    pub(super) fn land(
        &self,
        stream: &Arc<SlotStream>,
        sequence: NonZeroU64,
        after: LogPoint,
        position: LogPosition,
    ) {
        self.0.send_modify(|state| {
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
        self.0.send_modify(|state| state.stopped = true);
    }
}

#[cfg(test)]
mod tests {
    use futures::poll;
    use strata_substrate::Epoch;
    use tonic::Code;

    use super::super::tests::test_context;
    use super::*;

    const TARGET: DocumentVersion = DocumentVersion {
        epoch: Epoch(1),
        position: LogPosition(2),
    };

    #[tokio::test(start_paused = true)]
    async fn a_stalled_upload_times_out_ten_seconds_after_commit() {
        let ctx = test_context();
        let _reporter = ctx.archive_durability.reporter();
        let wait = ctx.archive_durability.wait(&ctx, TARGET);
        tokio::pin!(wait);
        assert!(poll!(&mut wait).is_pending());
        tokio::time::advance(Duration::from_millis(9_999)).await;
        assert!(poll!(&mut wait).is_pending());
        tokio::time::advance(Duration::from_millis(1)).await;
        let status = wait.await.unwrap_err();
        assert_eq!(status.code(), Code::DeadlineExceeded);
        let detail = strata_proto::decode_error_detail(status.details()).unwrap();
        assert_eq!(detail.info.unwrap().reason, "ARCHIVE_TIMEOUT");
    }

    #[tokio::test]
    async fn force_shutdown_interrupts_an_archive_wait() {
        let ctx = test_context();
        let _reporter = ctx.archive_durability.reporter();
        let wait = ctx.archive_durability.wait(&ctx, TARGET);
        tokio::pin!(wait);
        assert!(poll!(&mut wait).is_pending());
        ctx.trigger_force_cancel();
        assert_eq!(wait.await.unwrap_err().code(), Code::Unavailable);
    }

    #[tokio::test]
    async fn archive_admission_is_partition_wide_and_released_on_cancellation() {
        let ctx = Arc::new(test_context());
        let mut permits = Vec::new();
        for _ in 1..MAX_ARCHIVED_REQUESTS {
            permits.push(ctx.archive_durability.admit().unwrap());
        }
        let (admitted, ready) = tokio::sync::oneshot::channel();
        let request = tokio::spawn({
            let ctx = Arc::clone(&ctx);
            async move {
                let _admission = ctx.archive_durability.admit().unwrap();
                admitted.send(()).unwrap();
                ctx.archive_durability.wait(&ctx, TARGET).await
            }
        });
        ready.await.unwrap();
        let status = ctx.archive_durability.admit().unwrap_err();
        assert_eq!(status.code(), Code::ResourceExhausted);
        let detail = strata_proto::decode_error_detail(status.details()).unwrap();
        assert_eq!(detail.info.unwrap().reason, "BACKPRESSURE");
        assert!(matches!(
            detail.detail,
            Some(strata_proto::v1::error_detail::Detail::RetryAfter(hint))
                if hint.signal() == strata_proto::v1::BackpressureSignal::UploadLag
                    && hint.delay_ms > 0
        ));
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        assert!(ctx.archive_durability.admit().is_ok());
    }

    #[tokio::test]
    async fn dropped_reporter_wakes_an_uncovered_commit() {
        let ctx = test_context();
        let reporter = ctx.archive_durability.reporter();
        let wait = ctx.archive_durability.wait(&ctx, TARGET);
        tokio::pin!(wait);
        assert!(poll!(&mut wait).is_pending());
        drop(reporter);
        assert_eq!(wait.await.unwrap_err().code(), Code::Unavailable);
    }
}
