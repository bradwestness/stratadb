//! Post-commit acknowledgement from the live archive uploader.

use std::collections::VecDeque;
use std::time::Duration;

use strata_node::TierProfile;
use strata_node::archive::UploadAdmission;
use strata_node::coord::PartitionHead;
use strata_node::doc::DocumentVersion;
use strata_substrate::LogPosition;
use tokio::sync::{Semaphore, SemaphorePermit, watch};
use tokio::time::Instant;
use tonic::Status;

use crate::grpc::status::{archive_backpressure, archive_timeout, degraded_archive_unavailable};
use crate::grpc::{ServerContext, wait_for_shutdown};

use super::resume;
use super::slot::VerifiedSlot;

mod reporter;

pub(super) use reporter::PendingCoverage;
pub(crate) use reporter::Reporter;

const WAIT_LIMIT: Duration = Duration::from_secs(10);
pub(crate) const DEGRADED_WAIT_LIMIT: Duration = Duration::from_secs(2);
// Outside this index, old live retries fail closed without an object listing.
const MAX_LIVE_SLOTS: usize = 4096;
const MAX_CONCURRENT_RECHECKS: usize = 4;
// Each reply can retain document payloads from a journal record of up to 6 MiB.
const MAX_ARCHIVED_REQUESTS: usize = 8;
const MAX_PENDING_DEGRADED_COMMITS: usize = 4096;

struct PendingCommit {
    through: LogPosition,
    deadline: Instant,
}

#[derive(Default)]
struct Coverage {
    resumed: Option<resume::ResumePlan>,
    live: VecDeque<VerifiedSlot>,
    uploader: Option<UploadAdmission>,
    stopped: bool,
    pending_degraded: VecDeque<PendingCommit>,
}

pub(crate) struct ArchiveDurability {
    coverage: watch::Sender<Coverage>,
    rechecks: Semaphore,
    admission: Semaphore,
}

impl Coverage {
    fn is_open(&self) -> bool {
        !self.stopped && self.uploader.as_ref().is_none_or(UploadAdmission::is_open)
    }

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
        !self.stopped
            && self
                .resumed
                .as_ref()
                .is_none_or(|plan| position > plan.point().position)
            && self.live.back().is_none_or(|slot| position > slot.through)
    }

    fn caught_up(&mut self, position: LogPosition) {
        let covered = self
            .pending_degraded
            .partition_point(|commit| commit.through <= position);
        self.pending_degraded.drain(..covered);
    }

    fn rewind_live(&mut self, after: LogPosition) {
        if self.live.back().is_none_or(|last| last.through <= after) {
            return;
        }
        let mut keep = self.live.partition_point(|slot| slot.through <= after);
        if let Some(slot) = self
            .live
            .get_mut(keep)
            .filter(|slot| slot.after.position < after)
        {
            slot.through = after;
            keep += 1;
        }
        self.live.truncate(keep);
    }

    fn record_degraded_commit(&mut self, position: LogPosition, deadline: Instant) {
        if !self.should_wait(position) {
            return;
        }
        let at_capacity = self.pending_degraded.len() == MAX_PENDING_DEGRADED_COMMITS;
        if let Some(last) = self.pending_degraded.back_mut() {
            if position <= last.through {
                return;
            }
            // A healthy owner can shrink even while degraded admission is closed.
            // Keep its new target without extending the existing stall deadline.
            if at_capacity {
                last.through = position;
                return;
            }
        }
        self.pending_degraded.push_back(PendingCommit {
            through: position,
            deadline,
        });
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
    /// The legacy uploader has installed its resume plan and durably passed this cut.
    pub(crate) fn permits_reclamation(&self, cut: LogPosition) -> bool {
        let coverage = self.coverage.borrow();
        coverage.is_open()
            && coverage.resumed.as_ref().is_some_and(|resume| {
                resume.point().position >= cut
                    || coverage.live.back().is_some_and(|slot| slot.through >= cut)
            })
    }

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
        self.coverage.borrow().is_open()
    }

    pub(crate) fn accepts_degraded_writes(&self) -> bool {
        let coverage = self.coverage.borrow();
        coverage.is_open()
            && coverage.pending_degraded.len() < MAX_PENDING_DEGRADED_COMMITS
            && coverage
                .pending_degraded
                .front()
                .is_none_or(|commit| Instant::now() < commit.deadline)
    }

    pub(crate) fn record_degraded_commit(&self, position: LogPosition, deadline: Instant) {
        // Admission reads this state directly. Only archive progress needs to wake waiters.
        self.coverage.send_if_modified(|coverage| {
            coverage.record_degraded_commit(position, deadline);
            false
        });
    }

    pub(crate) fn record_recovered_a5(&self, head: &PartitionHead, last_mutation: LogPosition) {
        // Activation can commit a recovered tail under its new A5 barrier.
        // Bound the target by the last replayed mutation to avoid waiting on barrier-only tails.
        let through = head
            .owner_history
            .values()
            .rev()
            .find_map(|entry| entry.last_position)
            .map(|watermark| watermark.min(last_mutation))
            .filter(|&position| position > LogPosition(0));
        if let Some(through) = through {
            // The previous process's monotonic deadline is unavailable. Require
            // verified coverage of the recovered watermark before more writes.
            self.record_degraded_commit(through, Instant::now());
        }
    }

    #[cfg(test)]
    pub(super) fn has_slot(&self, position: LogPosition) -> bool {
        self.test_slot(position).is_some()
    }

    #[cfg(test)]
    pub(super) fn test_slot(&self, position: LogPosition) -> Option<VerifiedSlot> {
        self.coverage.borrow().slot(position)
    }

    pub(crate) fn reporter(&self) -> Reporter {
        Reporter::new(self.coverage.clone())
    }

    #[cfg(test)]
    pub(super) async fn wait(
        &self,
        ctx: &ServerContext,
        version: DocumentVersion,
    ) -> Result<(), Status> {
        self.wait_from(ctx, version, Instant::now(), false).await
    }

    pub(super) fn stage_reporter(&self) -> (Reporter, PendingCoverage) {
        Reporter::stage(self.coverage.clone())
    }

    pub(crate) async fn wait_from(
        &self,
        ctx: &ServerContext,
        version: DocumentVersion,
        started: Instant,
        degraded: bool,
    ) -> Result<(), Status> {
        let result =
            confirm_within(ctx, started, degraded, self.wait_for_coverage(ctx, version)).await;
        if degraded {
            result.map_err(|_| degraded_archive_unavailable())
        } else {
            result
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

pub(crate) async fn confirm_within<T>(
    ctx: &ServerContext,
    started: Instant,
    degraded: bool,
    operation: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    let mut cancel = ctx.subscribe_force_cancel();
    let (limit, timeout): (Duration, fn() -> Status) = if degraded {
        (DEGRADED_WAIT_LIMIT, degraded_archive_unavailable)
    } else {
        (WAIT_LIMIT, archive_timeout)
    };
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut cancel) => Err(Status::unavailable(
            "server shutting down after commit while waiting for archive",
        )),
        () = tokio::time::sleep_until(started + limit) => Err(timeout()),
        result = operation => result,
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;
    use std::sync::Arc;

    use futures::poll;
    use strata_substrate::{Epoch, LogPoint};
    use tonic::Code;

    use super::super::{slot::SlotStream, tests::test_context};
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

    #[tokio::test(start_paused = true)]
    async fn cancelled_degraded_wait_still_stalls_admission_until_its_entry_lands() {
        use strata_node::archive::ArchiveIncarnation;
        use strata_node::coord::RetentionClass;

        let ctx = test_context();
        let reporter = ctx.archive_durability.reporter();
        let started = Instant::now();
        ctx.archive_durability
            .record_degraded_commit(TARGET.position, Instant::now() + DEGRADED_WAIT_LIMIT);
        let mut wait = Box::pin(
            ctx.archive_durability
                .wait_from(&ctx, TARGET, started, true),
        );
        assert!(poll!(&mut wait).is_pending());
        drop(wait);

        tokio::time::advance(Duration::from_millis(1_999)).await;
        assert!(ctx.archive_durability.accepts_degraded_writes());
        let newer = LogPosition(3);
        ctx.archive_durability
            .record_degraded_commit(newer, Instant::now() + DEGRADED_WAIT_LIMIT);
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(!ctx.archive_durability.accepts_degraded_writes());
        assert!(ctx.archive_durability.accepts_new_writes());

        let stream = Arc::new(SlotStream {
            generation: 1,
            retention_class: RetentionClass::Standard,
            incarnation: ArchiveIncarnation {
                node_id: "node-a".into(),
                node_epoch: 1,
            },
        });
        let first = LogPoint {
            position: LogPosition(1),
            epoch: Epoch(1),
        };
        reporter.land(
            &stream,
            NonZeroU64::MIN,
            LogPoint::default(),
            first.position,
        );
        assert!(!ctx.archive_durability.accepts_degraded_writes());
        reporter.land(&stream, NonZeroU64::new(2).unwrap(), first, TARGET.position);
        assert!(ctx.archive_durability.accepts_degraded_writes());
        tokio::time::advance(Duration::from_millis(1_999)).await;
        assert!(!ctx.archive_durability.accepts_degraded_writes());
        reporter.land(&stream, NonZeroU64::new(2).unwrap(), first, newer);
        assert!(ctx.archive_durability.accepts_degraded_writes());
    }

    #[tokio::test]
    async fn staged_receipts_clear_pending_commits_only_on_successful_attachment() {
        use strata_node::archive::ArchiveIncarnation;
        use strata_node::coord::RetentionClass;

        let ctx = test_context();
        let (reporter, pending) = ctx.archive_durability.stage_reporter();
        ctx.archive_durability
            .record_degraded_commit(TARGET.position, Instant::now());
        let stream = Arc::new(SlotStream {
            generation: 1,
            retention_class: RetentionClass::Standard,
            incarnation: ArchiveIncarnation {
                node_id: ctx.node_id.clone(),
                node_epoch: 1,
            },
        });
        reporter.land(
            &stream,
            NonZeroU64::MIN,
            LogPoint::default(),
            TARGET.position,
        );
        assert!(
            pending
                .publish(|| anyhow::bail!("attachment failed"))
                .is_err()
        );
        assert!(!ctx.archive_durability.accepts_degraded_writes());
        assert!(!ctx.archive_durability.has_slot(TARGET.position));

        pending.publish(|| Ok(())).unwrap();
        assert!(ctx.archive_durability.accepts_degraded_writes());
        assert!(ctx.archive_durability.has_slot(TARGET.position));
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
