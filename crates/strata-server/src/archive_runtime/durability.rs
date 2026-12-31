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

/// Borrowed local partition handles for [`ArchiveDurability::wait_for_partition`].
pub(crate) struct PartitionArchiveTarget<'a> {
    pub(crate) partition_id: &'a str,
    pub(crate) replica: &'a strata_node::repl::ReplicaState,
    pub(crate) log: &'a crate::env::ConfiguredLogDevice,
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

    pub(crate) async fn wait_for_partition(
        &self,
        ctx: &ServerContext,
        target: PartitionArchiveTarget<'_>,
        version: DocumentVersion,
        started: Instant,
        degraded: bool,
    ) -> Result<(), Status> {
        let result = confirm_within(
            ctx,
            started,
            degraded,
            self.wait_for_partition_coverage(
                ctx,
                target.partition_id,
                target.replica,
                target.log,
                version,
            ),
        )
        .await;
        if degraded {
            result.map_err(|_| degraded_archive_unavailable())
        } else {
            result
        }
    }

    async fn wait_for_partition_coverage(
        &self,
        ctx: &ServerContext,
        partition_id: &str,
        replica: &strata_node::repl::ReplicaState,
        log: &crate::env::ConfiguredLogDevice,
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
                let _permit = self
                    .rechecks
                    .acquire()
                    .await
                    .map_err(|_| Status::unavailable("archive verification stopped"))?;
                return if slot
                    .verify_for_partition(ctx, partition_id, replica, log, version)
                    .await
                    .unwrap_or(false)
                {
                    Ok(())
                } else {
                    Err(Status::unavailable(
                        "mutation committed but current archive coverage could not be verified",
                    ))
                };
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
mod tests;
