//! Oldest-first maintenance ordered with the live journal writer.

mod admission;
mod guard;
mod publication;
#[cfg(all(test, target_os = "linux"))]
mod tests;

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use strata_substrate::{LogError, LogPoint, LogPosition};
use tokio::sync::{oneshot, watch};

use crate::journal::queue::WriteRequest;

use super::super::bases::MAX_BASE_PARTITIONS;
use super::super::node::TrimSnapshot;
use super::super::{JournalBases, JournalTrimPlan};
use super::Runtime;
use super::writer::{Command, PartitionWriter};
use admission::{Revocation, TrimAdmission};
pub use guard::JournalTrimGuard;

type Frontiers = BTreeMap<u64, LogPoint>;
type ScannedTrim<T> = (
    TrimSnapshot,
    Result<Option<T>, LogError>,
    tokio::sync::OwnedSemaphorePermit,
);
type ScanCheck<'a> = dyn Fn() -> Result<(), LogError> + 'a;

const DEFAULT_MAX_RETAINED_SEGMENTS: usize = 1024;
const AUTHORIZED_QUEUE_BUDGET: Duration = Duration::from_secs(2);

/// Where a fold can stop to prepare for reclamation of the oldest sealed segment.
#[derive(Debug, PartialEq, Eq)]
pub enum OldestFoldTargets {
    /// The writer had no sealed segment when it took the snapshot.
    NoSealedSegment,
    /// The applied points did not cover the boundary, or the snapshot became stale.
    Pending,
    /// Exact sealed replay points, including any bases carried from earlier cuts.
    Ready(JournalBases),
}

/// A fold observation for one partition of the shared journal.
#[derive(Debug, PartialEq, Eq)]
pub enum SealedFoldTarget {
    /// No sealed boundary advances the durable fold.
    NoCandidate,
    /// A candidate could not be verified against the applied prefix.
    Pending,
    /// The earliest verified sealed point that advances the fold.
    Ready(LogPoint),
}

#[derive(Debug)]
enum ScanOutcome<T> {
    NoSealedSegment,
    Changed,
    Current(Option<T>),
}

impl<T> ScanOutcome<T> {
    fn current(self) -> Option<T> {
        match self {
            Self::Current(result) => result,
            Self::NoSealedSegment | Self::Changed => None,
        }
    }
}

/// A subscription to the shared journal's confirmed segment rolls.
/// Multiple rolls can coalesce into a single observation of the latest sequence.
pub struct SegmentRollWatch {
    rolls: watch::Receiver<NonZeroU64>,
}

impl SegmentRollWatch {
    /// Copies the latest confirmed active sequence without consuming a notification.
    #[must_use]
    pub fn latest(&self) -> NonZeroU64 {
        *self.rolls.borrow()
    }

    /// Waits for a new confirmed sequence and marks the returned sequence as seen.
    /// Returns `None` after the writer closes and all updates have been seen.
    /// This wait is cancel-safe.
    pub async fn changed(&mut self) -> Option<NonZeroU64> {
        self.rolls.changed().await.ok()?;
        Some(*self.rolls.borrow_and_update())
    }
}

/// Plans and commits oldest-first trim through the running node journal writer.
#[derive(Clone)]
pub struct JournalTrimmer {
    runtime: Arc<Runtime>,
    max_retained_segments: usize,
    live: bool,
    shutdown: Option<watch::Receiver<bool>>,
    queue_budget: Option<Duration>,
}

impl JournalTrimmer {
    pub(super) const fn new(runtime: Arc<Runtime>) -> Self {
        Self {
            runtime,
            max_retained_segments: DEFAULT_MAX_RETAINED_SEGMENTS,
            live: false,
            shutdown: None,
            queue_budget: None,
        }
    }

    /// Watches the active segment sequence after the writer confirms each roll.
    /// Slow readers see the latest sequence. The receiver closes with the writer.
    #[must_use]
    pub fn watch_segment_rolls(&self) -> SegmentRollWatch {
        let mut rolls = self.runtime.rolls.clone();
        rolls.borrow_and_update();
        SegmentRollWatch { rolls }
    }

    /// Sets the maximum number of sealed segments allowed after the proposed cut.
    ///
    /// Planning and reclaim both return [`LogError::Io`] before scanning if this
    /// handle's limit is exceeded. The default is 1024. The oldest segment and
    /// the active segment are excluded from the limit.
    #[must_use]
    pub const fn with_max_retained_segments(mut self, limit: usize) -> Self {
        self.max_retained_segments = limit;
        self
    }

    /// Streams confirmed segment versions from the writer's index, with constant
    /// snapshot space. Live scans accept append-only extensions and queue for
    /// the maintenance permit so a competing scan cannot hide a fold boundary.
    #[must_use]
    pub const fn for_live_maintenance(mut self) -> Self {
        self.live = true;
        self.max_retained_segments = usize::MAX;
        self
    }

    /// Plans the oldest sealed cut against a confirmed boundary captured in queue order.
    ///
    /// Supply authoritative frontiers for archived and folded records beyond the
    /// idempotency window. Returns `None` when no oldest cut is currently eligible
    /// or concurrent writes advance the captured boundary.
    /// A concurrent maintenance request returns [`LogError::Io`].
    pub async fn plan_oldest_trim(
        &self,
        frontiers: BTreeMap<u64, LogPoint>,
    ) -> Result<Option<JournalTrimPlan>, LogError> {
        self.verify(
            frontiers,
            |snapshot, frontiers, check| snapshot.plan(frontiers, check),
            |_, plan, _| Ok(plan),
        )
        .await
        .map(ScanOutcome::current)
    }

    /// Finds the oldest sealed segment's exact fold endpoints from applied commit points.
    /// An applied point can equal a segment's endpoint. Each new nonzero endpoint
    /// must survive in the retained journal through the supplied applied point.
    /// Reclamation still needs independently verified archive, fold, and expiration evidence.
    /// A concurrent maintenance request returns [`LogError::Io`].
    pub async fn oldest_fold_targets(
        &self,
        applied: BTreeMap<u64, LogPoint>,
    ) -> Result<OldestFoldTargets, LogError> {
        let outcome = self
            .verify(
                applied,
                |snapshot, applied, check| snapshot.fold_targets(applied, check),
                PartitionWriter::finish_fold_targets,
            )
            .await?;
        Ok(match outcome {
            ScanOutcome::NoSealedSegment => OldestFoldTargets::NoSealedSegment,
            ScanOutcome::Changed | ScanOutcome::Current(None) => OldestFoldTargets::Pending,
            ScanOutcome::Current(Some(bases)) => OldestFoldTargets::Ready(bases),
        })
    }

    /// Finds the first sealed fold point above an already durable fold.
    ///
    /// This is a read-only hint for a single-partition fold. A candidate that
    /// also needs other partitions, or a stale observation, is pending.
    pub async fn sealed_fold_target(
        &self,
        slot: u64,
        applied: LogPoint,
        folded_through: LogPosition,
    ) -> Result<SealedFoldTarget, LogError> {
        let outcome = self
            .verify(
                BTreeMap::from([(slot, applied)]),
                move |snapshot, applied, check| {
                    snapshot.sealed_fold_target(slot, applied, folded_through, check)
                },
                move |writer, target, check| writer.finish_sealed_fold_target(slot, target, check),
            )
            .await?;
        Ok(match outcome {
            ScanOutcome::NoSealedSegment => SealedFoldTarget::NoCandidate,
            ScanOutcome::Changed | ScanOutcome::Current(None) => SealedFoldTarget::Pending,
            ScanOutcome::Current(Some(target)) => target,
        })
    }

    /// Commits the planned cut with verified context for each nonzero base.
    ///
    /// Readers caching log history can coordinate installation with the journal's
    /// replay anchor guard. The writer rechecks the plan and frontiers before changing the
    /// disk and publishes the resulting replay views before returning `Some`.
    /// A later retained reset takes precedence over context from the cut. Returns
    /// `None` if the proof fails or writes advance the boundary during verification.
    /// After a successful scan of a current boundary, revalidation checks every
    /// attached promise even when the cut is ineligible. It returns [`LogError::Io`]
    /// if the number of attached partitions exceeds the base-table row limit.
    /// A concurrent maintenance request returns [`LogError::Io`]. Dropping the
    /// future cancels verification. Once publication starts, it runs to completion.
    pub async fn reclaim_oldest(
        &self,
        frontiers: BTreeMap<u64, LogPoint>,
        plan: JournalTrimPlan,
    ) -> Result<Option<NonZeroU64>, LogError> {
        self.reclaim_ordered(frontiers, plan, None, std::future::ready(Ok(Some(()))))
            .await
    }

    async fn reclaim_ordered<A: Send + 'static>(
        &self,
        frontiers: Frontiers,
        plan: JournalTrimPlan,
        guard: Option<JournalTrimGuard>,
        authorize: impl Future<Output = Result<Option<A>, LogError>> + Send,
    ) -> Result<Option<NonZeroU64>, LogError> {
        self.verify_with_authority(
            frontiers,
            move |snapshot, frontiers, check| snapshot.prepare_cut(frontiers, Some(&plan), check),
            authorize,
            move |writer, prepared, check| writer.reclaim_trim(prepared, guard.as_ref(), check),
        )
        .await
        .map(ScanOutcome::current)
    }

    async fn verify<T: Send + 'static, R: Send + 'static>(
        &self,
        frontiers: Frontiers,
        scan: impl FnOnce(&TrimSnapshot, &Frontiers, &ScanCheck<'_>) -> Result<Option<T>, LogError>
        + Send
        + 'static,
        finish: impl FnOnce(
            &mut PartitionWriter,
            Option<T>,
            &ScanCheck<'_>,
        ) -> Result<Option<R>, LogError>
        + Send
        + 'static,
    ) -> Result<ScanOutcome<R>, LogError> {
        self.verify_with_authority(frontiers, scan, std::future::ready(Ok(Some(()))), finish)
            .await
    }

    async fn verify_with_authority<T: Send + 'static, R: Send + 'static, A: Send + 'static>(
        &self,
        frontiers: Frontiers,
        scan: impl FnOnce(&TrimSnapshot, &Frontiers, &ScanCheck<'_>) -> Result<Option<T>, LogError>
        + Send
        + 'static,
        authorize: impl Future<Output = Result<Option<A>, LogError>> + Send,
        finish: impl FnOnce(
            &mut PartitionWriter,
            Option<T>,
            &ScanCheck<'_>,
        ) -> Result<Option<R>, LogError>
        + Send
        + 'static,
    ) -> Result<ScanOutcome<R>, LogError> {
        if frontiers.len() > MAX_BASE_PARTITIONS {
            return Err(LogError::Io(
                "too many shared journal trim frontiers".into(),
            ));
        }
        let result = tokio::select! {
            biased;
            () = admission::wait_for_shutdown(self.shutdown.clone()) => return Ok(ScanOutcome::Changed),
            result = self.scan(frontiers, scan) => result?,
        };
        let Some((snapshot, scanned, permit)) = result else {
            return Ok(ScanOutcome::NoSealedSegment);
        };
        let authority = if matches!(scanned, Ok(Some(_))) {
            let Some(authority) = authorize.await? else {
                return Ok(ScanOutcome::Changed);
            };
            Some(authority)
        } else {
            None
        };

        let queue_budget = self.queue_budget.filter(|_| authority.is_some());
        self.finish_on_writer(queue_budget, move |writer, check| {
            let _authority = authority;
            let outcome = if writer
                .journal
                .trim_snapshot_is_current(&snapshot, &scanned)?
            {
                finish(writer, scanned?, check).map(ScanOutcome::Current)
            } else {
                Ok(ScanOutcome::Changed)
            };
            drop(permit);
            outcome
        })
        .await
    }

    async fn finish_on_writer<R: Send + 'static>(
        &self,
        queue_budget: Option<Duration>,
        finish: impl FnOnce(&mut PartitionWriter, &ScanCheck<'_>) -> Result<ScanOutcome<R>, LogError>
        + Send
        + 'static,
    ) -> Result<ScanOutcome<R>, LogError> {
        let revocation = Revocation::new(self.shutdown.clone(), queue_budget);
        let admission = TrimAdmission::new(finish);
        let pending = admission.writer_claim(revocation.clone());
        let mut result = std::pin::pin!(self.run_on_writer(move |writer, check| {
            let Some(finish) = pending() else {
                return Ok(ScanOutcome::Changed);
            };
            finish(writer, check)
        }));
        tokio::select! {
            biased;
            () = revocation.wait() => {
                if admission.revoke() {
                    return Ok(ScanOutcome::Changed);
                }
                // The writer claimed the operation. Wait for its actual disposition.
                result.await
            }
            result = &mut result => result,
        }
    }

    async fn scan<T: Send + 'static>(
        &self,
        frontiers: Frontiers,
        scan: impl FnOnce(&TrimSnapshot, &Frontiers, &ScanCheck<'_>) -> Result<Option<T>, LogError>
        + Send
        + 'static,
    ) -> Result<Option<ScannedTrim<T>>, LogError> {
        let permit = self.acquire_permit().await?;
        let limit = self.max_retained_segments;
        let live = self.live;
        let Some((snapshot, permit)) = self
            .run_on_writer(move |writer, _| {
                Ok(writer.journal.trim_snapshot(limit)?.map(|mut snapshot| {
                    snapshot.allow_appends = live;
                    (snapshot, permit)
                }))
            })
            .await?
        else {
            return Ok(None);
        };

        // Keep the permit with the blocking job even if its caller goes away.
        let (complete, scanned) = oneshot::channel();
        thread::Builder::new()
            .name("strata-node-journal-trim".into())
            .spawn(move || {
                let check = || check_cancelled(complete.is_closed());
                let scanned = scan(&snapshot, &frontiers, &check);
                let _ = complete.send((snapshot, scanned, permit));
            })
            .map_err(|error| {
                LogError::Io(format!("spawn shared journal trim verification: {error}"))
            })?;
        let result = scanned.await.map_err(|_| {
            LogError::Io("shared journal trim verification exited before replying".into())
        })?;
        Ok(Some(result))
    }

    async fn acquire_permit(&self) -> Result<tokio::sync::OwnedSemaphorePermit, LogError> {
        let permit = Arc::clone(&self.runtime.trim_permit);
        if self.live {
            permit.acquire_owned().await.map_err(|_| writer_stopped())
        } else {
            permit
                .try_acquire_owned()
                .map_err(|_| LogError::Io("shared journal maintenance is already running".into()))
        }
    }

    async fn run_on_writer<T: Send + 'static>(
        &self,
        run: impl FnOnce(&mut PartitionWriter, &ScanCheck<'_>) -> Result<T, LogError> + Send + 'static,
    ) -> Result<T, LogError> {
        let (reply, result) = oneshot::channel();
        let (acknowledge, acknowledged) = oneshot::channel();
        self.runtime.queue.submit(WriteRequest {
            op: Command::Trim(Box::new(move |writer| {
                let check = || check_cancelled(reply.is_closed());
                let value = check()
                    .and_then(|()| writer.check_trim_health())
                    .and_then(|()| {
                        run(writer, &check).inspect_err(|error| {
                            if matches!(error, LogError::Corrupt(_)) {
                                writer.fault(error);
                            } else {
                                writer.publish_journal_fault(error);
                            }
                        })
                    });
                let _ = reply.send(value);
            })),
            approx_bytes: usize::MAX,
            reply: acknowledge,
        })?;
        acknowledged.await.map_err(|_| writer_stopped())??;
        result.await.map_err(|_| writer_stopped())?
    }
}

pub(super) type TrimCommand = Box<dyn FnOnce(&mut PartitionWriter) + Send>;

fn check_cancelled(cancelled: bool) -> Result<(), LogError> {
    if cancelled {
        return Err(LogError::Io("shared journal trim was cancelled".into()));
    }
    Ok(())
}

fn writer_stopped() -> LogError {
    LogError::Io("node journal writer stopped before replying to maintenance".into())
}
