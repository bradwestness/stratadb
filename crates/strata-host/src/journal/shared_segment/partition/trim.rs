//! Oldest-first maintenance ordered with the live journal writer.

mod guard;
#[cfg(all(test, target_os = "linux"))]
mod tests;

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::thread;

use strata_substrate::{LogError, LogPoint, LogPosition};
use tokio::sync::oneshot;

use crate::journal::queue::WriteRequest;

use super::super::bases::MAX_BASE_PARTITIONS;
use super::super::node::{PreparedTrim, TrimSnapshot};
use super::super::{JournalBases, JournalTrimPlan};
use super::Runtime;
use super::state::poisoned;
use super::writer::{Command, PartitionWriter};
pub use guard::JournalTrimGuard;

type Frontiers = BTreeMap<u64, LogPoint>;
type ScanCheck<'a> = dyn Fn() -> Result<(), LogError> + 'a;

const DEFAULT_MAX_RETAINED_SEGMENTS: usize = 1024;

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

/// Plans and commits oldest-first trim through the running node journal writer.
#[derive(Clone)]
pub struct JournalTrimmer {
    runtime: Arc<Runtime>,
    max_retained_segments: usize,
}

impl JournalTrimmer {
    pub(super) const fn new(runtime: Arc<Runtime>) -> Self {
        Self {
            runtime,
            max_retained_segments: DEFAULT_MAX_RETAINED_SEGMENTS,
        }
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
        self.reclaim_ordered(frontiers, plan, None).await
    }

    async fn reclaim_ordered(
        &self,
        frontiers: Frontiers,
        plan: JournalTrimPlan,
        guard: Option<JournalTrimGuard>,
    ) -> Result<Option<NonZeroU64>, LogError> {
        self.verify(
            frontiers,
            move |snapshot, frontiers, check| snapshot.prepare_cut(frontiers, Some(&plan), check),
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
        if frontiers.len() > MAX_BASE_PARTITIONS {
            return Err(LogError::Io(
                "too many shared journal trim frontiers".into(),
            ));
        }
        let permit = Arc::clone(&self.runtime.trim_permit)
            .try_acquire_owned()
            .map_err(|_| LogError::Io("shared journal maintenance is already running".into()))?;
        let max_retained_segments = self.max_retained_segments;
        let Some((snapshot, permit)) = self
            .run_on_writer(move |writer, _| {
                Ok(writer
                    .journal
                    .trim_snapshot(max_retained_segments)?
                    .map(|snapshot| (snapshot, permit)))
            })
            .await?
        else {
            return Ok(ScanOutcome::NoSealedSegment);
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
        let (snapshot, scanned, permit) = scanned.await.map_err(|_| {
            LogError::Io("shared journal trim verification exited before replying".into())
        })?;

        self.run_on_writer(move |writer, check| {
            let outcome = if writer.journal.trim_snapshot_is_current(&snapshot)? {
                finish(writer, scanned?, check).map(ScanOutcome::Current)
            } else {
                Ok(ScanOutcome::Changed)
            };
            drop(permit);
            outcome
        })
        .await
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

impl PartitionWriter {
    fn finish_sealed_fold_target(
        &mut self,
        slot: u64,
        target: Option<SealedFoldTarget>,
        check: &ScanCheck<'_>,
    ) -> Result<Option<SealedFoldTarget>, LogError> {
        if let Some(SealedFoldTarget::Ready(point)) = target {
            self.journal.verify_trim_segments(check)?;
            let published = self.published.read().map_err(|_| poisoned())?;
            let state = published.partition(slot)?;
            if point.position <= state.base.position
                || state.point_at(point.position) != Some(point)
            {
                return Ok(None);
            }
        }
        Ok(target)
    }

    fn finish_fold_targets(
        &mut self,
        bases: Option<JournalBases>,
        check: &ScanCheck<'_>,
    ) -> Result<Option<JournalBases>, LogError> {
        if bases.is_some() {
            self.journal.verify_trim_segments(check)?;
        }
        Ok(bases)
    }

    fn check_trim_health(&self) -> Result<(), LogError> {
        self.published
            .read()
            .map_err(|_| poisoned())?
            .check_healthy()
    }

    fn reclaim_trim(
        &mut self,
        prepared: Option<PreparedTrim>,
        guard: Option<&JournalTrimGuard>,
        check: &ScanCheck<'_>,
    ) -> Result<Option<NonZeroU64>, LogError> {
        self.validate_attached_promises(check)?;
        let Some(prepared) = prepared else {
            return Ok(None);
        };
        if let Some(guard) = guard
            && !self.confirms_trim_guard(guard, &prepared)?
        {
            return Ok(None);
        }
        self.mark_replay_changes(prepared.uses_cut.iter().copied())?;
        let result = self
            .journal
            .commit_live_cut(&prepared, check)
            .and_then(|sequence| {
                self.publish_cut(prepared.plan.bases(), &prepared.uses_cut)?;
                Ok(Some(sequence))
            });
        if let Err(error) = &result {
            if matches!(error, LogError::Corrupt(_)) {
                self.fault(error);
            } else {
                self.publish_journal_fault(error);
            }
        }
        self.mark_replay_changes(std::iter::empty())?;
        result
    }

    fn validate_attached_promises(&self, check: &ScanCheck<'_>) -> Result<(), LogError> {
        check()?;
        let published = self.published.read().map_err(|_| poisoned())?;
        if published.partitions.len() > MAX_BASE_PARTITIONS {
            return Err(LogError::Io(
                "shared journal trim attached-partition budget exceeded".into(),
            ));
        }
        for (&slot, partition) in &published.partitions {
            check()?;
            if self.journal.load_replica_meta(slot)? != partition.state.meta {
                return Err(LogError::Corrupt(format!(
                    "durable replica promise disagrees with attached partition {slot}"
                )));
            }
        }
        Ok(())
    }

    fn publish_cut(&self, bases: &JournalBases, uses_cut: &[u64]) -> Result<(), LogError> {
        // Drop reclaimed payloads after releasing the lock shared with readers.
        let mut retired = Vec::new();
        let mut published = self.published.write().map_err(|_| poisoned())?;
        for (&slot, journal_base) in bases.partitions() {
            if uses_cut.binary_search(&slot).is_err() {
                continue;
            }
            let Some(partition) = published.partitions.get_mut(&slot) else {
                continue;
            };
            let state = &mut partition.state;
            let base = journal_base.point;
            if state.point_at(base.position) != Some(base) {
                let reason = format!("confirmed trim does not match live partition {slot}");
                published.fault = Some(reason.clone());
                return Err(LogError::Corrupt(reason));
            }
            if state.base != base {
                let retained = base
                    .position
                    .0
                    .checked_add(1)
                    .map_or_else(BTreeMap::new, |next| {
                        state.entries.split_off(&LogPosition(next))
                    });
                retired.push(std::mem::replace(&mut state.entries, retained));
            }
            state.base = base;
            state.replay_context = bases.replay_context(slot).cloned();
        }
        Ok(())
    }
}

fn check_cancelled(cancelled: bool) -> Result<(), LogError> {
    if cancelled {
        return Err(LogError::Io("shared journal trim was cancelled".into()));
    }
    Ok(())
}

fn writer_stopped() -> LogError {
    LogError::Io("node journal writer stopped before replying to maintenance".into())
}
