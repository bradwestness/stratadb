//! Bounded discovery, protection checks, and fencing for sealed takeover.

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::{Clock, Epoch, LogPoint, LogPosition, ObjectStore};
use thiserror::Error;

use crate::coord::storm_guard::is_coord_outage;
use crate::coord::{LivenessTracker, RetentionClass, StormGuard};
use crate::repl::{MAX_PLANNED_RESTORE_SLOTS, PLANNED_RESTORE_PASSES, ReplayBudgetExceeded};

use super::{
    ArchiveFenceCursor, ArchiveIncarnation, FenceError, FenceRetention, FenceStep,
    ReplayDiscoveryError, ReplayDiscoveryStep, ReplayStreamDiscovery, ReplayUploadRequirement,
    SealedPlanError, SealedRecoveryPlan, TakeoverSnapshot,
};

mod reclaimed_budget;
pub(crate) use reclaimed_budget::{
    read_claim_suffix, verify_quorum_trim_replay_budget, verify_trim_replay_budget,
};

/// Progress toward a recovery plan for the pinned head.
#[derive(Debug)]
pub enum ArchiveTakeoverStep {
    /// One bounded discovery or stream selection step completed.
    Continue,
    /// One slot checked in an uploader stream, including any retry or durable seal.
    Fence {
        upload_epoch: Epoch,
        step: FenceStep,
    },
    /// All selected streams are sealed and can be bound to the replay plan.
    Complete,
}

/// The preparation stopped before producing an authoritative replay plan.
#[derive(Debug, Error)]
pub enum TakeoverPreparationError {
    #[error("active epoch leaves no room for a successor fence epoch")]
    EpochOverflow,
    #[error("no retention class is known for historical upload epoch {0:?}")]
    UnknownRetentionClass(Epoch),
    #[error("catalogs report multiple retention classes for historical upload epoch {0:?}")]
    AmbiguousRetentionClass(Epoch),
    #[error("protection proof belongs to a different store than the takeover snapshot")]
    ProtectionStoreMismatch,
    #[error("archive replay requires retiring the staged successor boot {0:?}")]
    StagedSuccessorStream(ArchiveIncarnation),
    #[error("archive takeover preparation has not finished")]
    Incomplete,
    #[error(transparent)]
    Discovery(#[from] ReplayDiscoveryError),
    #[error(transparent)]
    Fence(#[from] FenceError),
    #[error(transparent)]
    Plan(#[from] SealedPlanError),
    #[error(transparent)]
    ReplayBudget(#[from] ReplayBudgetExceeded),
}

impl TakeoverPreparationError {
    pub(crate) const fn is_store_outage(&self) -> bool {
        match self {
            Self::Discovery(err) => err.is_store_outage(),
            Self::Plan(SealedPlanError::Coordination(err)) => is_coord_outage(err),
            Self::Plan(SealedPlanError::Replay(err)) => err.is_store_outage(),
            _ => false,
        }
    }
}

/// Discovers, selects, and seals the physical streams for a pinned takeover.
///
/// The caller supplies continuous retention proof for each selected stream and
/// keeps the liveness tracker and storm guard for this store across steps. The
/// local replica anchor is checked by takeover before publishing a claim.
pub struct ArchiveTakeoverPreparation<'a, S> {
    snapshot: &'a TakeoverSnapshot<'a, S>,
    anchor: LogPoint,
    discovery: Option<ReplayStreamDiscovery<'a, S>>,
    classes: RetentionSelection,
    fences: RequiredFences<'a, S>,
    target_epoch: Epoch,
    created_at_ms: u64,
    phase: PreparationPhase,
    staged_successor: Option<ArchiveIncarnation>,
    reclaimed_budget: Option<reclaimed_budget::ReclaimedBudget>,
}

enum PreparationPhase {
    Discover,
    Select { range: usize, class: usize },
    Fence(usize),
    Complete,
}

impl<'a, S: ObjectStore> ArchiveTakeoverPreparation<'a, S> {
    /// Pins preparation to a head and an anchor. Explicit classes for an older
    /// activation take precedence over advisory catalogs. Each explicit set must
    /// be nonempty. The final activation uses the authoritative head's class.
    /// After shared A5 cutover, a historical range without a class hint may
    /// be supplied by recovered copies in later sealed streams.
    /// The first step verifies the pinned head and initializes discovery.
    pub fn new(
        snapshot: &'a TakeoverSnapshot<'a, S>,
        anchor: LogPoint,
        historical_classes: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
        created_at_ms: u64,
    ) -> Result<Self, TakeoverPreparationError> {
        Self::with_reserved_reads(snapshot, anchor, historical_classes, created_at_ms, 0)
    }

    pub(crate) fn with_reserved_reads(
        snapshot: &'a TakeoverSnapshot<'a, S>,
        anchor: LogPoint,
        historical_classes: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
        created_at_ms: u64,
        canonical_reads: u64,
    ) -> Result<Self, TakeoverPreparationError> {
        let target_epoch = snapshot
            .head()
            .epoch
            .0
            .checked_add(1)
            .map(Epoch)
            .ok_or(TakeoverPreparationError::EpochOverflow)?;
        Ok(Self {
            snapshot,
            anchor,
            discovery: None,
            classes: RetentionSelection {
                explicit: historical_classes,
                hints: BTreeMap::new(),
                selected: BTreeMap::new(),
            },
            fences: RequiredFences {
                replay_reads: slot_budget(0, canonical_reads)?,
                ..RequiredFences::default()
            },
            target_epoch,
            created_at_ms,
            phase: PreparationPhase::Discover,
            staged_successor: None,
            reclaimed_budget: None,
        })
    }

    pub(crate) fn reserve_reclaimed_overlap(&mut self, cut: LogPosition, scan_reads: u64) {
        self.reclaimed_budget = Some(reclaimed_budget::ReclaimedBudget { cut, scan_reads });
    }

    pub(crate) fn preserve_staged_successor(&mut self, successor: ArchiveIncarnation) {
        self.staged_successor = Some(successor);
    }

    /// Performs a bounded discovery, selection, or fence step. Selection
    /// verifies protection for every stream before any fence can be written.
    /// The proof must cover the selected generation, namespace, class, and
    /// incarnation since the stream's creation and through subsequent replay.
    pub async fn next<C: Clock>(
        &mut self,
        tracker: &mut LivenessTracker,
        storm_guard: &mut StormGuard,
        clock: &C,
        protection: impl FnOnce(&ArchiveIncarnation, RetentionClass) -> FenceRetention<'a, S>,
    ) -> Result<ArchiveTakeoverStep, TakeoverPreparationError> {
        self.next_with_admission(tracker, storm_guard, clock, protection, &async || Ok(()))
            .await
    }

    pub(crate) async fn next_with_admission<C: Clock>(
        &mut self,
        tracker: &mut LivenessTracker,
        storm_guard: &mut StormGuard,
        clock: &C,
        protection: impl FnOnce(&ArchiveIncarnation, RetentionClass) -> FenceRetention<'a, S>,
        check_authority: &impl AsyncFn() -> Result<(), FenceError>,
    ) -> Result<ArchiveTakeoverStep, TakeoverPreparationError> {
        match self.phase {
            PreparationPhase::Discover => self.discover(storm_guard, clock).await,
            PreparationPhase::Select { range, class } => self.select(range, class, protection),
            PreparationPhase::Fence(index) => {
                if let Some(budget) = self.reclaimed_budget {
                    return self
                        .prepare_reclaimed_streams(
                            budget,
                            tracker,
                            storm_guard,
                            clock,
                            check_authority,
                        )
                        .await;
                }
                self.fence(index, tracker, storm_guard, clock, check_authority)
                    .await
            }
            PreparationPhase::Complete => Ok(ArchiveTakeoverStep::Complete),
        }
    }

    /// Binds the completed seals to their activation ranges and checks the
    /// original head again. The resulting plan can drive the takeover claim.
    pub async fn plan(&self) -> Result<SealedRecoveryPlan<'_, S>, TakeoverPreparationError> {
        let plan = self.bind_completed_seals()?;
        self.snapshot
            .verify_current()
            .await
            .map_err(SealedPlanError::from)?;
        Ok(plan)
    }

    /// Assembles completed seals for claim preflight or reuses them after the
    /// claim. The takeover replay checks them against its pinned head.
    pub(crate) fn bind_completed_seals(
        &self,
    ) -> Result<SealedRecoveryPlan<'_, S>, TakeoverPreparationError> {
        if !matches!(self.phase, PreparationPhase::Complete) {
            return Err(TakeoverPreparationError::Incomplete);
        }
        let seals: Vec<_> = self
            .fences
            .streams
            .iter()
            .map(|stream| &stream.cursor)
            .collect();
        Ok(self
            .discovery
            .as_ref()
            .ok_or(TakeoverPreparationError::Incomplete)?
            .planner()
            .bind_verified_seals(&seals, |epoch| self.classes.selected.get(&epoch).cloned())?)
    }

    async fn discover<C: Clock>(
        &mut self,
        storm_guard: &mut StormGuard,
        clock: &C,
    ) -> Result<ArchiveTakeoverStep, TakeoverPreparationError> {
        let result = self.advance_discovery().await;
        if result
            .as_ref()
            .is_err_and(ReplayDiscoveryError::is_store_outage)
        {
            storm_guard.record_store_failure(clock.now());
        }
        let step = result?;
        if matches!(step, ReplayDiscoveryStep::Complete) {
            storm_guard.record_store_success(clock.now());
            self.phase = PreparationPhase::Select { range: 0, class: 0 };
        }
        self.classes.record_hint(step);
        Ok(ArchiveTakeoverStep::Continue)
    }

    async fn advance_discovery(&mut self) -> Result<ReplayDiscoveryStep, ReplayDiscoveryError> {
        if let Some(discovery) = &mut self.discovery {
            return discovery.next().await;
        }
        self.discovery = Some(ReplayStreamDiscovery::new(self.snapshot, self.anchor).await?);
        Ok(ReplayDiscoveryStep::Continue)
    }

    fn select(
        &mut self,
        range_index: usize,
        class_index: usize,
        protection: impl FnOnce(&ArchiveIncarnation, RetentionClass) -> FenceRetention<'a, S>,
    ) -> Result<ArchiveTakeoverStep, TakeoverPreparationError> {
        let requirements = self
            .discovery
            .as_ref()
            .and_then(ReplayStreamDiscovery::required_uploads)
            .ok_or(TakeoverPreparationError::Incomplete)?;
        let Some(requirement) = requirements.rev().nth(range_index) else {
            self.phase = PreparationPhase::Fence(0);
            return Ok(ArchiveTakeoverStep::Continue);
        };
        let head = self.snapshot.head();
        let next_range = PreparationPhase::Select {
            range: range_index + 1,
            class: 0,
        };
        let classes = self
            .classes
            .select(&requirement, head.shared_a5_since_epoch.is_some())?;
        if classes.is_empty() {
            self.classes.selected.insert(requirement.epoch, classes);
            self.phase = next_range;
            return Ok(ArchiveTakeoverStep::Continue);
        }
        // Retirement covers the entire boot, including streams in other classes.
        if self.staged_successor.as_ref() == Some(requirement.incarnation) {
            return Err(TakeoverPreparationError::StagedSuccessorStream(
                requirement.incarnation.clone(),
            ));
        }
        let mut classes = classes.into_iter();
        let class = classes
            .nth(class_index)
            .ok_or(TakeoverPreparationError::Incomplete)?;
        self.fences.add(&requirement, class, || {
            let proof = protection(requirement.incarnation, class);
            if let FenceRetention::Protected(store) = proof
                && !std::ptr::eq(store, self.snapshot.store())
            {
                return Err(TakeoverPreparationError::ProtectionStoreMismatch);
            }
            Ok(ArchiveFenceCursor::new(
                &head.partition_id,
                head.generation,
                class,
                requirement.incarnation.clone(),
                self.target_epoch,
                self.created_at_ms,
                &proof,
            )?)
        })?;
        self.classes
            .selected
            .entry(requirement.epoch)
            .or_default()
            .insert(class);
        self.phase = if classes.len() == 0 {
            next_range
        } else {
            PreparationPhase::Select {
                range: range_index,
                class: class_index + 1,
            }
        };
        Ok(ArchiveTakeoverStep::Continue)
    }

    async fn fence<C: Clock>(
        &mut self,
        index: usize,
        tracker: &mut LivenessTracker,
        storm_guard: &mut StormGuard,
        clock: &C,
        check_authority: &impl AsyncFn() -> Result<(), FenceError>,
    ) -> Result<ArchiveTakeoverStep, TakeoverPreparationError> {
        let Some(stream) = self.fences.streams.get_mut(index) else {
            self.phase = PreparationPhase::Complete;
            return Ok(ArchiveTakeoverStep::Complete);
        };
        let required = slot_budget(self.fences.replay_reads, stream.additional_replay_reads())?;
        let upload_epoch = stream.upload_epoch;
        let discovery = self
            .discovery
            .as_ref()
            .ok_or(TakeoverPreparationError::Incomplete)?;
        let step = stream
            .cursor
            .next_for_plan(
                discovery.planner(),
                upload_epoch,
                tracker,
                storm_guard,
                clock,
                check_authority,
            )
            .await?;
        if !matches!(step, FenceStep::Retry { .. }) {
            self.fences.replay_reads = required;
            stream.read_initial_slot = true;
        }
        if matches!(step, FenceStep::Sealed { .. }) {
            self.phase = PreparationPhase::Fence(index + 1);
        }
        Ok(ArchiveTakeoverStep::Fence { upload_epoch, step })
    }
}

struct RetentionSelection {
    explicit: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
    hints: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
    selected: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
}

impl RetentionSelection {
    fn record_hint(&mut self, step: ReplayDiscoveryStep) {
        if let ReplayDiscoveryStep::Hint(hint) = step {
            self.hints
                .entry(hint.upload_epoch)
                .or_default()
                .insert(hint.retention_class);
        }
    }

    fn select(
        &self,
        requirement: &ReplayUploadRequirement<'_>,
        allow_recovered_copies: bool,
    ) -> Result<BTreeSet<RetentionClass>, TakeoverPreparationError> {
        let epoch = requirement.epoch;
        if let Some(class) = requirement.retention_class {
            return Ok(BTreeSet::from([class]));
        }
        if let Some(classes) = self.explicit.get(&epoch) {
            return if classes.is_empty() {
                Err(TakeoverPreparationError::UnknownRetentionClass(epoch))
            } else {
                Ok(classes.clone())
            };
        }
        match self.hints.get(&epoch) {
            Some(classes) if classes.len() > 1 => {
                Err(TakeoverPreparationError::AmbiguousRetentionClass(epoch))
            }
            Some(classes) => Ok(classes.clone()),
            None if allow_recovered_copies => Ok(BTreeSet::new()),
            None => Err(TakeoverPreparationError::UnknownRetentionClass(epoch)),
        }
    }
}

struct RequiredFences<'a, S> {
    streams: Vec<RequiredFence<'a, S>>,
    indices: BTreeMap<(ArchiveIncarnation, RetentionClass), usize>,
    replay_reads: u64,
}

impl<S> Default for RequiredFences<'_, S> {
    fn default() -> Self {
        Self {
            streams: Vec::new(),
            indices: BTreeMap::new(),
            replay_reads: 0,
        }
    }
}

impl<'a, S> RequiredFences<'a, S> {
    fn add(
        &mut self,
        requirement: &ReplayUploadRequirement<'_>,
        class: RetentionClass,
        open: impl FnOnce() -> Result<ArchiveFenceCursor<'a, S>, TakeoverPreparationError>,
    ) -> Result<(), TakeoverPreparationError> {
        // Reserve the first slot of every logical range before any retirement.
        let required = slot_budget(self.replay_reads, PLANNED_RESTORE_PASSES)?;
        let key = (requirement.incarnation.clone(), class);
        if let Some(&index) = self.indices.get(&key) {
            let stream = &mut self.streams[index];
            stream.replay_reads_per_slot += PLANNED_RESTORE_PASSES;
        } else {
            let cursor = open()?;
            self.indices.insert(key, self.streams.len());
            self.streams.push(RequiredFence {
                cursor,
                upload_epoch: requirement.epoch,
                replay_reads_per_slot: PLANNED_RESTORE_PASSES,
                read_initial_slot: false,
            });
        }
        self.replay_reads = required;
        Ok(())
    }
}

struct RequiredFence<'a, S> {
    cursor: ArchiveFenceCursor<'a, S>,
    upload_epoch: Epoch,
    replay_reads_per_slot: u64,
    read_initial_slot: bool,
}

impl<S> RequiredFence<'_, S> {
    fn additional_replay_reads(&self) -> u64 {
        if self.read_initial_slot {
            self.replay_reads_per_slot
        } else {
            0
        }
    }
}

fn slot_budget(used: u64, next: u64) -> Result<u64, SealedPlanError> {
    let required = used.saturating_add(next);
    if required > MAX_PLANNED_RESTORE_SLOTS {
        return Err(SealedPlanError::SlotLimit {
            required,
            limit: MAX_PLANNED_RESTORE_SLOTS,
        });
    }
    Ok(required)
}
