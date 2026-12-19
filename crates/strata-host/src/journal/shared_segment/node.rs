//! Node-wide ownership and sequencing for the shared journal.

mod layout;
mod reclaim;
mod trim_scan;

use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File, Metadata};
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::{Arc, Weak};

use bytes::Bytes;
use strata_substrate::{LogError, LogPoint, ReplicaMeta};

use super::active::PrepareError;
use super::bases::{
    BaseStore, Coverage, CoveredBases, JournalBase, JournalBases, SaveBasesError,
    confirm_trim_marker,
};
use super::directory::{LockedDirectory, same_file_version};
use super::identity::{PartitionIdentity, has_partition_binding, has_published_bindings};
use super::promises::{PromiseDirectory, PromiseStore};
use super::provision::Ancestry;
use super::rotation::seal_locked;
use super::{ActiveSegment, SealedSegment, SegmentRecord, segment_io, segment_path};
use crate::journal::segment_io::sync_dir;

use layout::{recover_layout, successor};
pub(super) use reclaim::PreparedTrim;
use reclaim::remove_retired_segment;
pub(super) use trim_scan::TrimSnapshot;

/// Owns the shared journal directory and orders durable batches across partitions.
///
/// The caller serializes use through this handle. The journal directory lock
/// stays held across append, rotation, and successor creation.
pub struct NodeJournal {
    journal: Arc<LockedDirectory>,
    sealed: VecDeque<SealedVersion>,
    active: Option<CurrentSegment>,
    bases: BaseStore,
    promises: PromiseStore,
    promise_revision: u64,
    max_record_bytes: u64,
}

/// A verified cut and its caller-provided replay metadata, tied to the open journal.
pub struct JournalTrimPlan {
    journal: Weak<LockedDirectory>,
    segment: Metadata,
    bases: JournalBases,
}

impl JournalTrimPlan {
    /// Returns the planned replay points and any context carried from an older cut.
    #[must_use]
    pub const fn bases(&self) -> &JournalBases {
        &self.bases
    }

    /// Associates 1 to 256 verified opaque bytes with the exact nonzero partition point.
    /// Reclamation requires preserving context already carried from an older cut.
    pub fn set_replay_context(
        &mut self,
        partition: u64,
        point: LogPoint,
        context: &[u8],
    ) -> Result<(), LogError> {
        self.bases.set_replay_context(partition, point, context)
    }
}

struct CurrentSegment {
    sequence: NonZeroU64,
    segment: ActiveSegment,
}

#[derive(Clone)]
struct SealedVersion {
    sequence: NonZeroU64,
    version: Metadata,
}

impl SealedVersion {
    fn open(&self, directory: &Path) -> Result<SealedSegment, LogError> {
        let segment = SealedSegment::open(directory, self.sequence)?;
        let opened = segment.file.metadata().map_err(|err| segment_io(&err))?;
        self.verify(&opened)?;
        Ok(segment)
    }

    fn verify_path(&self, directory: &Path) -> Result<(), LogError> {
        let current = fs::symlink_metadata(segment_path(directory, self.sequence))
            .map_err(|err| segment_io(&err))?;
        self.verify(&current)
    }

    fn verify(&self, current: &Metadata) -> Result<(), LogError> {
        if !same_file_version(&self.version, current) {
            return Err(LogError::Corrupt(format!(
                "sealed segment changed since confirmation: sequence {}",
                self.sequence
            )));
        }
        Ok(())
    }
}

impl NodeJournal {
    /// Reopens the current journal or creates its first segment.
    ///
    /// Requires a durably provisioned directory and the same filesystem
    /// guarantees as [the active writer](super::ActiveSegment::open).
    /// Existing sealed sequences must be consecutive within the retained range.
    /// An interrupted rotation with a published sealed copy is completed before
    /// creating the successor, even if the active byte limit has since decreased.
    pub fn open(dir: impl AsRef<Path>, max_record_bytes: u64) -> Result<Self, LogError> {
        let journal = Arc::new(LockedDirectory::open(dir.as_ref())?);
        Self::open_locked(journal, max_record_bytes)
    }

    pub(super) fn open_bound(
        journal: LockedDirectory,
        ancestry: &Ancestry,
        max_record_bytes: u64,
        partition_id: u64,
        name: &str,
    ) -> Result<Self, LogError> {
        let journal = Arc::new(journal);
        let identity = PartitionIdentity::new(partition_id, name)?;
        let has_identity = identity.confirm(&journal)?;
        let mut node = Self::open_locked(Arc::clone(&journal), max_record_bytes)?;
        if !has_identity {
            node.require_unbound_empty(partition_id)?;
            identity.publish(&journal, ancestry)?;
        }
        Ok(node)
    }

    fn open_locked(journal: Arc<LockedDirectory>, max_record_bytes: u64) -> Result<Self, LogError> {
        let bound = has_published_bindings(&journal)?;
        let mut bases = BaseStore::open(&journal)?;
        let covered = bases.load(&journal)?;
        let cut = covered.and_then(CoveredBases::trim_boundary);
        let existing_promises = open_required_promises(&journal, bound, covered)?;
        let (sealed, sequence) = recover_layout(&journal, bound, &mut bases)?;
        let promises = match existing_promises {
            Some(promises) => promises,
            None => PromiseStore::open(&journal, PromiseDirectory::CreateIfMissing)?,
        };
        let segment = ActiveSegment::open_locked(
            Arc::clone(&journal),
            &mut bases,
            sequence,
            max_record_bytes,
        )?;
        let node = Self {
            journal,
            sealed,
            active: Some(CurrentSegment { sequence, segment }),
            bases,
            promises,
            promise_revision: 0,
            max_record_bytes,
        };
        if let Some(cut) = cut {
            confirm_trim_marker(&node.journal)?;
            remove_retired_segment(&node.journal, cut)?;
        }
        Ok(node)
    }

    fn require_unbound_empty(&mut self, partition_id: u64) -> Result<(), LogError> {
        let mut has_records = false;
        self.visit_partition(partition_id, |_| {
            has_records = true;
            Ok(())
        })?;
        if has_records
            || self.load_replica_meta(partition_id)?.is_some()
            || self.load_replay_base(partition_id)?.is_some()
        {
            return Err(LogError::Corrupt(format!(
                "shared journal partition {partition_id} has state without a name binding"
            )));
        }
        Ok(())
    }

    /// Appends one batch in physical order, rotating first if the active segment is full.
    ///
    /// The entire batch must fit in an empty segment. Invalid and oversized batches
    /// leave the journal unchanged. Reopen after an uncertain write or rotation.
    pub fn append(&mut self, records: &[SegmentRecord]) -> Result<(), LogError> {
        let current = self.current()?;
        let batch = match current.segment.prepare(records) {
            Ok(batch) => batch,
            Err(PrepareError::Capacity(_)) if !current.segment.record_bytes().is_empty() => {
                let batch = ActiveSegment::prepare_empty(records, self.max_record_bytes)?;
                self.rotate()?;
                batch
            }
            Err(error) => return Err(error.into()),
        };
        self.active
            .as_mut()
            .ok_or_else(reopen_required)?
            .segment
            .write_prepared(&batch, File::sync_data)
    }

    /// Visits a partition's records in journal order from sealed runs and the active segment.
    ///
    /// Publish replayed state only after the visit succeeds.
    pub fn visit_partition(
        &mut self,
        partition_id: u64,
        visit: impl FnMut(SegmentRecord) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        self.scan_partition(partition_id, visit)
    }

    pub(super) fn verify_orphaned_history(&mut self, partition_id: u64) -> Result<(), LogError> {
        // The first promise follows a synced reset. This scan checks physical
        // integrity of the discarded records without replaying them into state.
        self.scan_partition(partition_id, |_| Ok(()))
    }

    fn scan_partition(
        &mut self,
        partition_id: u64,
        mut visit: impl FnMut(SegmentRecord) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        self.current()?.segment.check_writable()?;
        self.journal.verify_path()?;
        self.scan_sealed_partition(partition_id, &mut visit)?;
        let current = self.active.as_mut().ok_or_else(reopen_required)?;
        current.segment.confirmed_version()?;
        current.segment.visit_records(|record| {
            if record.partition_id() == partition_id {
                visit(record)?;
            }
            Ok(())
        })?;
        current.segment.confirmed_version()?;
        self.journal.verify_path()
    }

    fn scan_sealed_partition(
        &mut self,
        partition_id: u64,
        mut visit: impl FnMut(SegmentRecord) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        let directory = self.journal.path();
        for sealed in &self.sealed {
            let mut segment = confirm_sealed_scan(&mut self.active, sealed.open(directory))?;
            // Extent or replay errors can be local to this partition. A
            // changed sealed file or an invalid shared index affects the node.
            let scanned = segment.visit_partition(partition_id, &mut visit);
            if !matches!(scanned, Err(LogError::Io(_))) {
                confirm_sealed_scan(&mut self.active, sealed.verify_path(directory))?;
            }
            scanned?;
        }
        Ok(())
    }

    /// Loads this partition's durable promise and witness point.
    ///
    /// A missing promise returns `None` even when journal records exist for the partition.
    pub fn load_replica_meta(&self, partition_id: u64) -> Result<Option<ReplicaMeta>, LogError> {
        self.current()?.segment.check_writable()?;
        self.promises.load(&self.journal, partition_id)
    }

    pub(super) fn has_partition_binding(&self, partition_id: u64) -> Result<bool, LogError> {
        has_partition_binding(&self.journal, partition_id)
    }

    /// Returns the durable base table prepared for a sealed prefix.
    pub fn load_bases(&self) -> Result<Option<&JournalBases>, LogError> {
        self.check_writable()?;
        Ok(self.bases.load(&self.journal)?.map(|bases| &bases.table))
    }

    /// Returns the authoritative replay base installed when reclaiming sealed segments.
    pub fn load_replay_base(&self, partition_id: u64) -> Result<Option<JournalBase>, LogError> {
        Ok(self.load_trimmed_base(partition_id)?.map(|(base, _)| base))
    }

    /// Loads opaque replay state with the exact base in the committed trim table.
    /// Partition replay must disregard this state after any surviving reset.
    pub fn load_trimmed_replay_context(
        &self,
        partition_id: u64,
    ) -> Result<Option<(JournalBase, &Bytes)>, LogError> {
        Ok(self
            .load_trimmed_base(partition_id)?
            .and_then(|(base, context)| Some((base, context?))))
    }

    pub(super) fn load_trimmed_base(
        &self,
        partition_id: u64,
    ) -> Result<Option<(JournalBase, Option<&Bytes>)>, LogError> {
        self.check_writable()?;
        Ok(self.trimmed_bases()?.and_then(|table| {
            let base = *table.partitions().get(&partition_id)?;
            Some((base, table.replay_context(partition_id)))
        }))
    }

    fn trimmed_bases(&self) -> Result<Option<&JournalBases>, LogError> {
        Ok(self
            .bases
            .load(&self.journal)?
            .filter(|bases| bases.trim_boundary().is_some())
            .map(|bases| &bases.table))
    }

    /// Plans the replay bases for the oldest sealed segment.
    ///
    /// The caller supplies an authoritative point per partition below which
    /// records are archived, folded, and beyond the idempotency window. Every
    /// partition in the segment needs such a point and a durable promise.
    /// A blocked oldest segment returns `None`, including when replay depends
    /// on a reset in the surviving suffix. Exhausting the bounded replay
    /// workspace returns [`LogError::Io`]. Confirmed corruption takes priority
    /// over workspace exhaustion. Reclamation also requires checking that the
    /// surviving suffix can replay from the proposed bases.
    pub fn plan_oldest_trim(
        &self,
        frontiers: &BTreeMap<u64, LogPoint>,
    ) -> Result<Option<JournalBases>, LogError> {
        Ok(self
            .plan_oldest_trim_with_context(frontiers)?
            .map(|plan| plan.bases))
    }

    /// Plans a cut for caller-verified replay context, using the same retention checks
    /// as [`Self::plan_oldest_trim`]. The result is valid only for this open journal.
    pub fn plan_oldest_trim_with_context(
        &self,
        frontiers: &BTreeMap<u64, LogPoint>,
    ) -> Result<Option<JournalTrimPlan>, LogError> {
        let Some(snapshot) = self.trim_snapshot(usize::MAX)? else {
            return Ok(None);
        };
        snapshot.plan(frontiers, &|| Ok(()))
    }

    /// Atomically records the partition bases for a sealed prefix.
    ///
    /// The caller supplies the exact replay bases for a boundary contained in
    /// this journal's sealed segments. The journal records the first sealed
    /// sequence and rejects unsealed boundaries with [`SaveBasesError::UnsealedBoundary`].
    /// Each new table advances the boundary.
    /// Resubmitting the identical table is idempotent. A failed publication
    /// requires reopen before using the journal again.
    pub fn save_bases(&mut self, table: JournalBases) -> Result<(), SaveBasesError> {
        self.check_writable()?;
        let sequence = table.sealed_through();
        let first_sealed = self
            .sealed
            .front()
            .filter(|_| {
                self.sealed
                    .binary_search_by_key(&sequence, |sealed| sealed.sequence)
                    .is_ok()
            })
            .map(|sealed| sealed.sequence)
            .ok_or(SaveBasesError::UnsealedBoundary { sequence })?;
        self.bases.save(
            &self.journal,
            CoveredBases {
                table,
                coverage: Coverage::Prepared { first_sealed },
            },
        )?;
        Ok(())
    }

    /// Monotonically advances the durable promise and witness point for a partition.
    ///
    /// If publication is uncertain, reopen the journal before serving other operations.
    pub fn save_replica_meta(
        &mut self,
        partition_id: u64,
        metadata: &ReplicaMeta,
    ) -> Result<(), LogError> {
        self.current()?.segment.check_writable()?;
        self.promises.save(&self.journal, partition_id, metadata)?;
        self.promise_revision = self.promise_revision.wrapping_add(1);
        Ok(())
    }

    fn current(&self) -> Result<&CurrentSegment, LogError> {
        self.promises.check_healthy()?;
        self.bases.check_healthy()?;
        self.active.as_ref().ok_or_else(reopen_required)
    }

    pub(super) fn check_writable(&self) -> Result<(), LogError> {
        self.current()?.segment.check_writable()
    }

    pub(super) fn fault(&mut self) {
        self.active = None;
    }

    fn rotate(&mut self) -> Result<(), LogError> {
        let sequence = self.current()?.sequence;
        let next = successor(sequence)?;
        // Keep the directory lock but make all operations fail closed if any
        // later step is uncertain. Reopen reconciles the on-disk sequence.
        let current = self.active.take().ok_or_else(reopen_required)?;
        let version = seal_locked(
            &self.journal,
            &mut self.bases,
            sequence,
            self.max_record_bytes,
            Some(current.segment.confirmed_version()?),
            sync_dir,
        )?;
        drop(current);
        let segment = ActiveSegment::open_locked(
            Arc::clone(&self.journal),
            &mut self.bases,
            next,
            self.max_record_bytes,
        )?;
        self.sealed.push_back(SealedVersion { sequence, version });
        self.active = Some(CurrentSegment {
            sequence: next,
            segment,
        });
        Ok(())
    }
}

fn confirm_sealed_scan<T>(
    active: &mut Option<CurrentSegment>,
    result: Result<T, LogError>,
) -> Result<T, LogError> {
    if matches!(result, Err(LogError::Corrupt(_))) {
        *active = None;
    }
    result
}

fn open_required_promises(
    journal: &LockedDirectory,
    bound: bool,
    covered: Option<&CoveredBases>,
) -> Result<Option<PromiseStore>, LogError> {
    let trimmed = covered.filter(|covered| covered.trim_boundary().is_some());
    if !bound && trimmed.is_none() {
        return Ok(None);
    }
    let promises = PromiseStore::open(journal, PromiseDirectory::RequireExisting)?;
    if let Some(covered) = trimmed {
        validate_trim_promises(journal, &promises, &covered.table, &|| Ok(()))?;
    }
    Ok(Some(promises))
}

fn validate_trim_promises(
    journal: &LockedDirectory,
    promises: &PromiseStore,
    table: &JournalBases,
    check: &dyn Fn() -> Result<(), LogError>,
) -> Result<(), LogError> {
    for (&partition_id, base) in table.partitions() {
        check()?;
        if promises
            .load(journal, partition_id)?
            .is_none_or(|promise| promise.promised_epoch < base.point.epoch)
        {
            return Err(LogError::Corrupt(format!(
                "missing or older replica promise for trimmed partition {partition_id}"
            )));
        }
    }
    Ok(())
}

fn reopen_required() -> LogError {
    LogError::Io("reopen node journal after an uncertain rotation or trim".into())
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
