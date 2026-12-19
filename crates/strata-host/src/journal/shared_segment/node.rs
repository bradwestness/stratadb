//! Node-wide ownership and sequencing for the shared journal.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::Arc;

use strata_substrate::{LogError, LogPoint, ReplicaMeta};

use crate::journal::segment_io::sync_dir;
use crate::journal::segment_names::active_name;

use super::active::{PrepareError, find_active_sequence};
use super::bases::{BaseStore, CoveredBases, JournalBases, SaveBasesError};
use super::directory::LockedDirectory;
use super::identity::{PartitionIdentity, has_partition_binding, has_published_bindings};
use super::promises::{PromiseDirectory, PromiseStore};
use super::provision::Ancestry;
use super::rotation::{require_no_split, seal_locked};
use super::staging::Staging;
use super::trim::plan_oldest;
use super::{ActiveSegment, SealedSegment, SegmentRecord};

/// Owns the shared journal directory and orders durable batches across partitions.
///
/// The caller serializes use through this handle. The journal directory lock
/// stays held across append, rotation, and successor creation.
pub struct NodeJournal {
    journal: Arc<LockedDirectory>,
    sealed: Vec<NonZeroU64>,
    active: Option<CurrentSegment>,
    bases: BaseStore,
    promises: PromiseStore,
    max_record_bytes: u64,
}

struct CurrentSegment {
    sequence: NonZeroU64,
    segment: ActiveSegment,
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
        let existing_promises = bound
            .then(|| PromiseStore::open(&journal, PromiseDirectory::RequireExisting))
            .transpose()?;
        let bases = BaseStore::open(&journal)?;
        let (sealed, sequence) = recover_layout(&journal, bound, &bases)?;
        let promises = match existing_promises {
            Some(promises) => promises,
            None => PromiseStore::open(&journal, PromiseDirectory::CreateIfMissing)?,
        };
        let segment =
            ActiveSegment::open_locked(Arc::clone(&journal), &bases, sequence, max_record_bytes)?;
        Ok(Self {
            journal,
            sealed,
            active: Some(CurrentSegment { sequence, segment }),
            bases,
            promises,
            max_record_bytes,
        })
    }

    fn require_unbound_empty(&mut self, partition_id: u64) -> Result<(), LogError> {
        let mut has_records = false;
        self.visit_partition(partition_id, |_| {
            has_records = true;
            Ok(())
        })?;
        if has_records || self.load_replica_meta(partition_id)?.is_some() {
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
        mut visit: impl FnMut(SegmentRecord) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        self.current()?.segment.check_writable()?;
        self.journal.verify_path()?;
        for &sequence in &self.sealed {
            let mut segment = SealedSegment::open(self.journal.path(), sequence)?;
            segment.visit_partition(partition_id, &mut visit)?;
        }
        let current = self.active.as_mut().ok_or_else(reopen_required)?;
        current.segment.visit_records(|record| {
            if record.partition_id() == partition_id {
                visit(record)?;
            }
            Ok(())
        })?;
        self.journal.verify_path()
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
        self.check_writable()?;
        let Some(&sequence) = self.sealed.first() else {
            return Ok(None);
        };
        self.journal.verify_path()?;
        let segment = SealedSegment::open(self.journal.path(), sequence)?;
        let plan = plan_oldest(
            sequence,
            &segment,
            frontiers,
            |partition| self.load_replica_meta(partition),
            |visit| {
                for &sequence in &self.sealed[1..] {
                    SealedSegment::open(self.journal.path(), sequence)?
                        .visit_records(&mut *visit)?;
                }
                self.current()?.segment.visit_records_read_only(visit)
            },
        )?;
        self.journal.verify_path()?;
        Ok(plan)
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
            .first()
            .copied()
            .filter(|_| self.sealed.binary_search(&sequence).is_ok())
            .ok_or(SaveBasesError::UnsealedBoundary { sequence })?;
        self.bases.save(
            &self.journal,
            CoveredBases {
                first_sealed,
                table,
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
        self.promises.save(&self.journal, partition_id, metadata)
    }

    fn current(&self) -> Result<&CurrentSegment, LogError> {
        self.promises.check_healthy()?;
        self.bases.check_healthy()?;
        self.active.as_ref().ok_or_else(reopen_required)
    }

    pub(super) fn check_writable(&self) -> Result<(), LogError> {
        self.current()?.segment.check_writable()
    }

    fn rotate(&mut self) -> Result<(), LogError> {
        let sequence = self.current()?.sequence;
        let next = successor(sequence)?;
        // Keep the directory lock but make all operations fail closed if any
        // later step is uncertain. Reopen reconciles the on-disk sequence.
        drop(self.active.take());
        seal_locked(
            &self.journal,
            &self.bases,
            sequence,
            self.max_record_bytes,
            sync_dir,
        )?;
        let segment = ActiveSegment::open_locked(
            Arc::clone(&self.journal),
            &self.bases,
            next,
            self.max_record_bytes,
        )?;
        self.sealed.push(sequence);
        self.active = Some(CurrentSegment {
            sequence: next,
            segment,
        });
        Ok(())
    }
}

fn recover_layout(
    journal: &LockedDirectory,
    bound: bool,
    bases: &BaseStore,
) -> Result<(Vec<NonZeroU64>, NonZeroU64), LogError> {
    require_no_split(journal.path())?;
    let sealed = journal.shared_sequences()?;
    validate_sequences(&sealed)?;
    if let Some(bases) = bases.load(journal)? {
        bases.validate_layout(&sealed)?;
    }
    let active = find_active_sequence(journal)?;
    if bound && sealed.is_empty() {
        require_bound_active(journal, active)?;
    }
    let sequence = next_active(journal, bases, &sealed, active)?;
    confirm_sealed_layout(journal, &sealed)?;
    Ok((sealed, sequence))
}

fn confirm_sealed_layout(journal: &LockedDirectory, sealed: &[NonZeroU64]) -> Result<(), LogError> {
    Staging::open(journal.path())?.reconcile(journal)?;
    for &id in sealed {
        SealedSegment::recover_locked(journal, id, |_| Ok(()))?;
    }
    sync_dir(journal.path())?;
    journal.verify_path()
}

fn require_bound_active(
    journal: &LockedDirectory,
    active: Option<NonZeroU64>,
) -> Result<(), LogError> {
    // A binding follows durable publication of the active file. A marker
    // alone can occur before the first binding or after a sealed predecessor.
    if let Some(sequence) = active {
        match fs::symlink_metadata(journal.path().join(active_name(sequence))) {
            Ok(_) => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(LogError::Io(format!(
                    "inspect active journal segment in {}: {error}",
                    journal.original_path().display()
                )));
            }
        }
    }
    Err(LogError::Corrupt(format!(
        "bound shared journal has no segment files in {}",
        journal.original_path().display()
    )))
}

fn validate_sequences(sealed: &[NonZeroU64]) -> Result<(), LogError> {
    for pair in sealed.windows(2) {
        if successor(pair[0])? != pair[1] {
            return Err(LogError::Corrupt(format!(
                "shared journal sequence gap between {} and {}",
                pair[0], pair[1]
            )));
        }
    }
    Ok(())
}

fn next_active(
    journal: &LockedDirectory,
    bases: &BaseStore,
    sealed: &[NonZeroU64],
    active: Option<NonZeroU64>,
) -> Result<NonZeroU64, LogError> {
    let Some(&last) = sealed.last() else {
        return Ok(active.unwrap_or(NonZeroU64::MIN));
    };
    let next = successor(last)?;
    match active {
        Some(current) if current == last => {
            // The sealed copy was found under this lock. Finish validating it
            // and retiring the active files regardless of the next active limit.
            seal_locked(journal, bases, current, u64::MAX, sync_dir)?;
        }
        Some(current) if current != next => {
            return Err(LogError::Corrupt(format!(
                "active sequence {current} does not follow sealed sequence {last}"
            )));
        }
        _ => {}
    }
    Ok(next)
}

fn successor(sequence: NonZeroU64) -> Result<NonZeroU64, LogError> {
    sequence
        .checked_add(1)
        .ok_or_else(|| LogError::Io("shared journal sequence exhausted".into()))
}

fn reopen_required() -> LogError {
    LogError::Io("reopen node journal after an uncertain rotation".into())
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
