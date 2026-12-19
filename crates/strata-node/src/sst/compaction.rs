//! Prepares one oldest level-zero table and its overlapping level-one range.

mod merge;

use std::num::NonZeroU64;
use std::ops::Range;

use strata_substrate::Env;

use self::merge::TableMerge;
use super::{
    MAX_SST_BYTES, PreparedTable, SstBuilder, SstError, SstRecord, SstStore, SstStoreError,
    manifest::{CurrentManifest, ManifestPrefix, ManifestSnapshot, SstManifest, SstRef},
};

const MAX_TABLES: usize = 16;
const MAX_BYTES: u64 = 2 * MAX_SST_BYTES as u64;

#[derive(Clone, Copy)]
pub(super) enum CompactionPolicy {
    AllowRewrites,
    PromoteOnly,
}

/// Replacement levels and any new immutable tables prepared from one manifest.
pub struct PreparedCompaction {
    source_version: NonZeroU64,
    source_crc32c: Option<u32>,
    prefix: ManifestPrefix,
    levels: Vec<Vec<SstRef>>,
    tables: Vec<PreparedTable>,
}

impl PreparedCompaction {
    /// Source manifest version to pin in the same store and partition scope.
    #[must_use]
    pub const fn source_version(&self) -> NonZeroU64 {
        self.source_version
    }

    pub(in crate::sst) fn matches_source(&self, current: &CurrentManifest) -> bool {
        self.source_version.get() == current.manifest_version
            && self.source_crc32c == current.manifest_crc32c
    }

    pub(super) const fn prefix(&self) -> ManifestPrefix {
        self.prefix
    }

    /// Replacement levels in manifest order, including untouched table references.
    #[must_use]
    pub fn levels(&self) -> &[Vec<SstRef>] {
        &self.levels
    }

    /// New table objects to upload before publishing these levels.
    #[must_use]
    pub fn tables(&self) -> &[PreparedTable] {
        &self.tables
    }
}

impl<E: Env> SstStore<'_, E> {
    /// Prepares a bounded compaction of the oldest level-zero table.
    ///
    /// Loads the current manifest and checks its bytes against the visibility pointer.
    /// An eligible range requires a content-bound manifest and fits within 16
    /// tables and 128 MiB each for inputs and outputs. Returns `None` when no
    /// such range can be prepared. Rewrites read immutable tables and allocate
    /// names for replacements. Publication must pin the source version.
    ///
    /// A caller-provided manifest cannot serve as the source.
    ///
    /// ```compile_fail,E0061
    /// use strata_node::sst::{SstStore, manifest::SstManifest};
    /// use strata_substrate::Env;
    ///
    /// async fn prepare<E: Env>(store: &SstStore<'_, E>, modified: &SstManifest) {
    ///     let _result = store.prepare_level_zero_compaction(modified).await;
    /// }
    /// ```
    pub async fn prepare_level_zero_compaction(
        &self,
    ) -> Result<Option<PreparedCompaction>, SstStoreError> {
        self.prepare_compaction(CompactionPolicy::AllowRewrites)
            .await
    }

    pub(super) async fn prepare_compaction(
        &self,
        policy: CompactionPolicy,
    ) -> Result<Option<PreparedCompaction>, SstStoreError> {
        let Some(ManifestSnapshot {
            current,
            manifest: Some(manifest),
        }) = self.load_manifest_snapshot().await?
        else {
            return Ok(None);
        };
        let Some(selection) = Selection::oldest(&manifest, policy) else {
            return Ok(None);
        };
        let (replace, tables) = if selection.overlap.is_empty() {
            // The checksum-checked source already binds this exact reference to
            // its prefix. Publication checks that those bounds still carry over.
            (vec![selection.oldest.clone()], Vec::new())
        } else {
            let merge = self.read_compaction_inputs(&manifest, &selection).await?;
            let Some(tables) = OutputRun::prepare(self, merge)? else {
                return Ok(None);
            };
            (
                tables
                    .iter()
                    .map(|table| table.reference().clone())
                    .collect(),
                tables,
            )
        };
        Ok(Some(PreparedCompaction {
            source_version: manifest.manifest_version,
            source_crc32c: current.manifest_crc32c,
            prefix: manifest.prefix(),
            levels: selection.replace(&manifest, replace),
            tables,
        }))
    }

    async fn read_compaction_inputs(
        &self,
        manifest: &SstManifest,
        selection: &Selection<'_>,
    ) -> Result<TableMerge, SstStoreError> {
        let mut readers = Vec::with_capacity(selection.overlap.len() + 1);
        let (position, epoch) = manifest.table_version_limits();
        for table in selection.inputs() {
            let reader = self.readback_reader().open_retained(table).await?;
            if !reader.fits_prefix(position, epoch) {
                return Err(SstStoreError::BeyondAppliedPrefix(table.path.clone()));
            }
            readers.push(reader);
        }
        Ok(TableMerge::new(readers)?)
    }
}

struct Selection<'a> {
    oldest: &'a SstRef,
    overlap: &'a [SstRef],
    range: Range<usize>,
}

impl<'a> Selection<'a> {
    fn oldest(manifest: &'a SstManifest, policy: CompactionPolicy) -> Option<Self> {
        if !manifest.is_content_bound() {
            return None;
        }
        let oldest = manifest.levels.first()?.last()?;
        let level_one = manifest.levels.get(1).map_or(&[][..], Vec::as_slice);
        let start = level_one.partition_point(|table| table.max_key < oldest.min_key);
        let end = level_one.partition_point(|table| table.min_key <= oldest.max_key);
        if start != end && matches!(policy, CompactionPolicy::PromoteOnly) {
            return None;
        }
        let selection = Self {
            oldest,
            overlap: &level_one[start..end],
            range: start..end,
        };
        (selection.overlap.len() < MAX_TABLES
            && selection
                .inputs()
                .map(|table| table.size_bytes)
                .sum::<u64>()
                <= MAX_BYTES)
            .then_some(selection)
    }

    fn inputs(&self) -> impl Iterator<Item = &SstRef> {
        std::iter::once(self.oldest).chain(self.overlap)
    }

    fn replace(&self, manifest: &SstManifest, replace: Vec<SstRef>) -> Vec<Vec<SstRef>> {
        let mut levels = manifest.levels.clone();
        if let Some(level_zero) = levels.first_mut() {
            level_zero.pop();
        }
        if let Some(level_one) = levels.get_mut(1) {
            level_one.splice(self.range.clone(), replace);
        } else {
            levels.push(replace);
        }
        levels
    }
}

#[derive(Default)]
struct OutputRun {
    builder: SstBuilder,
    tables: Vec<PreparedTable>,
    bytes: u64,
}

impl OutputRun {
    fn prepare<E: Env>(
        store: &SstStore<'_, E>,
        mut merge: TableMerge,
    ) -> Result<Option<Vec<PreparedTable>>, SstStoreError> {
        let mut run = Self::default();
        while let Some(record) = merge.next()? {
            if !run.add(store, &record)? {
                return Ok(None);
            }
        }
        if !run.flush(store)? {
            return Ok(None);
        }
        Ok(Some(run.tables))
    }

    fn add<E: Env>(
        &mut self,
        store: &SstStore<'_, E>,
        record: &SstRecord,
    ) -> Result<bool, SstStoreError> {
        match self.builder.add(record) {
            Ok(()) => Ok(true),
            Err(SstError::SizeLimit { .. }) if !self.builder.is_empty() => {
                if !self.flush(store)? {
                    return Ok(false);
                }
                self.builder.add(record)?;
                Ok(true)
            }
            Err(error) => Err(error.into()),
        }
    }

    fn flush<E: Env>(&mut self, store: &SstStore<'_, E>) -> Result<bool, SstStoreError> {
        if self.tables.len() == MAX_TABLES {
            return Ok(false);
        }
        let bytes = std::mem::take(&mut self.builder).finish()?;
        self.bytes += bytes.len() as u64;
        if self.bytes > MAX_BYTES {
            return Ok(false);
        }
        self.tables.push(store.prepare(bytes)?);
        Ok(true)
    }
}
