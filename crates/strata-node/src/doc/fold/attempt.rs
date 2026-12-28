//! Retains the immutable names and publication evidence for one bounded fold.

use strata_substrate::{Env, LogPoint, LogPosition};
use tokio::sync::Mutex;

use crate::sst::{
    PreparedTable, SstBuilder, SstError, SstRecord, SstStore,
    manifest::{
        ManifestError, ManifestPrefix, ManifestReservation, ManifestSnapshot, ManifestWriter,
        ReservedManifest, SstManifest, SstRef,
    },
};

use super::{CommittedFold, FoldBatch, FoldError, PartitionDocumentStore};

pub(super) struct FoldAttempt {
    reserved: ReservedManifest,
    prefix: ManifestPrefix,
    legacy_hlc: u64,
    base_version: u64,
    rebuild_through: LogPosition,
    levels: Vec<Vec<SstRef>>,
    tables: Vec<PreparedTable>,
    uploaded: usize,
    progress: FoldProgress,
}

#[derive(PartialEq, Eq)]
enum FoldProgress {
    Prepared,
    CutChecked(LogPosition),
    Publishing,
}

impl FoldAttempt {
    pub(super) fn prepare<E: Env>(
        store: &SstStore<'_, E>,
        reserved: ReservedManifest,
        previous: Option<SstManifest>,
        batch: FoldBatch,
        cut: Option<LogPoint>,
    ) -> Result<Self, FoldError> {
        let legacy = previous.as_ref().filter(|base| !base.is_content_bound());
        // A partial legacy rebuild cannot become visible. Use an unrestricted fold
        // before staging tables that a later cut preflight could leave unreferenced.
        if let Some(cut) = cut
            && legacy.is_some_and(|base| batch.applied() < base.applied_position)
        {
            return Err(FoldError::CutRequiresLegacyRebuild(cut));
        }
        let reserved = reserved.with_lineage_from(previous.as_ref());
        let (prefix, records) = batch.finish();
        let tables = prepare_tables(store, records)?;
        Ok(Self {
            reserved,
            prefix,
            legacy_hlc: legacy.map_or(0, |base| base.applied_hlc_us),
            base_version: previous
                .as_ref()
                .map_or(0, |base| base.manifest_version.get()),
            rebuild_through: legacy.map_or(LogPosition(0), |base| base.applied_position),
            levels: previous
                .filter(SstManifest::is_content_bound)
                .map_or_else(Vec::new, |base| base.levels),
            tables,
            uploaded: 0,
            progress: FoldProgress::Prepared,
        })
    }

    pub(super) async fn publish<E: Env>(
        &mut self,
        fold: &CommittedFold,
        env: &E,
        writer: &ManifestWriter<'_, '_, E>,
        store: &SstStore<'_, E>,
        live_owner: Option<&Mutex<PartitionDocumentStore>>,
    ) -> Result<ManifestSnapshot, FoldError> {
        let reservation = writer.resume_fold(self.reserved.clone());
        loop {
            let prefix = self.publication_prefix();
            let levels = self.levels();
            reservation
                .preflight_fold(prefix, levels.clone())
                .map_err(|error| self.preflight_error(error))?;
            self.check_before_dispatch(fold, env, store, &reservation, prefix, live_owner)
                .await?;
            self.upload_batch(store).await?;
            if self.prefix.applied_position >= self.rebuild_through {
                self.progress = FoldProgress::Publishing;
                return Ok(reservation.publish_fold(prefix, levels).await?);
            }

            // Keep the uploaded batch and its names until the next batch is ready.
            // Only the replacement covering the whole legacy prefix becomes visible.
            let mut batch = FoldBatch::after(self.prefix);
            fold.collect_batch(env, &mut batch).await?;
            let (prefix, records) = batch.finish();
            self.tables = prepare_tables(store, records)?;
            self.levels = levels;
            self.prefix = prefix;
            self.uploaded = 0;
        }
    }

    async fn check_before_dispatch<E: Env>(
        &mut self,
        fold: &CommittedFold,
        env: &E,
        store: &SstStore<'_, E>,
        reservation: &ManifestReservation<'_, '_, '_, E>,
        prefix: ManifestPrefix,
        live_owner: Option<&Mutex<PartitionDocumentStore>>,
    ) -> Result<(), FoldError> {
        let mut bound = match self.progress {
            FoldProgress::CutChecked(checked) => checked.max(fold.applied_through),
            _ => fold.applied_through,
        };
        // Recheck one advance during preflight so a moving endpoint cannot hold
        // the publication lock indefinitely under sustained writes.
        for _ in 0..2 {
            self.check_cut(fold, env, store, reservation, prefix, bound)
                .await?;
            if self.uploaded < self.tables.len() {
                reservation.verify_fold_upload().await?;
            }
            let Some(owner) =
                live_owner.filter(|_| self.progress == FoldProgress::CutChecked(bound))
            else {
                return Ok(());
            };
            let documents = owner.lock().await;
            let latest = fold
                .matching_bound(&documents)
                .filter(|&latest| latest >= bound)
                .ok_or(FoldError::CutOwnerChanged)?;
            if latest == bound {
                // Freeze the checked bound under the owner lock. The next step
                // starts publication without waiting on any further preflight I/O.
                self.progress = FoldProgress::Publishing;
                return Ok(());
            }
            bound = latest;
        }
        Err(FoldError::CutPreflightAdvanced)
    }

    async fn check_cut<E: Env>(
        &mut self,
        fold: &CommittedFold,
        env: &E,
        store: &SstStore<'_, E>,
        reservation: &ManifestReservation<'_, '_, '_, E>,
        prefix: ManifestPrefix,
        bound: LogPosition,
    ) -> Result<(), FoldError> {
        let checked = FoldProgress::CutChecked(bound);
        if !fold.is_cut_limited()
            || prefix.applied_position != fold.through()
            || self.progress == checked
            || self.publication_started()
        {
            return Ok(());
        }
        if let Some(batch) = fold.successor_batch(env, prefix, bound).await? {
            let (successor, records) = batch.finish();
            let tables = prepare_tables(store, records)?;
            let combined = prepend_tables(self.levels(), &tables);
            reservation
                .preflight_successor_fold(successor, combined)
                .map_err(|error| self.preflight_error(error))?;
        }
        self.progress = checked;
        Ok(())
    }

    async fn upload_batch<E: Env>(&mut self, store: &SstStore<'_, E>) -> Result<(), FoldError> {
        for table in &self.tables[self.uploaded..] {
            // An interrupted upload can have created the table even if it never replied.
            self.progress = FoldProgress::Publishing;
            store.upload(table).await?;
            self.uploaded += 1;
        }
        Ok(())
    }

    pub(super) fn publication_started(&self) -> bool {
        self.progress == FoldProgress::Publishing
    }

    fn preflight_error(&self, error: ManifestError) -> FoldError {
        match error {
            ManifestError::TooLarge(limit) => FoldError::ManifestPreflightTooLarge {
                base_version: self.base_version,
                limit,
            },
            error => error.into(),
        }
    }

    fn publication_prefix(&self) -> ManifestPrefix {
        let mut prefix = self.prefix;
        if prefix.applied_hlc_us < self.legacy_hlc {
            prefix.applied_hlc_us = self.legacy_hlc;
            prefix.folded_replay = None;
        }
        prefix
    }

    pub(super) async fn superseded<E: Env>(
        &self,
        writer: &ManifestWriter<'_, '_, E>,
    ) -> Result<bool, ManifestError> {
        writer
            .resume_fold(self.reserved.clone())
            .superseded_for_fold()
            .await
    }

    fn levels(&self) -> Vec<Vec<SstRef>> {
        prepend_tables(self.levels.clone(), &self.tables)
    }
}

pub(super) fn prepend_tables(
    mut levels: Vec<Vec<SstRef>>,
    tables: &[PreparedTable],
) -> Vec<Vec<SstRef>> {
    if tables.is_empty() {
        return levels;
    }
    let references = tables.iter().map(|table| table.reference().clone());
    if let Some(level_zero) = levels.first_mut() {
        level_zero.splice(..0, references);
    } else {
        levels.push(references.collect());
    }
    levels
}

pub(super) fn prepare_tables<E: Env>(
    store: &SstStore<'_, E>,
    records: impl Iterator<Item = SstRecord>,
) -> Result<Vec<PreparedTable>, FoldError> {
    let mut records = records.peekable();
    let mut tables = Vec::new();
    while let Some(first) = records.next() {
        let mut builder = SstBuilder::new();
        builder.add(&first)?;
        while let Some(next) = records.peek() {
            match builder.add(next) {
                Ok(()) => {
                    records.next();
                }
                Err(SstError::SizeLimit { .. }) => break,
                Err(err) => return Err(err.into()),
            }
        }
        tables.push(store.prepare(builder.finish()?)?);
    }
    Ok(tables)
}
