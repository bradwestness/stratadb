//! Retains the immutable names and publication evidence for one bounded fold.

use strata_substrate::{Env, LogPosition};

use crate::sst::{
    PreparedTable, SstBuilder, SstError, SstRecord, SstStore,
    manifest::{
        ManifestError, ManifestPrefix, ManifestReservation, ManifestSnapshot, ManifestWriter,
        ReservedManifest, SstManifest, SstRef,
    },
};

use super::{CommittedFold, FoldBatch, FoldError};

pub(super) struct FoldAttempt {
    reserved: ReservedManifest,
    prefix: ManifestPrefix,
    legacy_hlc: u64,
    base_version: u64,
    rebuild_through: LogPosition,
    levels: Vec<Vec<SstRef>>,
    tables: Vec<PreparedTable>,
    uploaded: usize,
}

impl FoldAttempt {
    pub(super) fn prepare<E: Env>(
        store: &SstStore<'_, E>,
        reserved: ReservedManifest,
        previous: Option<SstManifest>,
        batch: FoldBatch,
    ) -> Result<Self, FoldError> {
        let (prefix, records) = batch.finish();
        let tables = prepare_tables(store, records)?;
        let legacy = previous.as_ref().filter(|base| !base.is_content_bound());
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
        })
    }

    pub(super) async fn publish<E: Env>(
        &mut self,
        fold: &CommittedFold,
        env: &E,
        writer: &ManifestWriter<'_, '_, E>,
        store: &SstStore<'_, E>,
    ) -> Result<ManifestSnapshot, FoldError> {
        let reservation = writer.resume_fold(self.reserved.clone());
        loop {
            let levels = self.levels();
            self.upload_batch(&reservation, store, levels.clone())
                .await?;
            if self.prefix.applied_position >= self.rebuild_through {
                return Ok(reservation
                    .publish_fold(self.publication_prefix(), levels)
                    .await?);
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

    async fn upload_batch<E: Env>(
        &mut self,
        reservation: &ManifestReservation<'_, '_, '_, E>,
        store: &SstStore<'_, E>,
        levels: Vec<Vec<SstRef>>,
    ) -> Result<(), FoldError> {
        reservation
            .preflight_fold(self.publication_prefix(), levels)
            .map_err(|error| match error {
                ManifestError::TooLarge(limit) => FoldError::ManifestPreflightTooLarge {
                    base_version: self.base_version,
                    limit,
                },
                error => error.into(),
            })?;
        if self.uploaded < self.tables.len() {
            reservation.verify_fold_upload().await?;
        }
        for table in &self.tables[self.uploaded..] {
            store.upload(table).await?;
            self.uploaded += 1;
        }
        Ok(())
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
        let mut levels = self.levels.clone();
        if self.tables.is_empty() {
            return levels;
        }
        let references = self.tables.iter().map(|table| table.reference().clone());
        if let Some(level_zero) = levels.first_mut() {
            level_zero.splice(..0, references);
        } else {
            levels.push(references.collect());
        }
        levels
    }
}

fn prepare_tables<E: Env>(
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
