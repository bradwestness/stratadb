//! Retains the immutable names and publication evidence for one bounded fold.

use strata_substrate::{Env, LogPosition};

use crate::sst::{
    PreparedTable, SstBuilder, SstError, SstRecord, SstStore,
    manifest::{
        ManifestError, ManifestSnapshot, ManifestWriter, ReservedManifest, SstManifest, SstRef,
    },
};

use super::{FoldBatch, FoldError};

pub(super) struct FoldAttempt {
    reserved: ReservedManifest,
    position: LogPosition,
    hlc: u64,
    previous: Option<SstManifest>,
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
        let (position, hlc, records) = batch.finish();
        let tables = prepare_tables(store, records)?;
        Ok(Self {
            reserved,
            position,
            hlc,
            previous,
            tables,
            uploaded: 0,
        })
    }

    pub(super) async fn publish<E: Env>(
        &mut self,
        writer: &ManifestWriter<'_, '_, E>,
        store: &SstStore<'_, E>,
    ) -> Result<ManifestSnapshot, FoldError> {
        let reservation = writer.resume_fold(self.reserved.clone());
        let levels = self.levels();
        reservation
            .preflight_fold(self.position, self.hlc, levels.clone())
            .map_err(|error| match error {
                ManifestError::TooLarge(limit) => FoldError::ManifestPreflightTooLarge {
                    base_version: self
                        .previous
                        .as_ref()
                        .map_or(0, |base| base.manifest_version.get()),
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
        Ok(reservation
            .publish_fold(self.position, self.hlc, levels)
            .await?)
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
        let mut levels = self
            .previous
            .as_ref()
            .map_or_else(Vec::new, |base| base.levels.clone());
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
