//! Verifies new SST references and transfers verification for immutable compaction inputs.

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::{Env, ObjectPath};

use crate::sst::{SstStore, SstStoreError};

use super::{ManifestError, ManifestStore, MetadataIo, SstManifest, SstRef};

pub(super) enum PublicationMode<'a> {
    General,
    Fold,
    // The cache belongs to one reservation with a fixed prefix and replacement plan.
    Compaction(&'a mut BTreeSet<ObjectPath>),
}

impl PublicationMode<'_> {
    pub(super) const fn requires_journal(&self) -> bool {
        !matches!(self, Self::General)
    }

    pub(super) async fn verify_tables<E: Env>(
        self,
        store: &ManifestStore<'_, E>,
        manifest: &mut SstManifest,
        previous: Option<&SstManifest>,
    ) -> Result<(), ManifestError> {
        let inherited = match self {
            Self::Compaction(_) => inherited_references(manifest, previous)?,
            _ => BTreeMap::new(),
        };
        let prior_digests: BTreeMap<_, _> = previous
            .into_iter()
            .flat_map(SstManifest::table_digests)
            .collect();
        let tables = SstStore::new(store.env, store.scope.clone());
        let reader = match store.io_mode {
            MetadataIo::Direct => tables.reader(),
            MetadataIo::Background => tables.readback_reader(),
        };
        let (position, epoch) = manifest.table_version_limits();
        let has_split_lineage =
            manifest.key_range.is_some() || !manifest.inherited_partitions.is_empty();
        let mut verified = match self {
            Self::Compaction(verified) => Some(verified),
            _ => None,
        };
        for reference in manifest.levels.iter_mut().flatten() {
            if inherited
                .get(&reference.path)
                .is_some_and(|prior| *prior == reference)
                || verified
                    .as_ref()
                    .is_some_and(|paths| paths.contains(&reference.path))
            {
                continue;
            }
            let digest = reader
                .verify_prefix(
                    reference,
                    position,
                    epoch,
                    has_split_lineage,
                    prior_digests.get(&reference.path).copied(),
                )
                .await
                .map_err(|error| match error {
                    SstStoreError::Store(error) => ManifestError::Store(error),
                    source => ManifestError::TableVerification {
                        path: reference.path.clone(),
                        source: Box::new(source),
                    },
                })?;
            reference.content_sha256 = Some(digest);
            if let Some(paths) = &mut verified {
                paths.insert(reference.path.clone());
            }
        }
        Ok(())
    }
}

fn inherited_references<'a>(
    manifest: &SstManifest,
    previous: Option<&'a SstManifest>,
) -> Result<BTreeMap<&'a ObjectPath, &'a SstRef>, ManifestError> {
    let previous = previous
        .filter(|prior| prior.is_content_bound() && prior.prefix() == manifest.prefix())
        .ok_or(ManifestError::Invalid(
            "compaction must preserve a verified prefix",
        ))?;
    let (position, epoch) = manifest.table_version_limits();
    let (prior_position, prior_epoch) = previous.table_version_limits();
    if position < prior_position || epoch < prior_epoch {
        return Err(ManifestError::Invalid(
            "compaction tightens SST version bounds",
        ));
    }
    Ok(previous
        .levels
        .iter()
        .flatten()
        .map(|table| (&table.path, table))
        .collect())
}
