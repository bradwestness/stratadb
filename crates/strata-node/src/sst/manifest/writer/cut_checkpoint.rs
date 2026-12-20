//! Preserves a previously visible fold before its serving replay evidence changes.

use std::{collections::BTreeSet, num::NonZeroU64};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use strata_substrate::{Env, LogPoint, ObjectPath, PutMode, StoreError};

use super::super::{attempts::prevents_readback, read_manifest_checkpoint};
use super::{
    ManifestError, ManifestPrefix, ManifestReservation, ManifestStore, ManifestWriter,
    ObservedCurrent, Publication, PublicationMode, SstManifest, SstRef,
};

const REFERENCE_BYTES: usize = size_of::<u64>() + size_of::<u32>();

/// The verified immutable manifest of a published exact cut.
#[derive(Debug)]
pub struct PublishedCutCheckpoint {
    point: LogPoint,
    manifest: SstManifest,
    checksum: u32,
}

impl PublishedCutCheckpoint {
    #[must_use]
    pub const fn point(&self) -> LogPoint {
        self.point
    }

    #[must_use]
    pub const fn manifest(&self) -> &SstManifest {
        &self.manifest
    }

    pub(crate) const fn checksum(&self) -> u32 {
        self.checksum
    }
}

#[derive(Clone, Copy)]
struct CutReference {
    version: NonZeroU64,
    checksum: u32,
}

impl CutReference {
    fn encode(self) -> Bytes {
        let mut bytes = BytesMut::with_capacity(REFERENCE_BYTES);
        bytes.put_u64_le(self.version.get());
        bytes.put_u32_le(self.checksum);
        bytes.freeze()
    }

    fn decode(mut bytes: &[u8]) -> Result<Self, ManifestError> {
        if bytes.len() != REFERENCE_BYTES {
            return Err(ManifestError::Invalid("invalid fold checkpoint length"));
        }
        let version = NonZeroU64::new(bytes.get_u64_le())
            .ok_or(ManifestError::Invalid("zero fold checkpoint version"))?;
        Ok(Self {
            version,
            checksum: bytes.get_u32_le(),
        })
    }
}

impl<E: Env> ManifestStore<'_, E> {
    /// Loads a preserved or rebuilt exact fold checkpoint.
    /// Verifies the exact scoped manifest and its journal point independently of `CURRENT`.
    pub async fn load_cut_checkpoint(
        &self,
        point: LogPoint,
    ) -> Result<Option<PublishedCutCheckpoint>, ManifestError> {
        let path = self.scope.cut_checkpoint_path(point)?;
        self.read_cut_checkpoint(point, &path).await
    }

    async fn read_cut_checkpoint(
        &self,
        point: LogPoint,
        path: &ObjectPath,
    ) -> Result<Option<PublishedCutCheckpoint>, ManifestError> {
        let objects = self.env.primary_store();
        let object = match self
            .io_mode
            .get(objects, path, Some(0..REFERENCE_BYTES as u64 + 1))
            .await
        {
            Ok(found) => found,
            Err(StoreError::NotFound(_)) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let reference = CutReference::decode(&object.bytes)?;
        let manifest =
            read_manifest_checkpoint(objects, &self.scope, reference.version, reference.checksum)
                .await?;
        if eligible_cut(&manifest) != Some(point) {
            return Err(ManifestError::Invalid("fold checkpoint point mismatch"));
        }
        Ok(Some(PublishedCutCheckpoint {
            point,
            manifest,
            checksum: reference.checksum,
        }))
    }

    pub(super) async fn preserve_cut_checkpoint(
        &self,
        current: &ObservedCurrent,
        previous: Option<&SstManifest>,
        next: &SstManifest,
    ) -> Result<(), ManifestError> {
        let Some(prior) =
            previous.filter(|prior| prior.prefix() != next.prefix() || !next.is_content_bound())
        else {
            return Ok(());
        };
        let Some(point) = eligible_cut(prior) else {
            return Ok(());
        };
        let path = self.scope.cut_checkpoint_path(point)?;
        let checksum = current.value.manifest_crc32c.ok_or(ManifestError::Invalid(
            "fold checkpoint needs a published checksum",
        ))?;
        let body = CutReference {
            version: prior.manifest_version,
            checksum,
        }
        .encode();
        let ambiguous = match self
            .io_mode
            .put(self.env.primary_store(), &path, body, PutMode::Create)
            .await
        {
            Ok(_) => return Ok(()),
            Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => false,
            Err(StoreError::Indeterminate(_)) => true,
            Err(error) => return Err(error.into()),
        };
        self.confirm_cut_checkpoint(point, path, current, prior, ambiguous)
            .await
    }

    async fn confirm_cut_checkpoint(
        &self,
        point: LogPoint,
        path: ObjectPath,
        current: &ObservedCurrent,
        prior: &SstManifest,
        ambiguous: bool,
    ) -> Result<(), ManifestError> {
        match self.read_cut_checkpoint(point, &path).await {
            Ok(Some(checkpoint)) if checkpoint.manifest.prefix() == prior.prefix() => {
                if checkpoint.manifest.manifest_version <= prior.manifest_version {
                    return Ok(());
                }
                // A same-prefix rewrite can supersede this base before the checkpoint create.
                let epoch = current.value.writer_epoch;
                let latest = self
                    .read_current()
                    .await?
                    .filter(|latest| latest.value.writer_epoch == epoch)
                    .ok_or(ManifestError::Fenced(epoch))?;
                if latest.token == current.token {
                    Err(ManifestError::ImmutableConflict(path))
                } else {
                    Err(ManifestError::Conflict)
                }
            }
            Ok(None) if ambiguous => Err(ManifestError::Ambiguous(path)),
            Err(ManifestError::Store(error)) if ambiguous && prevents_readback(&error) => {
                Err(ManifestError::Ambiguous(path))
            }
            Ok(_) => Err(ManifestError::ImmutableConflict(path)),
            Err(error) => Err(error),
        }
    }
}

impl<E: Env> ManifestWriter<'_, '_, E> {
    pub(crate) async fn needs_cut_checkpoint(
        &self,
        point: LogPoint,
    ) -> Result<bool, ManifestError> {
        Ok(self.cut_checkpoint_base(point).await?.is_some())
    }

    async fn cut_checkpoint_base(
        &self,
        point: LogPoint,
    ) -> Result<Option<ObservedCurrent>, ManifestError> {
        let Some(current) = self.store.read_current().await? else {
            return Ok(None);
        };
        if current.value.applied_position <= point.position
            || self.store.load_cut_checkpoint(point).await?.is_some()
        {
            return Ok(None);
        }
        if current.value.writer_epoch != self.authority.epoch {
            return Err(ManifestError::Fenced(self.authority.epoch));
        }
        let serving = self.store.read_visible(&current.value).await?;
        if serving.is_none_or(|manifest| {
            !manifest.is_content_bound()
                || manifest
                    .folded_replay
                    .is_none_or(|replay| replay.last_mutation_position <= point.position)
        }) {
            return Ok(None);
        }
        Ok(Some(current))
    }

    pub(crate) async fn verify_checkpoint_upload(
        &self,
        prefix: ManifestPrefix,
        levels: Vec<Vec<SstRef>>,
    ) -> Result<(), ManifestError> {
        SstManifest::candidate(
            &self.store.scope,
            NonZeroU64::MAX,
            self.authority.epoch,
            prefix,
            levels,
        )
        .check_verified_size(&self.store.scope)?;
        self.journal_admission(true).await?.check().await
    }

    pub(crate) async fn publish_rebuilt_checkpoint(
        &self,
        point: LogPoint,
        prefix: ManifestPrefix,
        levels: Vec<Vec<SstRef>>,
    ) -> Result<bool, ManifestError> {
        let store = self.store;
        let mut cut = SstManifest::candidate(
            &store.scope,
            NonZeroU64::MAX,
            self.authority.epoch,
            prefix,
            levels,
        );
        cut.validate(&store.scope)?;
        if cut.applied_position != point.position
            || cut
                .folded_replay
                .is_none_or(|replay| replay.applied_epoch != point.epoch)
        {
            return Err(ManifestError::Invalid(
                "rebuilt fold checkpoint point mismatch",
            ));
        }
        // Keep rebuilding and reading tables independent of CURRENT's CAS.
        PublicationMode::Fold
            .verify_tables(store, &mut cut, None)
            .await?;
        let Some(base) = self.cut_checkpoint_base(point).await? else {
            return Ok(false);
        };
        let reservation = self.reserve_current(base, true).await?;
        cut.manifest_version = reservation.version();
        let publication = Publication::new(&cut, &store.scope, store.io_mode)?;
        publication.create(store.env.primary_store()).await?;

        // Recovery requires the cut version to precede the serving fold. Make
        // the same serving prefix visible at a newer version before exposing
        // the checkpoint for reclamation.
        reservation.renew_serving_fold().await?;
        store.publish_rebuilt_reference(point, &publication).await
    }
}

impl<E: Env> ManifestReservation<'_, '_, '_, E> {
    async fn renew_serving_fold(&self) -> Result<(), ManifestError> {
        let base = self.writer.read_fenced().await?;
        if base.value.manifest_version > self.version().get() {
            return Ok(());
        }
        if base.token != self.reserved.base.token {
            return Err(ManifestError::Conflict);
        }
        let serving = self.base_manifest().await?.ok_or(ManifestError::Conflict)?;
        let reservation = self.writer.reserve_current(base, true).await?;
        reservation
            .publish_with(
                serving.prefix(),
                serving.levels,
                PublicationMode::Compaction(&mut BTreeSet::new()),
            )
            .await?;
        Ok(())
    }
}

impl<E: Env> ManifestStore<'_, E> {
    async fn publish_rebuilt_reference(
        &self,
        point: LogPoint,
        publication: &Publication<'_>,
    ) -> Result<bool, ManifestError> {
        let path = self.scope.cut_checkpoint_path(point)?;
        let body = CutReference {
            version: publication.manifest.manifest_version,
            checksum: publication.checksum,
        }
        .encode();
        match self
            .io_mode
            .put(self.env.primary_store(), &path, body, PutMode::Create)
            .await
        {
            Ok(_) => Ok(true),
            Err(
                StoreError::AlreadyExists(_)
                | StoreError::Precondition(_)
                | StoreError::Indeterminate(_),
            ) => self
                .read_cut_checkpoint(point, &path)
                .await?
                .map(|_| true)
                .ok_or(ManifestError::Ambiguous(path)),
            Err(error) => Err(error.into()),
        }
    }
}

fn eligible_cut(manifest: &SstManifest) -> Option<LogPoint> {
    let replay = manifest.folded_replay?;
    manifest.is_content_bound().then_some(LogPoint {
        position: manifest.applied_position,
        epoch: replay.applied_epoch,
    })
}
