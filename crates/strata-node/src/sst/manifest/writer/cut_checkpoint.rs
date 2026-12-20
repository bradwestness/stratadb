//! Preserves a previously visible fold before its serving replay evidence changes.

use std::num::NonZeroU64;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use strata_substrate::{Env, LogPoint, ObjectPath, PutMode, StoreError};

use super::super::{attempts::prevents_readback, read_manifest_checkpoint};
use super::{ManifestError, ManifestStore, ObservedCurrent, SstManifest};

const REFERENCE_BYTES: usize = size_of::<u64>() + size_of::<u32>();

/// The verified immutable manifest of a previously published exact fold.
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
    /// Loads the checkpoint of a superseded fold, if its original publisher preserved it.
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

fn eligible_cut(manifest: &SstManifest) -> Option<LogPoint> {
    let replay = manifest.folded_replay?;
    manifest.is_content_bound().then_some(LogPoint {
        position: manifest.applied_position,
        epoch: replay.applied_epoch,
    })
}
