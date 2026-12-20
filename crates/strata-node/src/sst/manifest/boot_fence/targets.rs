//! Storage records whose conditional tokens a boot fence can invalidate.

use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};
use strata_substrate::{Epoch, ObjectStore};

use crate::coord::{CoordError, fence_cut_pin};
use crate::object_io::MetadataIo;
use crate::repl::crc32c;
use crate::sst::manifest::{ManifestError, ManifestScope, io};

use super::{RETRIES, RetirementCheck, contention};

#[derive(PartialEq)]
pub(super) struct Target {
    pub boot: u64,
    pub generation: NonZeroU64,
    pub partition: String,
    pub kind: TargetKind,
}

#[derive(PartialEq)]
pub(super) enum TargetKind {
    Manifest(Epoch),
    JournalCut(Epoch),
}

#[derive(Serialize, Deserialize)]
pub(super) struct TargetWire {
    boot: u64,
    generation: NonZeroU64,
    partition: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    epoch: Option<Epoch>,
    // Older fencers require `epoch` and fail closed on this target.
    #[serde(skip_serializing_if = "Option::is_none")]
    cut_head_epoch: Option<Epoch>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cut_slot_crc32c: Option<u32>,
}

impl TargetWire {
    pub fn validate(self) -> Result<Target, CoordError> {
        let kind = match (self.epoch, self.cut_head_epoch, self.cut_slot_crc32c) {
            (Some(epoch), None, None) => TargetKind::Manifest(epoch),
            (None, Some(epoch), Some(checksum)) if checksum == self.cut_checksum(epoch)? => {
                TargetKind::JournalCut(epoch)
            }
            _ => {
                return Err(CoordError::Codec(
                    "invalid boot fence slot kind or checksum".into(),
                ));
            }
        };
        Ok(Target {
            boot: self.boot,
            generation: self.generation,
            partition: self.partition,
            kind,
        })
    }

    fn cut_checksum(&self, epoch: Epoch) -> Result<u32, CoordError> {
        let bytes = serde_json::to_vec(&(
            "cut_head_epoch",
            self.boot,
            self.generation,
            &self.partition,
            epoch,
        ))
        .map_err(|err| CoordError::Codec(format!("encode boot fence cut slot identity: {err}")))?;
        Ok(crc32c(&bytes))
    }
}

impl TargetKind {
    pub fn receipt_key(&self) -> String {
        match self {
            Self::Manifest(epoch) => epoch.0.to_string(),
            Self::JournalCut(epoch) => format!("cut-head-{}", epoch.0),
        }
    }
}

impl Target {
    pub fn to_wire(&self) -> Result<TargetWire, CoordError> {
        let mut wire = TargetWire {
            boot: self.boot,
            generation: self.generation,
            partition: self.partition.clone(),
            epoch: None,
            cut_head_epoch: None,
            cut_slot_crc32c: None,
        };
        match self.kind {
            TargetKind::Manifest(epoch) => wire.epoch = Some(epoch),
            TargetKind::JournalCut(epoch) => {
                wire.cut_head_epoch = Some(epoch);
                wire.cut_slot_crc32c = Some(wire.cut_checksum(epoch)?);
            }
        }
        Ok(wire)
    }

    pub async fn fence(
        &self,
        store: &impl ObjectStore,
        node: &str,
        retirement: Option<&RetirementCheck<'_>>,
    ) -> Result<bool, CoordError> {
        let scope =
            ManifestScope::new(self.generation, self.partition.clone()).map_err(manifest_error)?;
        match self.kind {
            TargetKind::Manifest(epoch) => fence_manifest(store, &scope, epoch, retirement).await,
            TargetKind::JournalCut(epoch) => {
                // Head rewrites carry larger state than manifest pointer rewrites.
                Box::pin(fence_cut_pin(
                    store,
                    node,
                    self.boot,
                    &scope,
                    epoch,
                    async || {
                        if let Some(check) = retirement {
                            return check.pending(store).await;
                        }
                        Ok(true)
                    },
                ))
                .await
            }
        }
    }
}

async fn fence_manifest(
    store: &impl ObjectStore,
    scope: &ManifestScope,
    epoch: Epoch,
    retirement: Option<&RetirementCheck<'_>>,
) -> Result<bool, CoordError> {
    let path = scope.current_path().map_err(manifest_error)?;
    for _ in 0..RETRIES {
        let current = io::read_scoped_current(store, scope, &path, MetadataIo::Direct)
            .await
            .map_err(manifest_error)?;
        // Pin the exact pointer version first. If renewal wins after this
        // check, a new reservation and this invalidation compete on that CAS.
        if let Some(check) = retirement
            && !check.pending(store).await?
        {
            return Ok(false);
        }
        let Some(current) = current.filter(|current| current.value.writer_epoch == epoch) else {
            return Ok(true);
        };
        match io::invalidate_current(store, &path, &current).await {
            Ok(()) => return Ok(true),
            Err(ManifestError::Conflict) => {}
            Err(err) => return Err(manifest_error(err)),
        }
    }
    Err(contention(scope.partition_id()))
}

fn manifest_error(error: ManifestError) -> CoordError {
    match error {
        ManifestError::Store(error) => error.into(),
        ManifestError::Ambiguous(path) => CoordError::AmbiguousWrite(path.to_string()),
        error => CoordError::Codec(error.to_string()),
    }
}
