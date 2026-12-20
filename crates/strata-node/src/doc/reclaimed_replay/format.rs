//! On-disk encoding of document and commit witness state at a journal cut.

use std::num::NonZeroU64;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use sha2::{Digest, Sha256};
use strata_substrate::{Epoch, LogPoint, LogPosition, MAX_LOG_REPLAY_CONTEXT_BYTES};

use crate::sst::manifest::ManifestScope;

use super::{DocumentReplayContext, ExpirationFold, FoldCheckpoint, ReclaimedReplayError};

const MAGIC: &[u8; 8] = b"STNJDOC1";
const SEALED_MAGIC: &[u8; 8] = b"STNJDOC2";
const EXPIRATION_FOLD_MAGIC: &[u8; 8] = b"STNJDOC3";
pub(super) const HEADER_BYTES: usize = 76;
pub(super) const SEALED_DIGEST_BYTES: usize = 32;
const FOLD_CHECKPOINT_BYTES: usize = 12;
const SCOPE_FINGERPRINT_BYTES: usize = 32;

#[derive(Clone, Copy)]
enum Encoding {
    Cut,
    Sealed,
    ExpirationFold,
}

impl Encoding {
    fn read(bytes: &[u8]) -> Result<Self, ReclaimedReplayError> {
        match bytes.get(..MAGIC.len()) {
            Some(magic) if magic == MAGIC => Ok(Self::Cut),
            Some(magic) if magic == SEALED_MAGIC => Ok(Self::Sealed),
            Some(magic) if magic == EXPIRATION_FOLD_MAGIC => Ok(Self::ExpirationFold),
            _ => Err(ReclaimedReplayError::Invalid("invalid encoding or version")),
        }
    }

    const fn magic(self) -> &'static [u8; 8] {
        match self {
            Self::Cut => MAGIC,
            Self::Sealed => SEALED_MAGIC,
            Self::ExpirationFold => EXPIRATION_FOLD_MAGIC,
        }
    }

    const fn header_bytes(self) -> usize {
        match self {
            Self::Cut => HEADER_BYTES,
            Self::Sealed => HEADER_BYTES + SEALED_DIGEST_BYTES,
            Self::ExpirationFold => {
                HEADER_BYTES
                    + 2 * SEALED_DIGEST_BYTES
                    + FOLD_CHECKPOINT_BYTES
                    + SCOPE_FINGERPRINT_BYTES
            }
        }
    }
}

impl DocumentReplayContext {
    /// Encodes the context for atomic storage alongside its journal replay point.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let partition = self.scope.partition_id().as_bytes();
        let encoding = self.encoding();
        let length = match encoding {
            Encoding::ExpirationFold => encoding.header_bytes(),
            Encoding::Cut | Encoding::Sealed => encoding.header_bytes() + partition.len(),
        };
        let mut bytes = BytesMut::with_capacity(length);
        bytes.extend_from_slice(encoding.magic());
        bytes.put_u64_le(self.scope.generation().get());
        put_point(&mut bytes, self.base);
        bytes.put_u64_le(self.last_mutation_position.0);
        bytes.put_i64_le(self.committed_hlc_us);
        put_point(&mut bytes, self.expiration_entry);
        self.checkpoint.write(&mut bytes);
        if let Some(digest) = self.sealed_prefix_digest {
            bytes.extend_from_slice(&digest);
        }
        if let Some(fold) = self.expiration_fold {
            fold.checkpoint.write(&mut bytes);
            bytes.extend_from_slice(&fold.suffix_digest);
            bytes.extend_from_slice(&scope_fingerprint(&self.scope));
        } else {
            bytes.extend_from_slice(partition);
        }
        bytes.freeze()
    }

    pub(super) fn decode(
        mut bytes: &[u8],
        expected_scope: &ManifestScope,
    ) -> Result<Self, ReclaimedReplayError> {
        let encoding = Encoding::read(bytes)?;
        let header = encoding.header_bytes();
        let length_matches = match encoding {
            Encoding::Cut | Encoding::Sealed => {
                (header + 1..=MAX_LOG_REPLAY_CONTEXT_BYTES).contains(&bytes.len())
            }
            Encoding::ExpirationFold => bytes.len() == header,
        };
        if !length_matches {
            return Err(ReclaimedReplayError::Invalid("invalid context length"));
        }
        bytes.advance(MAGIC.len());
        let generation = NonZeroU64::new(bytes.get_u64_le())
            .ok_or(ReclaimedReplayError::Invalid("zero generation"))?;
        let base = read_point(&mut bytes);
        let last_mutation_position = LogPosition(bytes.get_u64_le());
        let committed_hlc_us = bytes.get_i64_le();
        let expiration_entry = read_point(&mut bytes);
        let checkpoint = FoldCheckpoint::read(&mut bytes)?;
        let sealed_prefix_digest =
            (!matches!(encoding, Encoding::Cut)).then(|| read_digest(&mut bytes));
        let expiration_fold = matches!(encoding, Encoding::ExpirationFold)
            .then(|| ExpirationFold::read(&mut bytes))
            .transpose()?;
        let scope = read_scope(encoding, generation, bytes, expected_scope)?;
        let mut context = Self::from_cut(
            scope,
            base,
            last_mutation_position,
            committed_hlc_us,
            expiration_entry,
            checkpoint,
        )?;
        context.sealed_prefix_digest = sealed_prefix_digest;
        if let Some(fold) = expiration_fold {
            context.pin_expiration_fold(fold)?;
        }
        Ok(context)
    }

    fn encoding(&self) -> Encoding {
        if self.expiration_fold.is_some() {
            Encoding::ExpirationFold
        } else if self.sealed_prefix_digest.is_some() {
            Encoding::Sealed
        } else {
            Encoding::Cut
        }
    }

    pub(super) fn pin_expiration_fold(
        &mut self,
        fold: ExpirationFold,
    ) -> Result<(), ReclaimedReplayError> {
        if self.sealed_prefix_digest.is_none() || fold.checkpoint.version <= self.checkpoint.version
        {
            return Err(ReclaimedReplayError::Invalid(
                "invalid expiration fold checkpoint",
            ));
        }
        self.expiration_fold = Some(fold);
        Ok(())
    }
}

fn read_scope(
    encoding: Encoding,
    generation: NonZeroU64,
    bytes: &[u8],
    expected: &ManifestScope,
) -> Result<ManifestScope, ReclaimedReplayError> {
    let identity_matches = match encoding {
        Encoding::Cut | Encoding::Sealed => bytes == expected.partition_id().as_bytes(),
        Encoding::ExpirationFold => bytes == scope_fingerprint(expected),
    };
    if generation != expected.generation() || !identity_matches {
        return Err(ReclaimedReplayError::Invalid(
            "context does not match the recovered partition scope",
        ));
    }
    Ok(expected.clone())
}

fn scope_fingerprint(scope: &ManifestScope) -> [u8; SCOPE_FINGERPRINT_BYTES] {
    let mut digest = Sha256::new();
    digest.update(b"stratadb document replay scope v1");
    digest.update(scope.generation().get().to_le_bytes());
    digest.update(scope.partition_id().as_bytes());
    digest.finalize().into()
}

impl ExpirationFold {
    fn read(bytes: &mut &[u8]) -> Result<Self, ReclaimedReplayError> {
        Ok(Self {
            checkpoint: FoldCheckpoint::read(bytes)?,
            suffix_digest: read_digest(bytes),
        })
    }
}

fn read_digest(bytes: &mut &[u8]) -> [u8; SEALED_DIGEST_BYTES] {
    let mut digest = [0; SEALED_DIGEST_BYTES];
    bytes.copy_to_slice(&mut digest);
    digest
}

impl FoldCheckpoint {
    fn read(bytes: &mut &[u8]) -> Result<Self, ReclaimedReplayError> {
        Ok(Self {
            version: NonZeroU64::new(bytes.get_u64_le())
                .ok_or(ReclaimedReplayError::Invalid("zero checkpoint version"))?,
            checksum: bytes.get_u32_le(),
        })
    }

    fn write(self, bytes: &mut BytesMut) {
        bytes.put_u64_le(self.version.get());
        bytes.put_u32_le(self.checksum);
    }
}

fn put_point(bytes: &mut BytesMut, point: LogPoint) {
    bytes.put_u64_le(point.position.0);
    bytes.put_u64_le(point.epoch.0);
}

fn read_point(bytes: &mut &[u8]) -> LogPoint {
    LogPoint {
        position: LogPosition(bytes.get_u64_le()),
        epoch: Epoch(bytes.get_u64_le()),
    }
}
