//! Encodes coordination heads and fences writers unaware of persisted recovery evidence.

use std::num::NonZeroU64;

use bytes::Bytes;
use serde::Deserialize;
use strata_substrate::ObjectPath;

use crate::repl::crc32c;

use super::super::error::{CoordError, MAX_COORD_JSON_BYTES, map_decode_validation_err};
use super::{A5ArchiveMode, PartitionHead};

#[derive(Deserialize)]
struct HeadWireFields {
    #[serde(alias = "retirement_checkpoint_revision")]
    checkpoint_revision: Option<u64>,
    #[serde(alias = "retirement_staged_a5_revision")]
    staged_a5_revision: Option<u64>,
    #[serde(alias = "retirement_shared_a5_revision")]
    shared_a5_revision: Option<u64>,
    history_checkpoint_crc32c: Option<u32>,
    #[serde(alias = "retirement_journal_cut_revision")]
    journal_cut_revision: Option<u64>,
    journal_cut_crc32c: Option<u32>,
    journal_cut_fence_revision: Option<u64>,
    journal_cut_fence_serial: Option<NonZeroU64>,
    journal_cut_fence_crc32c: Option<u32>,
}

impl HeadWireFields {
    fn validate(&self, head: &PartitionHead) -> Result<(), CoordError> {
        let shared = head.shared_a5_since_epoch.is_some();
        let recovery_marked =
            self.journal_cut_revision.is_some() || self.journal_cut_fence_revision.is_some();
        self.validate_journal_cut(head)?;
        if !recovery_marked
            && (self.shared_a5_revision.is_some() != shared
                || self.staged_a5_revision.is_some() != (!shared && head.has_staged_a5_history()))
        {
            return Err(CoordError::Codec("invalid A5 head revision format".into()));
        }
        let checkpoint_marked = self.checkpoint_revision.is_some()
            || ((recovery_marked || shared || self.staged_a5_revision.is_some())
                && head.history_checkpoint.is_some());
        match (
            checkpoint_marked,
            self.history_checkpoint_crc32c,
            head.history_checkpoint.as_ref(),
        ) {
            (false, None, None) => Ok(()),
            (true, Some(checksum), Some(path)) => {
                if checksum != head.history_checksum(path)? {
                    return Err(CoordError::Codec(
                        "head owner history checkpoint checksum mismatch".into(),
                    ));
                }
                Ok(())
            }
            _ => Err(CoordError::Codec(
                "checkpointed head requires checkpoint_revision, history_checkpoint and history_checkpoint_crc32c".into(),
            )),
        }
    }

    fn validate_journal_cut(&self, head: &PartitionHead) -> Result<(), CoordError> {
        let expected = head.journal_cut_checksum()?;
        if self.journal_cut_crc32c == expected
            && (self.journal_cut_fence_revision.is_some()
                || self.journal_cut_revision.is_some() == expected.is_some())
        {
            return Ok(());
        }
        Err(CoordError::Codec(
            "invalid head journal cut reference or checksum".into(),
        ))
    }

    fn validate_fence_serial(
        &self,
        head: &PartitionHead,
    ) -> Result<Option<NonZeroU64>, CoordError> {
        match (
            self.journal_cut_fence_revision,
            self.journal_cut_fence_serial,
            self.journal_cut_fence_crc32c,
        ) {
            (None, None, None) => Ok(None),
            (Some(_), Some(serial), Some(checksum))
                if checksum == head.fence_serial_checksum(serial)? =>
            {
                Ok(Some(serial))
            }
            _ => Err(CoordError::Codec(
                "invalid head journal cut fence serial or checksum".into(),
            )),
        }
    }
}

impl PartitionHead {
    /// Serializes this head record to JSON bytes after validating invariants and size bounds.
    pub fn to_json_bytes(&self) -> Result<Bytes, CoordError> {
        self.encode_with_fence_serial(None)
    }

    pub(in crate::coord) fn encode_with_fence_serial(
        &self,
        serial: Option<NonZeroU64>,
    ) -> Result<Bytes, CoordError> {
        self.validate()?;
        let bytes = self.encode_wire(serial)?;
        if bytes.len() > MAX_COORD_JSON_BYTES {
            return Err(CoordError::Codec(format!(
                "partition head exceeds {MAX_COORD_JSON_BYTES} bytes"
            )));
        }
        Ok(Bytes::from(bytes))
    }

    fn has_staged_a5_history(&self) -> bool {
        self.staged_a5_checkpoint_epoch.is_some()
            || self
                .owner_history
                .values()
                .any(|entry| entry.a5_archive_mode == A5ArchiveMode::Staged)
    }

    fn encode_wire(&self, serial: Option<NonZeroU64>) -> Result<Vec<u8>, CoordError> {
        let revision_key = if serial.is_some() {
            "journal_cut_fence_revision"
        } else if self.archived_journal_cut.is_some() {
            "journal_cut_revision"
        } else if self.shared_a5_since_epoch.is_some() {
            "shared_a5_revision"
        } else if self.has_staged_a5_history() {
            "staged_a5_revision"
        } else if self.history_checkpoint.is_some() {
            "checkpoint_revision"
        } else {
            return serde_json::to_vec(self).map_err(|err| encode_head_error(&err));
        };
        let serde_json::Value::Object(mut fields) =
            serde_json::to_value(self).map_err(|err| encode_head_error(&err))?
        else {
            return Err(CoordError::Codec(
                "partition head must encode as an object".into(),
            ));
        };
        // A reader must understand the persisted recovery evidence before obtaining its CAS token.
        fields.remove("revision");
        fields.insert(revision_key.into(), self.revision.into());
        if let Some(serial) = serial {
            fields.insert("journal_cut_fence_serial".into(), serial.get().into());
            fields.insert(
                "journal_cut_fence_crc32c".into(),
                self.fence_serial_checksum(serial)?.into(),
            );
        }
        if let Some(checkpoint) = &self.history_checkpoint {
            fields.insert(
                "history_checkpoint_crc32c".into(),
                self.history_checksum(checkpoint)?.into(),
            );
        }
        if let Some(checksum) = self.journal_cut_checksum()? {
            fields.insert("journal_cut_crc32c".into(), checksum.into());
        }
        serde_json::to_vec(&fields).map_err(|err| encode_head_error(&err))
    }

    fn fence_serial_checksum(&self, serial: NonZeroU64) -> Result<u32, CoordError> {
        // The fence revision spelling replaces every recovery-specific spelling.
        // Bind their evidence so omitted fields cannot change which checks apply.
        let bytes = serde_json::to_vec(&(
            self.generation,
            &self.partition_id,
            self.revision,
            self.shared_a5_since_epoch,
            self.has_staged_a5_history(),
            &self.history_checkpoint,
            self.archived_journal_cut(),
            serial,
        ))
        .map_err(|err| encode_head_error(&err))?;
        Ok(crc32c(&bytes))
    }

    fn journal_cut_checksum(&self) -> Result<Option<u32>, CoordError> {
        self.archived_journal_cut()
            .map(|cut| {
                serde_json::to_vec(&(
                    self.generation,
                    &self.partition_id,
                    self.shared_a5_since_epoch,
                    self.has_staged_a5_history(),
                    &self.history_checkpoint,
                    cut,
                ))
                .map(|bytes| crc32c(&bytes))
                .map_err(|err| encode_head_error(&err))
            })
            .transpose()
    }

    fn history_checksum(&self, checkpoint: &ObjectPath) -> Result<u32, CoordError> {
        let bytes = if let Some(shared) = self.shared_a5_since_epoch {
            serde_json::to_vec(&(
                checkpoint,
                &self.owner_history,
                self.staged_a5_checkpoint_epoch,
                shared,
            ))
        } else if let Some(epoch) = self.staged_a5_checkpoint_epoch {
            serde_json::to_vec(&(checkpoint, &self.owner_history, epoch))
        } else {
            serde_json::to_vec(&(checkpoint, &self.owner_history))
        }
        .map_err(|err| encode_head_error(&err))?;
        Ok(crc32c(&bytes))
    }

    /// Decodes and validates a JSON head record with bounded payload size.
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self, CoordError> {
        Self::decode_with_fence_serial(bytes).map(|(head, _)| head)
    }

    pub(in crate::coord) fn decode_with_fence_serial(
        bytes: &[u8],
    ) -> Result<(Self, Option<NonZeroU64>), CoordError> {
        if bytes.len() > MAX_COORD_JSON_BYTES {
            return Err(CoordError::Codec(format!(
                "partition head exceeds {MAX_COORD_JSON_BYTES} bytes"
            )));
        }
        let head: Self = serde_json::from_slice(bytes)
            .map_err(|e| CoordError::Codec(format!("decode partition head: {e}")))?;
        let wire: HeadWireFields = serde_json::from_slice(bytes)
            .map_err(|e| CoordError::Codec(format!("decode head wire fields: {e}")))?;
        head.validate().map_err(map_decode_validation_err)?;
        wire.validate(&head)?;
        let serial = wire.validate_fence_serial(&head)?;
        Ok((head, serial))
    }
}

fn encode_head_error(err: &serde_json::Error) -> CoordError {
    CoordError::Codec(format!("encode partition head: {err}"))
}

#[cfg(test)]
mod tests;
