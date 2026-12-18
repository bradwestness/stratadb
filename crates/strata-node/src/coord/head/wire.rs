//! Encodes coordination heads and fences writers unaware of persisted recovery evidence.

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
    history_checkpoint_crc32c: Option<u32>,
}

impl HeadWireFields {
    fn validate(&self, head: &PartitionHead) -> Result<(), CoordError> {
        if self.staged_a5_revision.is_some() != head.has_staged_a5_history() {
            return Err(CoordError::Codec(
                "invalid staged A5 head revision format".into(),
            ));
        }
        let checkpoint_marked = self.checkpoint_revision.is_some()
            || (self.staged_a5_revision.is_some() && head.history_checkpoint.is_some());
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
}

impl PartitionHead {
    /// Serializes this head record to JSON bytes after validating invariants and size bounds.
    pub fn to_json_bytes(&self) -> Result<Bytes, CoordError> {
        self.validate()?;
        let bytes = self.encode_wire()?;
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

    fn encode_wire(&self) -> Result<Vec<u8>, CoordError> {
        let revision_key = match (self.has_staged_a5_history(), &self.history_checkpoint) {
            (true, _) => "staged_a5_revision",
            (false, Some(_)) => "checkpoint_revision",
            (false, None) => {
                return serde_json::to_vec(self).map_err(|err| encode_head_error(&err));
            }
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
        if let Some(checkpoint) = &self.history_checkpoint {
            fields.insert(
                "history_checkpoint_crc32c".into(),
                self.history_checksum(checkpoint)?.into(),
            );
        }
        serde_json::to_vec(&fields).map_err(|err| encode_head_error(&err))
    }

    fn history_checksum(&self, checkpoint: &ObjectPath) -> Result<u32, CoordError> {
        let bytes = if let Some(epoch) = self.staged_a5_checkpoint_epoch {
            serde_json::to_vec(&(checkpoint, &self.owner_history, epoch))
        } else {
            serde_json::to_vec(&(checkpoint, &self.owner_history))
        }
        .map_err(|err| encode_head_error(&err))?;
        Ok(crc32c(&bytes))
    }

    /// Decodes and validates a JSON head record with bounded payload size.
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self, CoordError> {
        if bytes.len() > MAX_COORD_JSON_BYTES {
            return Err(CoordError::Codec(format!(
                "partition head exceeds {MAX_COORD_JSON_BYTES} bytes"
            )));
        }
        let head: Self = serde_json::from_slice(bytes)
            .map_err(|e| CoordError::Codec(format!("decode partition head: {e}")))?;
        let wire: HeadWireFields = serde_json::from_slice(bytes)
            .map_err(|e| CoordError::Codec(format!("decode head checkpoint fields: {e}")))?;
        head.validate().map_err(map_decode_validation_err)?;
        wire.validate(&head)?;
        Ok(head)
    }
}

fn encode_head_error(err: &serde_json::Error) -> CoordError {
    CoordError::Codec(format!("encode partition head: {err}"))
}

#[cfg(test)]
mod tests;
