//! Zero-I/O decoding of committed [`LogEntry`] records into change-feed items (`I8`, `I14`).

use strata_substrate::LogEntry;

use crate::catalog::FeedImagePolicy;
use crate::doc::{CommittedMutation, DocLogRecord, DocumentExpiry, DocumentVersion};
use crate::repl::LogRecord;

use super::{FeedChange, FeedChangeKind, FeedCursor, FeedError, LineageEvent};

/// Decoded change-feed effect of one committed [`LogEntry`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DecodedFeedEntry {
    /// Zero or more document changes from a committed `LogRecord::Data` entry.
    Changes(Vec<FeedChange>),
    /// Terminal split marker emitted strictly after all parent mutations `<= seal_position`.
    Sealed(LineageEvent),
    /// Control entry (activation barrier, split-child barrier, noop) advancing position only.
    Control,
}

/// Decodes one committed [`LogEntry`] into its change-feed items, honoring `feed_images`
/// while always preserving exact delete before-images (`I14`).
pub fn decode_log_entry(
    partition_id: &str,
    entry: &LogEntry,
    feed_images: FeedImagePolicy,
) -> Result<DecodedFeedEntry, FeedError> {
    let record = LogRecord::decode(&entry.payload).map_err(|e| {
        FeedError::Codec(format!("decode LogRecord at pos {}: {e}", entry.position.0))
    })?;
    match record {
        LogRecord::Data { payload } => {
            let doc_rec = DocLogRecord::decode(&payload).map_err(|e| {
                FeedError::Codec(format!(
                    "decode DocLogRecord at pos {}: {e}",
                    entry.position.0
                ))
            })?;
            let changes = decode_doc_record(partition_id, entry, &doc_rec, feed_images);
            Ok(DecodedFeedEntry::Changes(changes))
        }
        LogRecord::Seal {
            split_key,
            left_child_id,
            right_child_id,
            ..
        } => Ok(DecodedFeedEntry::Sealed(LineageEvent {
            partition_id: partition_id.to_owned(),
            seal_position: entry.position,
            split_key,
            child_partition_ids: vec![left_child_id, right_child_id],
        })),
        LogRecord::Barrier { .. }
        | LogRecord::SplitChildBarrier { .. }
        | LogRecord::ProfileSeal { .. } => Ok(DecodedFeedEntry::Control),
    }
}

fn decode_doc_record(
    partition_id: &str,
    entry: &LogEntry,
    doc_rec: &DocLogRecord,
    feed_images: FeedImagePolicy,
) -> Vec<FeedChange> {
    let include_old_on_upsert = matches!(feed_images, FeedImagePolicy::NewAndOld);
    let version = DocumentVersion {
        epoch: entry.epoch,
        position: entry.position,
    };
    let mut out = Vec::with_capacity(doc_rec.mutations.len());
    for (idx, mutation) in doc_rec.mutations.iter().enumerate() {
        let op_index = u32::try_from(idx).unwrap_or(u32::MAX);
        let cursor = FeedCursor {
            partition_id: partition_id.to_owned(),
            epoch: entry.epoch,
            position: entry.position,
        };
        let Some((key, kind, previous_expiry)) =
            map_mutation(mutation, version, include_old_on_upsert)
        else {
            continue;
        };
        if crate::index::is_local_index_key(&key) {
            continue;
        }
        out.push(FeedChange {
            cursor,
            op_index,
            key,
            committed_at_micros: doc_rec.updated_at_micros,
            previous_expiry,
            kind,
        });
    }
    out
}

fn map_mutation(
    mutation: &CommittedMutation,
    version: DocumentVersion,
    include_old_on_upsert: bool,
) -> Option<(bytes::Bytes, FeedChangeKind, DocumentExpiry)> {
    match mutation {
        CommittedMutation::Put {
            key,
            new_json,
            previous,
            expiry,
        } => {
            let old_json = include_old_on_upsert
                .then(|| previous.as_ref().map(|p| p.json.clone()))
                .flatten();
            let previous_expiry = previous
                .as_ref()
                .map_or(DocumentExpiry::NEVER, |p| p.expiry);
            Some((
                key.clone(),
                FeedChangeKind::Upsert {
                    old_json,
                    new_json: new_json.clone(),
                    version,
                    expiry: *expiry,
                },
                previous_expiry,
            ))
        }
        CommittedMutation::Patch {
            key,
            new_json,
            previous,
            expiry,
        } => {
            let old_json = include_old_on_upsert.then(|| previous.json.clone());
            Some((
                key.clone(),
                FeedChangeKind::Upsert {
                    old_json,
                    new_json: new_json.clone(),
                    version,
                    expiry: *expiry,
                },
                previous.expiry,
            ))
        }
        CommittedMutation::Delete {
            key,
            previous,
            reason,
        } => Some((
            key.clone(),
            FeedChangeKind::Delete {
                old_json: previous.json.clone(),
                version,
                reason: *reason,
            },
            previous.expiry,
        )),
        CommittedMutation::NoopDelete { .. } => None,
    }
}
