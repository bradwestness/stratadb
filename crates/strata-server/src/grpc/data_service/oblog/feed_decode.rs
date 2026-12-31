//! Stateless `CommittedOblogFrame` -> `FeedItem`/`FeedChange` decoding helpers.

use strata_node::catalog::FeedImagePolicy;
use strata_node::doc::{CommittedMutation, DeleteReason, DocLogRecord, DocumentVersion};
use strata_node::feed::{FeedChange, FeedChangeKind, FeedCursor, FeedItem};
use strata_node::oblog::CommittedOblogFrame;
use strata_node::repl::StleKind;

/// Decodes one committed stateless [`CommittedOblogFrame`] into ordered [`FeedChange`]s
/// with full `NewAndOld` before/after images (used by stateless `RestoreToPoint` and global
/// secondary index synchronization).
pub(crate) fn decode_oblog_frame_changes(
    partition_id: &str,
    frame: &CommittedOblogFrame,
) -> Vec<FeedChange> {
    if frame.kind != StleKind::Write {
        return Vec::new();
    }
    let Ok(record) = DocLogRecord::decode(&frame.payload) else {
        return Vec::new();
    };
    let cursor = FeedCursor {
        partition_id: partition_id.to_owned(),
        epoch: frame.epoch,
        position: frame.position,
    };
    let ver = DocumentVersion {
        epoch: frame.epoch,
        position: frame.position,
    };
    let mut out = Vec::with_capacity(record.mutations.len());
    for (idx, m) in record.mutations.into_iter().enumerate() {
        let op_index = u32::try_from(idx).unwrap_or(u32::MAX);
        if let Some(FeedItem::Change(ch)) = mutation_to_feed_item(
            m,
            FeedImagePolicy::NewAndOld,
            cursor.clone(),
            op_index,
            record.updated_at_micros,
            ver,
        ) {
            out.push(ch);
        }
    }
    out
}

pub(super) fn mutation_to_feed_item(
    m: CommittedMutation,
    feed_images: FeedImagePolicy,
    cursor: FeedCursor,
    op_index: u32,
    committed_at_micros: i64,
    ver: DocumentVersion,
) -> Option<FeedItem> {
    match m {
        CommittedMutation::Put {
            key,
            new_json,
            previous,
            expiry,
        } => {
            if strata_node::index::is_local_index_key(&key) {
                return None;
            }
            let previous_expiry = previous.as_ref().map_or_default(|p| p.expiry);
            let old_json = match feed_images {
                FeedImagePolicy::NewAndOld => previous.map(|p| p.json),
                FeedImagePolicy::New => None,
            };
            Some(FeedItem::Change(FeedChange {
                cursor,
                op_index,
                committed_at_micros,
                key,
                previous_expiry,
                kind: FeedChangeKind::Upsert {
                    new_json,
                    old_json,
                    version: ver,
                    expiry,
                },
            }))
        }
        CommittedMutation::Patch {
            key,
            new_json,
            previous,
            expiry,
        } => {
            if strata_node::index::is_local_index_key(&key) {
                return None;
            }
            let previous_expiry = previous.expiry;
            let old_json = match feed_images {
                FeedImagePolicy::NewAndOld => Some(previous.json),
                FeedImagePolicy::New => None,
            };
            Some(FeedItem::Change(FeedChange {
                cursor,
                op_index,
                committed_at_micros,
                key,
                previous_expiry,
                kind: FeedChangeKind::Upsert {
                    new_json,
                    old_json,
                    version: ver,
                    expiry,
                },
            }))
        }
        CommittedMutation::Delete {
            key,
            previous,
            reason,
        } => {
            if strata_node::index::is_local_index_key(&key) {
                return None;
            }
            Some(FeedItem::Change(FeedChange {
                cursor,
                op_index,
                committed_at_micros,
                key,
                previous_expiry: previous.expiry,
                kind: FeedChangeKind::Delete {
                    old_json: previous.json,
                    version: ver,
                    reason: if reason == DeleteReason::Expired {
                        DeleteReason::Expired
                    } else {
                        reason
                    },
                },
            }))
        }
        CommittedMutation::NoopDelete { .. } => None,
    }
}
