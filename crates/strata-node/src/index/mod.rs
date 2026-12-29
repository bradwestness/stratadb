//! Synchronous local and asynchronous global secondary indexes (`I11`, `X1`,
//! `specs/client-behavior.md` §4, `specs/proto.md` §5).
//!
//! - **Local indexes** (`IndexScope::Local`) share the source keyspace's `group_depth` prefix and
//!   are updated atomically inside the same transaction-group `Batch` as the source document
//!   (`I11`), giving strongly consistent reads with zero async lag.
//! - **Global indexes** (`IndexScope::Global`) live in `{ks}.index.{index_name}`, build online via
//!   consistent `Snapshot` backfill plus change-feed tailing (`Building` -> `Active`), and verify
//!   fetched source documents against `source_version` (or re-extract on mismatch) with dead
//!   markers so stale index entries are never surfaced (`X1`).

mod extract;
mod global;
mod global_scan;
#[cfg(test)]
mod global_tests;
mod local;
mod local_ops;
#[cfg(test)]
mod tests;

use serde::{Deserialize, Serialize};
use strata_keys::KeyError;
use thiserror::Error;

use crate::catalog::{CatalogError, IndexDef, IndexState, KeyspaceSchema};
use crate::doc::{DocError, DocumentVersion};
use crate::feed::FeedError;

pub use extract::{
    LOCAL_INDEX_MARKER_PREFIX, SourceExpr, build_global_index_scan_pattern,
    build_local_index_scan_pattern, extract_index_key, extract_source_key_from_index_key,
    is_local_index_key, local_index_marker, parse_source_expr, tuple_is_local_index_key,
};
pub use global::{
    BackfillReport, IndexCheckpointDoc, apply_feed_change_to_global_index,
    backfill_global_index_from_snapshot, load_index_checkpoint, mark_index_entry_dead,
    mark_index_entry_dead_if_unchanged, save_index_checkpoint, upsert_index_entry_if_newer,
};
pub use global_scan::{
    CandidateVerification, GlobalIndexScanOptions, GlobalIndexScanResult, LiveCandidate,
    collect_live_candidates, scan_global_index, verify_fetched_candidate_doc,
};
pub use local::{
    LocalIndexScanOptions, LocalIndexScanPage, delete_with_local_indexes, put_with_local_indexes,
    scan_local_index, scan_local_index_page,
};
pub use local_ops::{
    backfill_local_index, backfill_local_index_page, batch_with_local_indexes,
    patch_with_local_indexes, purge_local_index_entries, purge_local_index_page,
};

/// Reported state when refusing an index scan (`specs/client-behavior.md` §4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueryableIndexState {
    Building,
    Dropping,
    Missing,
    Unknown,
}

/// Errors raised during secondary index extraction, maintenance, or query verification.
#[derive(Debug, Error)]
pub enum IndexError {
    #[error("index {index:?} is not queryable (state={state:?})")]
    IndexNotQueryable {
        index: String,
        state: QueryableIndexState,
    },
    #[error("invalid index source expression {expr:?}: {reason}")]
    InvalidSourceExpr { expr: String, reason: String },
    #[error("index {index:?} scope mismatch: expected {expected}")]
    ScopeMismatch {
        index: String,
        expected: &'static str,
    },
    #[error("malformed index entry: {0}")]
    MalformedEntry(String),
    #[error(transparent)]
    Key(#[from] KeyError),
    #[error(transparent)]
    Doc(#[from] DocError),
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Feed(#[from] FeedError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

/// JSON payload stored for each secondary index entry pointing back to the source document.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexEntryDoc {
    pub source_key_hex: String,
    #[serde(rename = "sourceEpoch")]
    pub source_epoch: u64,
    #[serde(rename = "sourcePosition")]
    pub source_position: u64,
    #[serde(default)]
    pub dead: bool,
}

impl IndexEntryDoc {
    /// Constructs an entry payload from a source key and [`DocumentVersion`].
    #[must_use]
    pub fn new(source_key_hex: String, version: DocumentVersion, dead: bool) -> Self {
        Self {
            source_key_hex,
            source_epoch: version.epoch.0,
            source_position: version.position.0,
            dead,
        }
    }

    /// Returns the recorded source [`DocumentVersion`].
    #[must_use]
    pub const fn source_version(&self) -> DocumentVersion {
        DocumentVersion {
            epoch: strata_substrate::Epoch(self.source_epoch),
            position: strata_substrate::LogPosition(self.source_position),
        }
    }
}

/// Checks whether `index_name` on `schema` may be queried, failing closed on `Missing`,
/// `Dropping`, and `Building` (unless `allow_partial == true`, `specs/client-behavior.md` §4).
pub fn check_index_queryable<'a>(
    schema: &'a KeyspaceSchema,
    index_name: &str,
    allow_partial: bool,
) -> Result<&'a IndexDef, IndexError> {
    let Some(idx) = schema.indexes.iter().find(|i| i.name == index_name) else {
        return Err(IndexError::IndexNotQueryable {
            index: index_name.to_owned(),
            state: QueryableIndexState::Missing,
        });
    };
    match idx.state {
        IndexState::Active => Ok(idx),
        IndexState::Building if allow_partial => Ok(idx),
        IndexState::Building => Err(IndexError::IndexNotQueryable {
            index: index_name.to_owned(),
            state: QueryableIndexState::Building,
        }),
        IndexState::Dropping => Err(IndexError::IndexNotQueryable {
            index: index_name.to_owned(),
            state: QueryableIndexState::Dropping,
        }),
    }
}

/// Fails closed on raw protobuf `IndexState` wire values (`0` = `UNSPECIFIED` or any unknown enum
/// is rejected even when `allow_partial == true`, `specs/proto.md` §1.1).
pub fn check_raw_index_state(
    index_name: &str,
    raw_state: i32,
    allow_partial: bool,
) -> Result<(), IndexError> {
    match raw_state {
        2 => Ok(()),
        1 if allow_partial => Ok(()),
        1 => Err(IndexError::IndexNotQueryable {
            index: index_name.to_owned(),
            state: QueryableIndexState::Building,
        }),
        3 => Err(IndexError::IndexNotQueryable {
            index: index_name.to_owned(),
            state: QueryableIndexState::Dropping,
        }),
        _ => Err(IndexError::IndexNotQueryable {
            index: index_name.to_owned(),
            state: QueryableIndexState::Unknown,
        }),
    }
}
