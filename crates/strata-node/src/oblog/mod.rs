//! Stateless object-store log (`object` and `memory-object` profiles, `specs/protocol.md` §6, `O1`).
//!
//! Reuses the unified Phase 2.1 [`SegmentUploader`] (`STSG`/`STFN` formats and
//! `gen-{g}/segments/{class}/{node_id}/{node_epoch}/{seq:012}.stsg` layout) with:
//! - Configurable idle-silent flush tick (`100 ms` default, tunable `25 ms`–`1000 ms`, zero `PUT`s when idle)
//! - Up to `4` parallel `16 MiB` in-flight `PutMode::Create` uploads
//! - Strict contiguous `seq` prefix commit visibility (gaps never hide acknowledged writes)
//! - First-gap `STFN` create-only fencing on takeover so deposed owners stop immediately (`I1`–`I4`).

mod cache;
mod follower;
mod handoff;
mod owner;
mod owner_frames;
mod read_index;
mod scan;
mod storage;
mod takeover;

pub use cache::{
    DEFAULT_OBLOG_FOLD_THRESHOLD_BYTES, DEFAULT_OBLOG_FOLD_THRESHOLD_ENTRIES,
    DEFAULT_OBLOG_MAX_CACHED_BYTES, DEFAULT_OBLOG_MAX_COMMITTED_FRAMES, OblogLruCache,
    OblogMemoryPolicy, OblogOverlayEntry,
};
pub use follower::{
    DEFAULT_MEMORY_OBJECT_FOLLOWERS, MAX_MEMORY_OBJECT_FOLLOWERS, OblogFollower, WarmDocument,
    select_oblog_takeover_order,
};
pub use handoff::{
    StatelessHandoffOutcome, execute_stateless_handoff, resume_same_incarnation_oblog,
    update_routing_partition_owner,
};
pub use owner::OblogOwner;
pub use owner_frames::PendingOblogCommit;
pub use read_index::CoalescedNodeEpochChecker;
pub use scan::scan_overlay_and_sst;
pub use storage::OblogExpirySweepReport;
pub use takeover::{OblogTakeoverOutcome, takeover_oblog_partition};

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_substrate::{Env, Epoch, LogPosition, ObjectPath, StoreError};
use thiserror::Error;

use crate::TierProfile;
use crate::archive::{
    ArchiveError, ArchivePartition, ArchiveReadError, FenceError, SegmentUploader, UploadError,
    UploadHandle, UploaderConfig,
};
use crate::coord::{CoordError, RetentionClass};
use crate::repl::{ReplError, StleKind};

/// Default economy-friendly idle-silent flush tick for stateless object-store logs (`100 ms`).
pub const DEFAULT_OBLOG_FLUSH_TICK: Duration = Duration::from_millis(100);

/// Minimum permitted stateless flush tick (`25 ms`).
pub const MIN_OBLOG_FLUSH_TICK: Duration = Duration::from_millis(25);

/// Maximum permitted stateless flush tick (`1000 ms`).
pub const MAX_OBLOG_FLUSH_TICK: Duration = Duration::from_secs(1);

/// Default maximum concurrent in-flight `16 MiB` segment puts (`4`).
pub const DEFAULT_OBLOG_MAX_IN_FLIGHT: usize = 4;

/// Configuration for a stateless `object` or `memory-object` [`SegmentUploader`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OblogConfig {
    pub flush_tick: Duration,
    pub max_in_flight: usize,
    pub retention_class: RetentionClass,
}

impl Default for OblogConfig {
    fn default() -> Self {
        Self {
            flush_tick: DEFAULT_OBLOG_FLUSH_TICK,
            max_in_flight: DEFAULT_OBLOG_MAX_IN_FLIGHT,
            retention_class: RetentionClass::Standard,
        }
    }
}

impl OblogConfig {
    /// Validates flush tick (`25 ms`–`1000 ms`) and `max_in_flight` (`1..=4`).
    pub fn validate(&self) -> Result<(), OblogError> {
        if !(MIN_OBLOG_FLUSH_TICK..=MAX_OBLOG_FLUSH_TICK).contains(&self.flush_tick)
            || !(1..=4).contains(&self.max_in_flight)
        {
            return Err(OblogError::InvalidConfig);
        }
        Ok(())
    }

    /// Constructs a unified Phase 2.1 [`SegmentUploader`] configured for stateless commits.
    pub fn spawn_uploader<E: Env>(
        &self,
        env: Arc<E>,
        generation: NonZeroU64,
        node_id: impl Into<String>,
        node_epoch: NonZeroU64,
        partition_id: Option<&str>,
    ) -> Result<(UploadHandle, SegmentUploader<E>), OblogError> {
        self.validate()?;
        let uploader_cfg = UploaderConfig {
            generation: generation.get(),
            retention_class: self.retention_class,
            node_id: node_id.into(),
            node_epoch: node_epoch.get(),
            flush_tick: self.flush_tick,
            max_in_flight: self.max_in_flight,
        };
        let pair = match partition_id {
            Some(pid) => {
                let partition = ArchivePartition::parse(pid)
                    .ok_or_else(|| OblogError::InvalidPartition(pid.to_owned()))?;
                match partition {
                    ArchivePartition::Canonical(_) => SegmentUploader::new(env, uploader_cfg)?,
                    scoped => SegmentUploader::new_for_partition(env, uploader_cfg, scoped)?,
                }
            }
            None => SegmentUploader::new(env, uploader_cfg)?,
        };
        Ok(pair)
    }
}

/// One committed `STLE` frame produced or replayed by a stateless `oblog` owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedOblogFrame {
    pub epoch: Epoch,
    pub position: LogPosition,
    pub kind: StleKind,
    pub hlc_us: u64,
    pub payload: Bytes,
    pub raw_stle: Bytes,
}

/// Errors returned by stateless `object`/`memory-object` ownership, commit, or takeover (`O1`).
#[derive(Debug, Error)]
pub enum OblogError {
    #[error("invalid oblog configuration: flush_tick must be 25–1000 ms and max_in_flight 1–4")]
    InvalidConfig,
    #[error("invalid tier profile {0:?} for stateless oblog engine")]
    InvalidProfile(TierProfile),
    #[error("invalid partition identifier {0:?}")]
    InvalidPartition(String),
    #[error("oblog epoch {0:?} is not yet activated")]
    NotActivated(Epoch),
    #[error("oblog owner was fenced or stepped down")]
    Fenced,
    #[error("oblog head CAS conflict while updating {0}")]
    HeadConflict(ObjectPath),
    #[error("oblog takeover sequence scan exhausted before placing first-gap fence")]
    FenceExhausted,
    #[error(transparent)]
    Upload(#[from] UploadError),
    #[error(transparent)]
    Archive(#[from] ArchiveError),
    #[error(transparent)]
    Read(#[from] ArchiveReadError),
    #[error(transparent)]
    Fence(#[from] FenceError),
    #[error(transparent)]
    Coord(#[from] CoordError),
    #[error(transparent)]
    Repl(#[from] ReplError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Fold(#[from] crate::doc::FoldError),
}

pub(super) fn require_stateless_profile(profile: TierProfile) -> Result<(), OblogError> {
    if matches!(profile, TierProfile::Object | TierProfile::MemoryObject) {
        Ok(())
    } else {
        Err(OblogError::InvalidProfile(profile))
    }
}
