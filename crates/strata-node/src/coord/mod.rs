//! Object-store coordination: node liveness, epoch-fenced partition head records,
//! storm guard, and preference-staggered fenced takeover.

pub mod error;
pub mod head;
mod head_store;
pub mod liveness;
pub mod storm_guard;
pub mod takeover;

pub use error::CoordError;
pub use head::{
    ArchiveFenceRef, HeadCasOutcome, MAX_LEARNERS, MAX_OWNER_HISTORY, MAX_REPLICAS, PartitionHead,
    PrevQuorumRef, archive_fence_path, cas_update_head, create_head, head_path, load_head,
};
pub use liveness::{
    DEFAULT_LIVENESS_EXPIRY, LivenessRecord, LivenessRenewer, LivenessTracker, ObservedPeer,
    liveness_path,
};
pub use storm_guard::{StormGuard, StormGuardConfig};
pub use takeover::{
    DEFAULT_BASE_STAGGER, TakeoverOutcome, attempt_takeover, fence_local_promised_epoch,
    place_archive_fence, stagger_delay_for,
};
