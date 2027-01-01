//! Object-store coordination: node liveness, epoch-fenced partition head records,
//! storm guard, and preference-staggered fenced takeover.

mod archive_discovery;
mod boot_incarnation;
pub mod error;
pub mod head;
mod head_retirement;
pub(crate) mod head_store;
mod head_transitions;
mod journal_cut;
pub mod liveness;
mod liveness_state;
mod liveness_tracker;
pub mod metadata;
mod owner_history;
pub mod split_meta;
pub mod storm_guard;
pub mod takeover;

pub use archive_discovery::{
    ARCHIVE_DISCOVERY_BATCH_SIZE, ArchiveDiscoveryBatch, ArchiveDiscoveryIssue, ArchiveTakeoverScan,
};
pub use boot_incarnation::reserve_boot_incarnation;
pub use error::CoordError;
pub use head::{
    ArchiveFenceRef, HeadCasOutcome, MAX_FRESH_MEMBERS, MAX_LEARNERS, MAX_OWNER_HISTORY,
    MAX_REPLICAS, MAX_STANDBY, PartitionHead, PrevQuorumRef, archive_fence_path, cas_update_head,
    create_head, head_path, load_head,
};
pub(crate) use head_retirement::reserve_stream_fence;
pub use head_store::load_head_for_readback;
pub(crate) use journal_cut::pin_verified_quorum_journal_cut;
pub(crate) use journal_cut::pin_verified_staged_journal_cut;
pub use journal_cut::{ArchivedJournalCutBoundary, pin_archived_journal_cut};
pub(crate) use journal_cut::{cut_scope, fence_cut_pin, load_unreserved_cut_head};
pub use liveness::{
    DEFAULT_LIVENESS_EXPIRY, LivenessRecord, LivenessRenewer, LivenessTracker, ObservedPeer,
    liveness_path, read_previous_liveness_incarnation,
};
pub(crate) use liveness_state::retire_node_incarnation;
pub(crate) use liveness_tracker::BootRetirement;
pub use metadata::{
    A5ArchiveMode, FreshMember, KeyRangeHex, MAX_FOLLOWERS, MAX_OWNED_LIST_LEN, NodeCapabilities,
    OwnerHistoryEntry, PartitionState, RetentionClass, TierProfile, cap_owned_partition_list,
    monotonic_timestamp_ms,
};
pub(crate) use owner_history::{OwnerHistoryCursor, load_owner_history_entry_with_mode};
pub use owner_history::{load_a5_commit, load_owner_history_entry};
pub use split_meta::{SplitIntent, SplitLineage, SplitResultMeta};
pub use storm_guard::{StormGuard, StormGuardConfig};
pub use takeover::{
    DEFAULT_BASE_STAGGER, TakeoverOutcome, attempt_takeover, fence_local_promised_epoch,
    place_archive_fence, stagger_delay_for,
};
