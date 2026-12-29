//! Single-partition replicated log protocol: replica append/truncation (`A1`, `A2`),
//! owner group commit (`A3`, `A5`, `A6`), epoch recovery with barriers (`A4`), and
//! read-index reads (`I5`).

mod archive_commit;
mod codec;
mod degraded;
mod degraded_recovery;
pub(crate) use degraded_recovery::{verify_legacy_archive_barrier, verify_legacy_archive_startup};
pub mod error;
pub mod failover;
mod fenced_activation;
mod fenced_restore;
pub mod handoff;
pub mod hysteresis;
pub mod owner;
mod probe;
mod protected_takeover;
mod quorum;
mod quorum_recovery;
pub mod reconfig;
mod recovery_anchor;
pub(crate) use recovery_anchor::{
    ArchiveTrimRange, hash_entry as hash_recovery_entry, inspect_startup_claim_checkpoint,
    journal_digest, verify_archived_trim_prefix, verify_startup_claim_checkpoint,
    verify_startup_protected_cut,
};
pub mod regrow;
pub mod replica;
mod replica_log;
mod replica_replay;
pub mod rpc;
mod shared_a5;
pub mod shrink;
pub mod staged_authority;
mod stle;
mod transport;

pub use error::ReplError;
pub use failover::{
    FailoverOutcome, FencedTakeoverPlan, compute_archive_fence, takeover_and_activate,
    takeover_and_activate_from_archive,
};
pub use fenced_restore::ReplayBudgetExceeded;
pub use fenced_restore::{
    FencedRecoverySource, FencedRestoreError, FencedRestoreOutcome, restore_fenced_journal,
};
pub(crate) use fenced_restore::{
    MAX_FENCED_RESTORE_ENTRIES, MAX_PLANNED_RESTORE_SLOTS, PLANNED_RESTORE_PASSES, ReplayBudget,
};
pub use handoff::{DEFAULT_HANDOFF_CATCHUP_BUDGET, HandoffOutcome, execute_graceful_handoff};
pub use hysteresis::{
    DEFAULT_FLAP_BACKOFF_CAP, DEFAULT_FLAP_BACKOFF_STEP, DEFAULT_FLAP_BACKOFF_WINDOW,
    DEFAULT_PROMOTION_STABILITY, RegrowHysteresisConfig,
};
pub use owner::{JournalCutOwner, PartitionOwner};
pub use protected_takeover::{
    ProtectedArchiveTakeover, ProtectedTakeoverError, takeover_and_activate_protected,
    takeover_and_activate_protected_staged,
};
pub use reconfig::{
    CommitOutcome, DEFAULT_LEARNER_CATCHUP_LAG, DEFAULT_MAX_CATCHUP_CHUNKS_PER_TICK,
    DEFAULT_PEER_ACK_TIMEOUT, DEFAULT_PEER_RETRY_BACKOFF, DEFAULT_TARGET_RF, LearnerProgress,
    ReconfigAction, ReconfigPolicy,
};
pub use regrow::select_learner_candidate;
pub(crate) use replica::ReclaimedStartupCommit;
pub(crate) use replica::VerifiedLiveCut;
pub(crate) use replica::archive_slice::ArchiveReadLimit;
pub use replica::{ArchiveCommitProof, ReplicaState};
pub use rpc::{
    AppendRequest, AppendResponse, CommittedLogSlice, DegradedSegment, HeartbeatOutcome, LogRecord,
    MAX_ENTRIES_PER_RPC, MAX_LOG_RECORD_BYTES, MAX_REPL_RPC_BYTES, MAX_RPC_ENTRIES_WIRE_BYTES,
    METHOD_APPEND, METHOD_PROBE, METHOD_READ_INDEX, ProbeLog, ProbeRequest, ProbeResponse,
    ReadIndexRequest, ReadIndexResponse, decode_rpc, degraded_segment_path, encode_rpc,
    estimated_entry_wire_bytes,
};
pub use stle::{
    STLE_FLAG_STAGED_A5, STLE_FLAG_ZSTD, STLE_HEADER_LEN, STLE_MAGIC, STLE_TRAILER_LEN,
    STLE_VERSION_JOURNAL, STLE_VERSION_V1, StleFrame, StleHeader, StleKind, crc32c, decode_stle,
    decode_stle_header, encode_stle, journal_frame_header, stle_from_log_entry, stle_to_log_entry,
};
