//! Disaster recovery (DR) cross-region/cross-cloud dual-upload mirroring (`specs/formats.md` §5.4)
//! and in-place live tier-profile migrations (`R1`, `specs/protocol.md` §6.4).

mod materialize;
pub mod mirror;
pub mod orchestrator;
mod orchestrator_io;
#[cfg(test)]
mod orchestrator_tests;
pub mod profile_switch;
pub mod replica;
mod replica_delta;
mod replica_query;
mod replica_replay;
#[cfg(test)]
mod replica_tests;
pub mod state;
#[cfg(test)]
mod tests;
pub mod witness;
mod witness_takeover;
#[cfg(test)]
mod witness_tests;

use strata_substrate::StoreError;
use thiserror::Error;

use crate::TierProfile;
use crate::coord::CoordError;
use crate::doc::{DocError, FoldError};
use crate::ops::OpsError;
use crate::repl::ReplError;
use crate::sst::manifest::ManifestError;

pub use mirror::{
    DualUploadMirror, MAX_MIRROR_QUEUE, MirrorFlushReport, MirrorItem, MirrorStats,
    should_mirror_path, versioned_access_mirror_path, versioned_head_mirror_path,
    versioned_schema_mirror_path,
};
pub use orchestrator::{
    FreezeRegionReport, PromoteRegionReport, PromoteRegionRequest, SwitchoverReport,
    SwitchoverRequest, execute_switchover, freeze_region, promote_region,
};
pub use orchestrator_io::drain_primary_to_standby;
pub use profile_switch::{
    ProfileSwitchCrashPoint, ProfileSwitchPlan, ProfileSwitchResult, execute_profile_switch,
    execute_stateless_profile_switch, find_profile_seal, plan_profile_switch,
    roll_forward_profile_switch, validate_profile_prerequisites,
};
pub use replica::{
    ReplicaSyncReport, StandbyReadReplica, StandbyReplicaConfig, StandbyReplicaStatus,
};
pub use replica_delta::{ReplicaDelta, ReplicaSyncCursor};
pub use state::{
    CLUSTER_GENERATION_PATH, ClusterGenerationMarker, DR_STATE_PATH, RegionDrState, RegionState,
    advance_cluster_generation, load_cluster_generation, load_region_dr_state,
    save_region_dr_state_cas,
};
pub use witness::{
    DR_WITNESS_LEASE_PATH, WitnessLease, WitnessLeaseConfig, WitnessLeaseGuard,
    WitnessLeaseSnapshot, WitnessRenewOutcome, WitnessStandbyObserver, WitnessTakeoverOutcome,
    WitnessTakeoverRequest, load_witness_lease, load_witness_lease_snapshot,
    try_takeover_expired_witness_lease,
};

/// Errors raised by DR mirroring and live tier-profile migrations.
#[derive(Debug, Error)]
pub enum DrError {
    #[error(
        "PROFILE_PREREQUISITES: cannot migrate to {target_profile:?} (RF={target_rf}): {reason}"
    )]
    ProfilePrerequisites {
        target_profile: TierProfile,
        target_rf: u8,
        reason: String,
    },
    #[error("partition {partition_id:?} is already on profile {profile:?}")]
    AlreadyOnProfile {
        partition_id: String,
        profile: TierProfile,
    },
    #[error("profile switch paused/aborted at crash point {0:?}")]
    SimulatedCrash(ProfileSwitchCrashPoint),
    #[error("mirror queue capacity ({MAX_MIRROR_QUEUE}) exceeded")]
    MirrorQueueFull,
    #[error("invalid DR object path: {0}")]
    InvalidPath(String),
    #[error("CAS conflict while updating head for partition {0:?}")]
    HeadCasConflict(String),
    #[error(
        "REPLICA_STALE: standby replica lag ({lag_ms} ms) exceeds requested bound ({max_staleness_ms} ms)"
    )]
    ReplicaStale { lag_ms: u64, max_staleness_ms: u64 },
    #[error("READ_ONLY_REPLICA: standby read replica does not accept writes or linearizable reads")]
    ReadOnlyReplica { active_region_hint: Option<String> },
    #[error("REGION_FROZEN: region {region_id:?} is frozen and does not accept writes")]
    RegionFrozen {
        region_id: String,
        active_region_hint: Option<String>,
    },
    #[error("DR orchestration error: {0}")]
    InvalidOrchestration(String),
    #[error("DR mirror drain incomplete: {pending} pending, {failed} failed")]
    MirrorDrainIncomplete { pending: usize, failed: usize },
    #[error("DR generation conflict: current generation {current} >= requested {requested}")]
    GenerationConflict { current: u64, requested: u64 },
    #[error(transparent)]
    Ops(#[from] OpsError),
    #[error(transparent)]
    Coord(#[from] CoordError),
    #[error(transparent)]
    Repl(#[from] ReplError),
    #[error(transparent)]
    Doc(#[from] DocError),
    #[error(transparent)]
    Fold(#[from] FoldError),
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    #[error(transparent)]
    Oblog(#[from] crate::oblog::OblogError),
    #[error(transparent)]
    Store(#[from] StoreError),
}
