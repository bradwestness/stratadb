//! Deterministic simulation harness for StrataDB.
//!
//! Links only `strata-substrate`, `strata-keys`, and `strata-node` — never
//! `strata-host`, `strata-cloud`, or real network/disk I/O.

pub mod clock;
pub mod cluster;
pub mod faults;
pub mod history;
pub mod invariants;
pub mod log_device;
pub mod object_store;
pub mod transport;

pub use clock::{SimClock, SimWorldClock};
pub use cluster::{SimCluster, SimEnv, SimNodeHandle, boot_sim_node};
pub use faults::{
    FailureArtifact, FaultEvent, FaultSchedule, ScheduledFault, SimProfile, SimTrace, TraceEvent,
};
pub use history::{CommittedRecord, HistoryOracle, ReadObservation};
pub use invariants::{
    EpochConfig, InvariantId, InvariantViolation, LivenessOracle, MutationOracle, ProtocolOracle,
};
pub use log_device::{LogFaults, SimLogDevice, SimLogStats};
pub use object_store::{NodeObjectStore, ObjectStoreFaults, SharedSimStore, SimObjectStore};
pub use transport::{NetworkFaults, PeerHandler, PeerResponseFuture, SimNetwork, SimTransport};

/// Returns the deterministic seed list for simulation tests, honoring `STRATA_SIM_SEED`
/// (single `u64` or comma-separated list) for exact failure replay.
#[must_use]
pub fn sim_seeds(default_seeds: &[u64]) -> Vec<u64> {
    if let Ok(raw) = std::env::var("STRATA_SIM_SEED") {
        let parsed: Vec<u64> = raw
            .split(',')
            .filter_map(|s| s.trim().parse::<u64>().ok())
            .collect();
        if !parsed.is_empty() {
            return parsed;
        }
    }
    default_seeds.to_vec()
}
