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
