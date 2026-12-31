//! Decentralized cluster operations: zero-seed peer discovery via object-store liveness,
//! zone-diverse RF-1/RF-2/RF-3 placement, relaxed same-zone regrow, load rebalancing,
//! auto-split triggers, rolling-upgrade gate, operator admin actions, and immutable audit log
//! (`docs/operations.md`, `specs/formats.md` §5).

pub mod admin;
#[cfg(test)]
mod admin_tests;
pub mod audit;
pub mod discovery;
pub mod pitr;
#[cfg(test)]
mod pitr_tests;
pub mod placement;
pub mod restore;
#[cfg(test)]
mod tests;

use strata_substrate::StoreError;
use thiserror::Error;

use crate::coord::CoordError;
use crate::doc::DocError;
use crate::sst::manifest::ManifestError;

pub use admin::{
    ScrubReport, UnsafeRecoverReport, UpgradeGate, is_automation_paused, load_upgrade_gate,
    scrub_partition, set_upgrade_gate, unsafe_recover_head, upgrade_gate_path,
};
pub use audit::{
    AuditAction, AuditActor, AuditRecord, MAX_AUDIT_RECORD_BYTES, audit_day_string,
    audit_record_path, list_audit_records, write_audit_record,
};
pub use discovery::{DiscoveredPeer, PeerDiscovery};
pub use pitr::restore_changes_to_oblog_point;
pub use placement::{
    AutoSplitPolicy, AutoSplitTrigger, DEFAULT_AUTO_SPLIT_COOLDOWN_MS,
    DEFAULT_AUTO_SPLIT_HOT_DURATION_MS, DEFAULT_AUTO_SPLIT_MAX_BYTES, DEFAULT_AUTO_SPLIT_MAX_SSTS,
    DEFAULT_AUTO_SPLIT_MAX_WRITE_QPS, PartitionLoad, PlacementDecision, PlacementPolicy,
    RebalancePlan, RebalanceReason, plan_initial_placement, plan_rebalance,
    plan_rebalance_with_replica_constraint, plan_regrow_candidate, should_auto_split,
};
pub use restore::{
    RestoreClusterReport, RestorePointReport, restore_changes_to_point,
    restore_cluster_from_secondary, restore_to_point,
};

/// Errors raised by decentralized cluster operations, placement planning, and admin actions.
#[derive(Debug, Error)]
pub enum OpsError {
    #[error("insufficient eligible nodes for RF={target_rf} ({reason})")]
    InsufficientNodes { target_rf: u8, reason: String },
    #[error("invalid replication factor {0} (must be 1..=3)")]
    InvalidReplicationFactor(u8),
    #[error("invalid operator argument: {0}")]
    InvalidArgument(String),
    #[error("operator codec error: {0}")]
    Codec(String),
    #[error("CAS conflict updating partition head {0:?}")]
    HeadCasConflict(String),
    #[error(transparent)]
    Coord(#[from] CoordError),
    #[error(transparent)]
    Doc(#[from] DocError),
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    #[error(transparent)]
    Store(#[from] StoreError),
}
