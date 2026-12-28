//! Decentralized cluster operations: zero-seed peer discovery via object-store liveness,
//! zone-diverse RF-1/RF-2/RF-3 placement, relaxed same-zone regrow, load rebalancing, and
//! auto-split triggers (`docs/operations.md`, `specs/formats.md` §5).

pub mod discovery;
pub mod placement;
#[cfg(test)]
mod tests;

use strata_substrate::StoreError;
use thiserror::Error;

use crate::coord::CoordError;

pub use discovery::{DiscoveredPeer, PeerDiscovery};
pub use placement::{
    AutoSplitPolicy, AutoSplitTrigger, DEFAULT_AUTO_SPLIT_COOLDOWN_MS,
    DEFAULT_AUTO_SPLIT_MAX_BYTES, DEFAULT_AUTO_SPLIT_MAX_SSTS, PartitionLoad, PlacementDecision,
    PlacementPolicy, RebalancePlan, RebalanceReason, plan_initial_placement, plan_rebalance,
    plan_regrow_candidate, should_auto_split,
};

/// Errors raised by decentralized cluster operations and placement planning.
#[derive(Debug, Error)]
pub enum OpsError {
    #[error("insufficient eligible nodes for RF={target_rf} ({reason})")]
    InsufficientNodes { target_rf: u8, reason: String },
    #[error("invalid replication factor {0} (must be 1..=3)")]
    InvalidReplicationFactor(u8),
    #[error(transparent)]
    Coord(#[from] CoordError),
    #[error(transparent)]
    Store(#[from] StoreError),
}
