//! Core storage, transport, and clock seams for StrataDB.
//!
//! Engine crates depend exclusively on this crate so they remain completely
//! decoupled from cloud SDKs, local filesystems, and ambient OS clocks/entropy.

mod listing;
pub mod memory;
mod put;
#[cfg(feature = "testkit")]
pub mod testkit;
pub mod traits;
pub mod types;

pub use listing::{
    ChildObjectListing, ChildObjectPage, ChildObjectPageBuilder, ChildObjectPageFuture,
};
pub use put::{PutAdmission, UnguardedPut};
pub use traits::{
    ChildPrefixPage, Clock, Env, LogDevice, ObjectStore, SharedPrimaryStore, Transport,
};
pub use types::{
    ByteRange, DurabilityClass, Epoch, LogEntry, LogError, LogPoint, LogPosition,
    LogRecoveryCheckpoint, LogReplayAnchor, LogReplayBase, LogReplayIncarnation, LogReplayPage,
    LogReplayView, MAX_LOG_REPLAY_CONTEXT_BYTES, MonoTime, Object, ObjectMeta, ObjectPath,
    PathError, PutMode, Redundancy, ReplicaMeta, StoreError, Stored, TransportError, VersionToken,
    WallTime,
};
