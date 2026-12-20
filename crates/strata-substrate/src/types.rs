//! Shared domain types for all substrate seams.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Validated, portable, relative object path (`segment/segment/...`).
///
/// Paths avoid leading/trailing slashes, empty segments, and path traversal (`..`)
/// so every object store (`s3`, `azure-blob`, `gcs`, `filesystem`, `memory`) sees
/// identical lexicographical ordering.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct ObjectPath(String);

/// Error returned when constructing an invalid [`ObjectPath`].
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PathError {
    #[error("object path must not be empty")]
    Empty,
    #[error("object path must not start or end with '/' or contain empty segments: {0:?}")]
    InvalidSlash(String),
    #[error("object path must not contain '.' or '..' segments: {0:?}")]
    Traversal(String),
    #[error("object path contains disallowed character {ch:?} in {path:?}")]
    InvalidChar { ch: char, path: String },
}

impl ObjectPath {
    /// Parses and validates a relative object path.
    pub fn parse(raw: impl Into<String>) -> Result<Self, PathError> {
        let path = raw.into();
        if path.is_empty() {
            return Err(PathError::Empty);
        }
        if path.starts_with('/') || path.ends_with('/') {
            return Err(PathError::InvalidSlash(path));
        }
        for segment in path.split('/') {
            if segment.is_empty() {
                return Err(PathError::InvalidSlash(path));
            }
            if segment == "." || segment == ".." {
                return Err(PathError::Traversal(path));
            }
            for ch in segment.chars() {
                if !matches!(ch, 'a'..='z' | 'A'..='Z' | '0'..='9' | '-' | '_' | '.') {
                    return Err(PathError::InvalidChar { ch, path });
                }
            }
        }
        Ok(Self(path))
    }

    /// Returns the raw slash-delimited path string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Joins a child path segment onto this path.
    pub fn child(&self, segment: &str) -> Result<Self, PathError> {
        Self::parse(format!("{}/{segment}", self.0))
    }

    /// Checks whether this path is an immediate child of `prefix`.
    #[must_use]
    pub fn is_direct_child_of(&self, prefix: &Self) -> bool {
        self.0
            .rsplit_once('/')
            .is_some_and(|(parent, _)| parent == prefix.as_str())
    }
}

impl TryFrom<String> for ObjectPath {
    type Error = PathError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl fmt::Display for ObjectPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Opaque object version token (e.g. S3/Azure ETag, GCS generation, or FS CAS counter).
///
/// Compared strictly for equality; engine code never parses provider-specific syntax.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct VersionToken(String);

impl VersionToken {
    /// Creates an opaque version token.
    #[must_use]
    pub fn new(raw: impl Into<String>) -> Self {
        Self(raw.into())
    }

    /// Returns the opaque string value.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for VersionToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Conditional write mode for [`crate::ObjectStore::put`].
///
/// StrataDB never performs blind overwrites on protocol paths.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PutMode {
    /// Succeed only if no object currently exists at the path (`OS1`).
    Create,
    /// Succeed only if the object exists and its current version token matches (`OS2`).
    Update(VersionToken),
}

/// Declared zone redundancy of an object store (`OS12`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Redundancy {
    /// Survives loss of a single availability zone (e.g., S3 Standard, Azure ZRS, GCS Multi/Dual/Regional).
    MultiZone,
    /// Single availability zone or single host (e.g., S3 Express One Zone, Azure LRS, local `filesystem`).
    SingleZone,
}

/// Declared durability class of a [`crate::LogDevice`] (`LD5`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DurabilityClass {
    /// In-process memory only (tests/simulation).
    Process,
    /// Survives process restart, lost with host replacement (local NVMe).
    Node,
    /// Survives host replacement and reattaches in the same zone (network block volume).
    Volume,
}

/// Monotonic timestamp in nanoseconds (`CK1`). Never goes backward.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct MonoTime(pub u64);

/// Wall-clock timestamp in microseconds since Unix epoch (`CK2`).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct WallTime(pub u64);

/// Object metadata returned by `head` and `list`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectMeta {
    pub path: ObjectPath,
    pub size: u64,
    pub token: VersionToken,
    pub server_time: Option<WallTime>,
}

/// Object payload and metadata returned by `get`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Object {
    pub bytes: Bytes,
    pub token: VersionToken,
    pub server_time: Option<WallTime>,
}

/// Result of a successful conditional `put`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stored {
    pub token: VersionToken,
    pub server_time: Option<WallTime>,
}

/// Semantic error classes across all `ObjectStore` implementations (`OS10`).
#[derive(Clone, Debug, Error)]
pub enum StoreError {
    #[error("object already exists at {0}")]
    AlreadyExists(ObjectPath),
    #[error("precondition failed for {0}")]
    Precondition(ObjectPath),
    #[error("object not found at {0}")]
    NotFound(ObjectPath),
    /// Stored object data or metadata is malformed. Retrying the same version will fail.
    #[error("corrupt object at {path}: {reason}")]
    Corrupt { path: ObjectPath, reason: String },
    /// Access restrictions, the stored representation, or the storage tier prevent the read.
    #[error("unreadable object at {path}: {reason}")]
    Unreadable { path: ObjectPath, reason: String },
    #[error("object store temporarily unavailable: {0}")]
    Unavailable(String),
    #[error("object store write outcome indeterminate: {0}")]
    Indeterminate(String),
    #[error("invalid path or request: {0}")]
    Invalid(String),
}

/// Optional byte range for ranged reads (`OS5`).
pub type ByteRange = Range<u64>;

/// Strictly monotonic partition epoch fencing token.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Epoch(pub u64);

/// Strictly monotonic log sequence position within a partition.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct LogPosition(pub u64);

/// Pair identifying a specific point in a partition log.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct LogPoint {
    pub position: LogPosition,
    pub epoch: Epoch,
}

/// One framed entry persisted in a [`crate::LogDevice`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    pub position: LogPosition,
    pub epoch: Epoch,
    pub payload: Bytes,
}

/// A page of confirmed entries and, when available, their replay base.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogReplayPage {
    /// Exact predecessor of the first retained entry, or the tip of a base-only log.
    ///
    /// `None` means the device does not expose a replay base.
    pub base: Option<LogPoint>,
    /// Entries in ascending position order, starting at or after the requested position.
    pub entries: Vec<LogEntry>,
}

/// Maximum size of opaque context attached to a confirmed journal replay base.
pub const MAX_LOG_REPLAY_CONTEXT_BYTES: usize = 256;

/// Exact replay boundary and optional context committed with that boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogReplayBase {
    /// Exact predecessor of the first retained entry, or the tip of a base-only log.
    pub point: LogPoint,
    /// Opaque bytes for higher-level recovery, present only at a nonzero point.
    /// A reset invalidates this context. Its length is bounded by
    /// [`MAX_LOG_REPLAY_CONTEXT_BYTES`].
    pub context: Option<Bytes>,
}

/// Process-local identity of one open partition journal.
///
/// Use a fresh default value when opening or reattaching a partition and clone
/// it for observations of that attachment. Identity remains distinct from
/// other attachments as long as any observation holds a clone.
#[derive(Clone, Debug, Default)]
pub struct LogReplayIncarnation(Arc<()>);

impl PartialEq for LogReplayIncarnation {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for LogReplayIncarnation {}

/// A replay base paired with the identity of the live history it belongs to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogReplayAnchor {
    /// Confirmed replay boundary and its context.
    pub base: LogReplayBase,
    /// Identity of the open partition journal.
    pub incarnation: LogReplayIncarnation,
    /// Process-local counter advanced by every published reset, even at the same point.
    pub reset_count: u64,
}

/// Confirmed journal entries and their replay boundary from the same view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogReplayView {
    pub base: Option<LogReplayBase>,
    pub entries: Vec<LogEntry>,
}

impl From<LogReplayPage> for LogReplayView {
    fn from(page: LogReplayPage) -> Self {
        Self {
            base: page.base.map(|point| LogReplayBase {
                point,
                context: None,
            }),
            entries: page.entries,
        }
    }
}

impl From<LogReplayView> for LogReplayPage {
    fn from(view: LogReplayView) -> Self {
        Self {
            base: view.base.map(|base| base.point),
            entries: view.entries,
        }
    }
}

/// Advisory recovery point and a digest of the journal prefix in its partition generation.
/// Recovery must verify both the digest and the current activation history before reusing it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogRecoveryCheckpoint {
    pub point: LogPoint,
    pub digest: [u8; 32],
}

/// Durable replica metadata (`LD4`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaMeta {
    pub promised_epoch: Epoch,
    /// Minimum durable `(epoch, position)` tip this replica must reach before acting as an intact
    /// prior-quorum witness (`A1`, `I1`, `I3`).
    #[serde(default)]
    pub min_witness_point: LogPoint,
}

impl ReplicaMeta {
    /// Returns `true` if `point` is at or past `other` in `(epoch, position)` order.
    #[must_use]
    pub const fn point_ge(point: LogPoint, other: LogPoint) -> bool {
        point.epoch.0 > other.epoch.0
            || (point.epoch.0 == other.epoch.0 && point.position.0 >= other.position.0)
    }

    /// Monotonically merges `incoming` into `current`, returning `Some(merged)` iff durable state
    /// advanced in `promised_epoch` or `min_witness_point`.
    #[must_use]
    pub fn merge_monotonic(current: Option<&Self>, incoming: &Self) -> Option<Self> {
        let Some(cur) = current else {
            return Some(incoming.clone());
        };
        let promised_epoch = cur.promised_epoch.max(incoming.promised_epoch);
        let min_witness_point = if Self::point_ge(incoming.min_witness_point, cur.min_witness_point)
        {
            incoming.min_witness_point
        } else {
            cur.min_witness_point
        };
        let merged = Self {
            promised_epoch,
            min_witness_point,
        };
        (merged != *cur).then_some(merged)
    }
}

/// Errors returned by [`crate::LogDevice`] implementations.
#[derive(Debug, Error)]
pub enum LogError {
    #[error("journal replay attachment or durable promise changed before append")]
    ReplayAnchorChanged,
    #[error("log corruption detected: {0}")]
    Corrupt(String),
    #[error("log sequence out of order: expected {expected}, got {actual}")]
    OutOfOrder { expected: u64, actual: u64 },
    #[error("log I/O failure: {0}")]
    Io(String),
}

/// Errors returned by [`crate::Transport`] implementations.
#[derive(Debug, Error)]
pub enum TransportError {
    #[error("peer unreachable: {0}")]
    Unreachable(String),
    #[error("request timed out")]
    Timeout,
    #[error("peer protocol error: {0}")]
    Protocol(String),
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;
    use serde::de::value::{Error as DeError, StrDeserializer, StringDeserializer};

    use super::*;

    fn deserialize_str(raw: &str) -> Result<ObjectPath, DeError> {
        ObjectPath::deserialize(StrDeserializer::<DeError>::new(raw))
    }

    fn deserialize_string(raw: &str) -> Result<ObjectPath, DeError> {
        ObjectPath::deserialize(StringDeserializer::<DeError>::new(raw.to_owned()))
    }

    #[test]
    fn object_path_deserialize_enforces_parse_validation() {
        assert_eq!(
            deserialize_str("cluster/generation.json")
                .expect("valid path")
                .as_str(),
            "cluster/generation.json"
        );
        assert_eq!(
            deserialize_string("partitions/p-01/seg_0001.bin")
                .expect("valid owned path")
                .as_str(),
            "partitions/p-01/seg_0001.bin"
        );

        let invalid = [
            "",
            "/etc/passwd",
            "trailing/",
            "a//b",
            ".",
            "..",
            "a/../b",
            "a/./b",
            "../../outside",
            "dir\\file",
            "has space",
            "has@at",
            "null\0byte",
        ];
        for raw in invalid {
            assert!(
                deserialize_str(raw).is_err(),
                "StrDeserializer must reject invalid ObjectPath {raw:?}"
            );
            assert!(
                deserialize_string(raw).is_err(),
                "StringDeserializer must reject invalid ObjectPath {raw:?}"
            );
        }
    }
}
