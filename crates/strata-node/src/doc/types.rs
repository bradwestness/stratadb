//! Core document, mutation request/result, and configuration types for `strata-node::doc`.

use bytes::Bytes;
use strata_substrate::{Epoch, LogPosition};

use crate::repl::ReconfigPolicy;

use super::json_splice::{IncrementDelta, PatchOp};
use super::ttl::{DocumentExpiry, WriteExpiry};

/// Default maximum UTF-8 JSON document size (2 MiB, per `docs/design.md`).
pub const MAX_DOCUMENT_BYTES: usize = 2 * 1024 * 1024;

/// Maximum operations in one atomic transaction-group [`BatchRequest`].
pub const MAX_BATCH_OPS: usize = 256;

/// Maximum mutations in one [`super::record::DocLogRecord`], accounting for up to
/// `MAX_BATCH_OPS` user operations plus atomic local secondary index maintenance entries.
pub const MAX_DOC_LOG_RECORD_MUTATIONS: usize =
    MAX_BATCH_OPS * (1 + 2 * crate::catalog::MAX_INDEXES_PER_KEYSPACE);

/// Maximum operations in one [`PatchRequest`].
pub const MAX_PATCH_OPS: usize = 128;

/// Maximum idempotency key length in bytes.
pub const MAX_IDEMPOTENCY_KEY_BYTES: usize = 128;

/// Default maximum number of cached idempotency responses per partition.
pub const DEFAULT_MAX_IDEMPOTENCY_ENTRIES: usize = 16_384;

/// Default memory budget for cached idempotency responses per partition (64 MiB).
pub const DEFAULT_MAX_IDEMPOTENCY_BYTES: usize = 64 * 1024 * 1024;

/// Maximum encoded [`super::record::DocLogRecord`] payload size (6 MiB: provides full headroom
/// above `2 * MAX_DOCUMENT_BYTES` plus key, idempotency, and framing metadata while staying
/// safely inside the 8 MiB `LogRecord` ceiling).
pub const MAX_DOC_LOG_RECORD_BYTES: usize = 6 * 1024 * 1024;

/// Monotonic `(epoch, position)` commit version for optimistic concurrency (`if_version`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DocumentVersion {
    pub epoch: Epoch,
    pub position: LogPosition,
}

/// Stored document materialized in the partition memtable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredDocument {
    pub key: Bytes,
    pub json: Bytes,
    pub version: DocumentVersion,
    pub updated_at_micros: i64,
    pub expiry: DocumentExpiry,
}

impl StoredDocument {
    /// Returns whether this document has expired at effective timestamp `now_us`.
    #[must_use]
    pub const fn is_expired(&self, now_us: u64) -> bool {
        self.expiry.is_expired(now_us)
    }

    /// Returns `Some(expires_at_micros)` when this document has an expiration timestamp.
    #[must_use]
    pub const fn expires_at_micros(&self) -> Option<i64> {
        self.expiry.expires_at_micros()
    }
}

/// Configuration for [`super::PartitionDocumentStore`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocStoreConfig {
    /// Optional tuple prefix depth defining atomic transaction groups for [`BatchRequest`].
    ///
    /// When `Some(depth)`, every key in a `BatchRequest` must decode via `strata-keys` and share
    /// the same `group_prefix_bytes(&tuple, depth)`.
    pub group_depth: Option<usize>,
    /// Maximum number of cached idempotency responses (`I6`).
    pub max_idempotency_entries: usize,
    /// Byte budget for cached responses, separate from the active key index (`I6`).
    pub max_idempotency_bytes: usize,
    /// Optional automatic shrink policy used on owner writes and reads during peer outages.
    pub reconfig_policy: Option<ReconfigPolicy>,
    /// Optional keyspace default TTL in whole seconds (`None` = never expire by default).
    pub default_ttl_s: Option<u32>,
    /// Optional per-transaction-group byte cap enforced when `group_depth` is `Some(d >= 1)`.
    pub max_group_bytes: Option<u64>,
}

impl Default for DocStoreConfig {
    fn default() -> Self {
        Self {
            group_depth: None,
            max_idempotency_entries: DEFAULT_MAX_IDEMPOTENCY_ENTRIES,
            max_idempotency_bytes: DEFAULT_MAX_IDEMPOTENCY_BYTES,
            reconfig_policy: None,
            default_ttl_s: None,
            max_group_bytes: None,
        }
    }
}

/// Upsert or conditional insert request for a single UTF-8 JSON document.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PutRequest {
    pub key: Bytes,
    pub json: Bytes,
    pub if_version: Option<DocumentVersion>,
    pub if_not_exists: bool,
    pub idempotency_key: Option<String>,
    pub expiry: Option<WriteExpiry>,
}

/// Result of a committed [`PutRequest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PutResult {
    pub version: DocumentVersion,
    pub previous: Option<StoredDocument>,
    pub deduplicated: bool,
}

/// Atomic JSON-path patch request evaluated in log order on the partition owner (`I13`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PatchRequest {
    pub key: Bytes,
    pub ops: Vec<PatchOp>,
    pub precondition_cel: Option<String>,
    pub if_version: Option<DocumentVersion>,
    pub idempotency_key: Option<String>,
    pub return_document: bool,
    pub expiry: Option<WriteExpiry>,
}

/// Result of a committed [`PatchRequest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PatchResult {
    pub version: DocumentVersion,
    pub document: Option<StoredDocument>,
    pub deduplicated: bool,
}

/// Delete request returning the exact previous document image when one existed (`I14`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteRequest {
    pub key: Bytes,
    pub if_version: Option<DocumentVersion>,
    pub idempotency_key: Option<String>,
}

/// Result of a committed [`DeleteRequest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteResult {
    pub deleted: bool,
    pub version: Option<DocumentVersion>,
    /// Commit version of the journal entry, including a persisted idempotent no-op.
    pub commit_version: Option<DocumentVersion>,
    pub previous: Option<StoredDocument>,
    pub deduplicated: bool,
}

/// One mutation inside an atomic transaction-group [`BatchRequest`].
#[derive(Clone, Debug, PartialEq)]
pub enum BatchMutation {
    Put(PutRequest),
    Patch(PatchRequest),
    Delete(DeleteRequest),
}

impl BatchMutation {
    /// Returns the encoded key targeted by this mutation.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        match self {
            Self::Put(r) => &r.key,
            Self::Patch(r) => &r.key,
            Self::Delete(r) => &r.key,
        }
    }
}

/// Atomic multi-key write request targeting keys within one transaction group.
#[derive(Clone, Debug, PartialEq)]
pub struct BatchRequest {
    pub ops: Vec<BatchMutation>,
    pub idempotency_key: Option<String>,
}

/// Per-operation outcome returned in the same order as [`BatchRequest::ops`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchOpOutcome {
    Put(PutResult),
    Patch(PatchResult),
    Delete(DeleteResult),
}

/// Result of a committed atomic [`BatchRequest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchResult {
    pub version: DocumentVersion,
    pub results: Vec<BatchOpOutcome>,
    pub deduplicated: bool,
}

/// Computes a deterministic 64-bit FNV-1a fingerprint for a [`PutRequest`].
#[must_use]
pub(crate) fn fingerprint_put(req: &PutRequest) -> u64 {
    let mut h = FnvHasher::new(0x01);
    hash_put_fields(&mut h, req);
    h.finish()
}

/// Computes a deterministic 64-bit FNV-1a fingerprint for a [`PatchRequest`].
#[must_use]
pub(crate) fn fingerprint_patch(req: &PatchRequest) -> u64 {
    let mut h = FnvHasher::new(0x02);
    hash_patch_fields(&mut h, req);
    h.finish()
}

/// Computes a deterministic 64-bit FNV-1a fingerprint for a [`DeleteRequest`].
#[must_use]
pub(crate) fn fingerprint_delete(req: &DeleteRequest) -> u64 {
    let mut h = FnvHasher::new(0x03);
    hash_delete_fields(&mut h, req);
    h.finish()
}

/// Computes a deterministic 64-bit FNV-1a fingerprint for a [`BatchRequest`].
#[must_use]
pub(crate) fn fingerprint_batch(req: &BatchRequest) -> u64 {
    let mut h = FnvHasher::new(0x04);
    h.write_u64(req.ops.len() as u64);
    for op in &req.ops {
        match op {
            BatchMutation::Put(r) => {
                h.write_u8(0x01);
                hash_put_fields(&mut h, r);
            }
            BatchMutation::Patch(r) => {
                h.write_u8(0x02);
                hash_patch_fields(&mut h, r);
            }
            BatchMutation::Delete(r) => {
                h.write_u8(0x03);
                hash_delete_fields(&mut h, r);
            }
        }
    }
    h.finish()
}

fn hash_put_fields(h: &mut FnvHasher, req: &PutRequest) {
    h.write_bytes(&req.key);
    h.write_bytes(&req.json);
    h.write_version(req.if_version);
    h.write_u8(u8::from(req.if_not_exists));
    hash_write_expiry(h, req.expiry);
}

fn hash_patch_fields(h: &mut FnvHasher, req: &PatchRequest) {
    h.write_bytes(&req.key);
    h.write_version(req.if_version);
    if let Some(expr) = &req.precondition_cel {
        h.write_u8(1);
        h.write_bytes(expr.as_bytes());
    } else {
        h.write_u8(0);
    }
    hash_write_expiry(h, req.expiry);
    h.write_u64(req.ops.len() as u64);
    for op in &req.ops {
        match op {
            PatchOp::Set { path, value } => {
                h.write_u8(1);
                h.write_bytes(path.as_bytes());
                h.write_bytes(value);
            }
            PatchOp::Add { path, value } => {
                h.write_u8(2);
                h.write_bytes(path.as_bytes());
                h.write_bytes(value);
            }
            PatchOp::Remove { path } => {
                h.write_u8(3);
                h.write_bytes(path.as_bytes());
            }
            PatchOp::Replace { path, value } => {
                h.write_u8(4);
                h.write_bytes(path.as_bytes());
                h.write_bytes(value);
            }
            PatchOp::Increment { path, delta } => {
                h.write_u8(5);
                h.write_bytes(path.as_bytes());
                match *delta {
                    IncrementDelta::Int(v) => {
                        h.write_u8(1);
                        h.write_u64(v.cast_unsigned());
                    }
                    IncrementDelta::Float(v) => {
                        h.write_u8(2);
                        let norm = if v == 0.0 { 0.0 } else { v };
                        h.write_u64(norm.to_bits());
                    }
                }
            }
            PatchOp::Move { from_path, to_path } => {
                h.write_u8(6);
                h.write_bytes(from_path.as_bytes());
                h.write_bytes(to_path.as_bytes());
            }
        }
    }
}

fn hash_delete_fields(h: &mut FnvHasher, req: &DeleteRequest) {
    h.write_bytes(&req.key);
    h.write_version(req.if_version);
}

fn hash_write_expiry(h: &mut FnvHasher, expiry: Option<WriteExpiry>) {
    match expiry {
        None => h.write_u8(0),
        Some(WriteExpiry::Default) => h.write_u8(1),
        Some(WriteExpiry::NeverExpire) => h.write_u8(2),
        Some(WriteExpiry::TtlSeconds(secs)) => {
            h.write_u8(3);
            h.write_u64(u64::from(secs));
        }
    }
}

struct FnvHasher {
    state: u64,
}

impl FnvHasher {
    const OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0100_0000_01b3;

    fn new(kind_tag: u8) -> Self {
        let mut h = Self {
            state: Self::OFFSET_BASIS,
        };
        h.write_u8(kind_tag);
        h
    }

    fn write_u8(&mut self, byte: u8) {
        self.state ^= u64::from(byte);
        self.state = self.state.wrapping_mul(Self::PRIME);
    }

    fn write_u64(&mut self, val: u64) {
        for b in val.to_be_bytes() {
            self.write_u8(b);
        }
    }

    fn write_bytes(&mut self, bytes: &[u8]) {
        self.write_u64(bytes.len() as u64);
        for &b in bytes {
            self.write_u8(b);
        }
    }

    fn write_version(&mut self, ver: Option<DocumentVersion>) {
        match ver {
            None => self.write_u8(0),
            Some(v) => {
                self.write_u8(1);
                self.write_u64(v.epoch.0);
                self.write_u64(v.position.0);
            }
        }
    }

    const fn finish(self) -> u64 {
        self.state
    }
}
