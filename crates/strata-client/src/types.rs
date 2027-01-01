//! Language-neutral SDK domain types, field naming policies, `KeyPattern::parse`,
//! and RFC 9562 `UUIDv7` automatic idempotency key generation (`specs/client-behavior.md` §2–§4).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_keys::{KeyElement, KeyPattern, PatternElem};
use uuid::Uuid;

use crate::error::ClientError;

/// Default maximum client-side document byte size (`2 MiB`, `specs/client-behavior.md` §7).
pub const MAX_CLIENT_DOC_BYTES: usize = 2 * 1024 * 1024;

/// Qualified namespace + keyspace identifier.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct KeyspaceRef {
    pub namespace: String,
    pub keyspace: String,
}

impl KeyspaceRef {
    /// Creates a qualified [`KeyspaceRef`].
    #[must_use]
    pub fn new(namespace: impl Into<String>, keyspace: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            keyspace: keyspace.into(),
        }
    }

    /// Parses `"namespace/keyspace"` or applies `default_namespace` to bare `"keyspace"`.
    #[must_use]
    pub fn resolve(raw: &str, default_namespace: &str) -> Self {
        if let Some((ns, ks)) = raw.split_once('/') {
            Self::new(ns, ks)
        } else {
            Self::new(default_namespace, raw)
        }
    }
}

/// Monotonic document commit version `(epoch, position)`.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct DocVersion {
    pub epoch: u64,
    pub position: u64,
}

/// Stored JSON document returned by `Get`, `GetMany`, `Scan`, and `Snapshot`.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Document {
    pub key: Vec<KeyElement>,
    pub encoded_key: Bytes,
    pub json: Bytes,
    pub version: DocVersion,
    pub updated_at_micros: i64,
    pub expires_at_micros: Option<i64>,
}

impl Document {
    /// Deserializes the raw UTF-8 JSON bytes into `T`.
    pub fn deserialize<T: serde::de::DeserializeOwned>(&self) -> Result<T, ClientError> {
        serde_json::from_slice(&self.json).map_err(|e| ClientError::Deserialization {
            message: e.to_string(),
        })
    }
}

/// Read consistency mode (omits `UNSPECIFIED`; `None` lets the server choose default).
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadMode {
    Linearizable,
    Eventual,
}

/// Write durability mode (omits `UNSPECIFIED`; `None` lets the server choose default).
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteDurability {
    Replicated,
    Archived,
}

/// Validates a TTL [`Duration`] client-side (`TT-05`: sub-second and zero TTLs are rejected).
pub fn validate_ttl_duration(ttl: Duration) -> Result<u64, ClientError> {
    if ttl.is_zero() || ttl.as_secs() == 0 || ttl.subsec_nanos() != 0 {
        return Err(ClientError::InvalidRequest {
            message: format!(
                "TTL must be whole seconds >= 1 s (sub-second TTL {ttl:?} is rejected)"
            ),
        });
    }
    Ok(ttl.as_secs())
}

/// Validates an optional `ttl_seconds` field client-side (`Some(0)` is rejected).
pub fn validate_ttl_seconds(ttl_seconds: Option<u64>) -> Result<(), ClientError> {
    if ttl_seconds == Some(0) {
        return Err(ClientError::InvalidRequest {
            message: "ttl_seconds must be >= 1".to_owned(),
        });
    }
    Ok(())
}

/// Options for [`crate::StrataClient::put`].
#[derive(Clone, Debug, Default)]
pub struct PutOptions {
    pub if_version: Option<DocVersion>,
    pub if_not_exists: bool,
    pub idempotency_key: Option<String>,
    pub ttl_seconds: Option<u64>,
    pub never_expire: bool,
    pub return_previous: bool,
    pub durability: Option<WriteDurability>,
}

impl PutOptions {
    /// Sets whole-second TTL from a [`Duration`], rejecting sub-second durations client-side (`TT-05`).
    pub fn with_ttl(mut self, ttl: Duration) -> Result<Self, ClientError> {
        self.ttl_seconds = Some(validate_ttl_duration(ttl)?);
        Ok(self)
    }
}

/// Reason a document tombstone was recorded on a change feed or in version history.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientDeleteReason {
    Explicit,
    Expired,
    Evicted,
    Unknown,
}

/// Outcome of a committed `Put`.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PutOutcome {
    pub version: DocVersion,
    pub previous: Option<Document>,
    pub deduplicated: bool,
    pub achieved_durability: Option<WriteDurability>,
    pub attempts: u32,
}

/// Atomic JSON-path patch operation (`I13`).
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq)]
pub enum PatchOp {
    Set { path: String, json_value: Bytes },
    Add { path: String, json_value: Bytes },
    Remove { path: String },
    Replace { path: String, json_value: Bytes },
    IncrementInt { path: String, delta: i64 },
    IncrementFloat { path: String, delta: f64 },
    Move { from_path: String, to_path: String },
}

/// Options for [`crate::StrataClient::patch`].
#[derive(Clone, Debug, Default)]
pub struct PatchOptions {
    pub precondition_cel: Option<String>,
    pub if_version: Option<DocVersion>,
    pub idempotency_key: Option<String>,
    pub ttl_seconds: Option<u64>,
    pub never_expire: bool,
    pub return_document: bool,
    pub durability: Option<WriteDurability>,
}

impl PatchOptions {
    /// Sets whole-second TTL from a [`Duration`], rejecting sub-second durations client-side (`TT-05`).
    pub fn with_ttl(mut self, ttl: Duration) -> Result<Self, ClientError> {
        self.ttl_seconds = Some(validate_ttl_duration(ttl)?);
        Ok(self)
    }
}

/// Outcome of a committed `Patch`.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PatchOutcome {
    pub version: DocVersion,
    pub document: Option<Document>,
    pub deduplicated: bool,
    pub achieved_durability: Option<WriteDurability>,
    pub attempts: u32,
}

/// Options for [`crate::StrataClient::delete`].
#[derive(Clone, Debug, Default)]
pub struct DeleteOptions {
    pub if_version: Option<DocVersion>,
    pub idempotency_key: Option<String>,
    pub durability: Option<WriteDurability>,
}

/// Outcome of a `Delete`.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteOutcome {
    pub deleted: bool,
    pub version: Option<DocVersion>,
    pub previous: Option<Document>,
    pub deduplicated: bool,
    pub achieved_durability: Option<WriteDurability>,
    pub attempts: u32,
}

/// One mutation inside an atomic transaction-group `Batch`.
#[non_exhaustive]
#[derive(Clone, Debug)]
pub enum BatchMutation {
    Put {
        key: Vec<KeyElement>,
        json: Bytes,
        options: PutOptions,
    },
    Patch {
        key: Vec<KeyElement>,
        ops: Vec<PatchOp>,
        options: PatchOptions,
    },
    Delete {
        key: Vec<KeyElement>,
        options: DeleteOptions,
    },
}

/// Outcome of a committed `Batch`.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchOutcome {
    pub version: DocVersion,
    pub deduplicated: bool,
    pub result_count: usize,
    pub achieved_durability: Option<WriteDurability>,
    pub attempts: u32,
}

/// Options for [`crate::StrataClient::scan`].
#[derive(Clone, Debug, Default)]
pub struct ScanOptions {
    pub filter_cel: Option<String>,
    pub limit: u32,
    pub page_token: Bytes,
    pub consistency: Option<ReadMode>,
    pub populate_metrics: bool,
    pub index_hint: Option<String>,
    pub reverse: bool,
}

/// Aggregated query telemetry returned when `populate_metrics = true`.
#[non_exhaustive]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QueryMetricsSummary {
    pub keys_examined: u64,
    pub documents_returned: u64,
    pub filter_errors: u64,
    pub skip_seeks: u64,
    pub partial: bool,
}

/// One page returned by [`crate::StrataClient::scan`].
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanPage {
    pub documents: Vec<Document>,
    pub next_page_token: Bytes,
    pub metrics: Option<QueryMetricsSummary>,
    pub filter_errors: u64,
    pub attempts: u32,
}

/// Keyspace JSON field naming policy (`specs/client-behavior.md` §3).
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum FieldNamingPolicy {
    #[default]
    CamelCase,
    SnakeCase,
    PascalCase,
    Exact,
}

/// Translates a `snake_case` or `PascalCase`/`camelCase` identifier to `policy`.
#[must_use]
pub fn translate_field_name(name: &str, policy: FieldNamingPolicy) -> String {
    if policy == FieldNamingPolicy::Exact || name.is_empty() {
        return name.to_owned();
    }
    let words = split_identifier_words(name);
    match policy {
        FieldNamingPolicy::Exact => name.to_owned(),
        FieldNamingPolicy::SnakeCase => words
            .into_iter()
            .map(|w| w.to_ascii_lowercase())
            .collect::<Vec<_>>()
            .join("_"),
        FieldNamingPolicy::PascalCase => words
            .into_iter()
            .map(|w| capitalize_word(&w))
            .collect::<String>(),
        FieldNamingPolicy::CamelCase => {
            let mut out = String::new();
            for (idx, word) in words.into_iter().enumerate() {
                if idx == 0 {
                    out.push_str(&word.to_ascii_lowercase());
                } else {
                    out.push_str(&capitalize_word(&word));
                }
            }
            out
        }
    }
}

fn split_identifier_words(name: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut current = String::new();
    for ch in name.chars() {
        if ch == '_' || ch == '-' {
            if !current.is_empty() {
                words.push(std::mem::take(&mut current));
            }
            continue;
        }
        if ch.is_ascii_uppercase() && !current.is_empty() {
            words.push(std::mem::take(&mut current));
        }
        current.push(ch);
    }
    if !current.is_empty() {
        words.push(current);
    }
    words
}

fn capitalize_word(word: &str) -> String {
    let mut chars = word.chars();
    let Some(first) = chars.next() else {
        return String::new();
    };
    let mut out = String::with_capacity(word.len());
    out.push(first.to_ascii_uppercase());
    for ch in chars {
        out.push(ch.to_ascii_lowercase());
    }
    out
}

/// Parses a colon-separated pattern string (`"electronics:*:0x0102:my\\:escaped"`) into a
/// [`strata_keys::KeyPattern`] (`specs/client-behavior.md` §3).
pub fn parse_key_pattern_string(raw: &str) -> Result<KeyPattern, ClientError> {
    if raw.is_empty() {
        return Ok(KeyPattern::new());
    }
    let segments = split_escaped_colons(raw)?;
    let mut elems = Vec::with_capacity(segments.len());
    for seg in segments {
        if seg == "*" {
            elems.push(PatternElem::Any);
        } else if let Some(hex) = seg.strip_prefix("0x") {
            let bytes = decode_hex_bytes(hex)?;
            elems.push(PatternElem::Eq(KeyElement::Bytes(Bytes::from(bytes))));
        } else if let Ok(u) = Uuid::parse_str(&seg) {
            elems.push(PatternElem::Eq(KeyElement::Uuid(u)));
        } else {
            elems.push(PatternElem::Eq(KeyElement::String(seg)));
        }
    }
    Ok(KeyPattern(elems))
}

fn split_escaped_colons(raw: &str) -> Result<Vec<String>, ClientError> {
    let mut segments = Vec::new();
    let mut cur = String::new();
    let mut chars = raw.chars();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => {
                let next = chars.next().ok_or_else(|| ClientError::InvalidRequest {
                    message: "trailing backslash in key pattern".to_owned(),
                })?;
                cur.push(next);
            }
            ':' => segments.push(std::mem::take(&mut cur)),
            other => cur.push(other),
        }
    }
    segments.push(cur);
    Ok(segments)
}

fn decode_hex_bytes(hex: &str) -> Result<Vec<u8>, ClientError> {
    if !hex.len().is_multiple_of(2) {
        return Err(ClientError::InvalidRequest {
            message: format!("odd-length hex literal 0x{hex}"),
        });
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for [hi_b, lo_b] in hex.as_bytes().as_chunks::<2>().0 {
        let hi = hex_nibble(*hi_b)?;
        let lo = hex_nibble(*lo_b)?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Result<u8, ClientError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(ClientError::InvalidRequest {
            message: "invalid hex digit in key pattern".to_owned(),
        }),
    }
}

/// Generates a chronological RFC 9562 `UUIDv7` string for automatic write idempotency (`I6`).
#[must_use]
pub fn generate_uuidv7() -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0_u64, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    let mut rand_bytes = [0_u8; 10];
    rand_bytes.copy_from_slice(&Uuid::new_v4().as_bytes()[..10]);
    build_uuidv7(millis, rand_bytes).to_string()
}

/// Deterministically assembles an RFC 9562 `UUIDv7` from `unix_millis` and 10 random bytes.
#[must_use]
pub fn build_uuidv7(unix_millis: u64, rand_bytes: [u8; 10]) -> Uuid {
    let mut bytes = [0_u8; 16];
    let ts = unix_millis.to_be_bytes();
    bytes[0..6].copy_from_slice(&ts[2..8]);
    bytes[6] = 0x70 | (rand_bytes[0] & 0x0F);
    bytes[7] = rand_bytes[1];
    bytes[8] = 0x80 | (rand_bytes[2] & 0x3F);
    bytes[9..16].copy_from_slice(&rand_bytes[3..10]);
    Uuid::from_bytes(bytes)
}
