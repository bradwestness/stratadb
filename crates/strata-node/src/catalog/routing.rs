//! Versioned immutable routing tables (`gen-{g}/keyspaces/{ns}/{ks}/routing/v-{ver:012}.json`)
//! and CAS hint pointer (`routing/current`) with forward `v+1` crash probing (`specs/formats.md` §5).

use std::num::NonZeroU64;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_keys::KeyspaceId;
use strata_substrate::{Epoch, ObjectPath, ObjectStore, PutMode, StoreError, VersionToken};

use super::error::CatalogError;
use super::{MAX_CATALOG_JSON_BYTES, parse_catalog_path, validate_keyspace_name};

const MAX_FORWARD_PROBES: usize = 64;

/// One partition range entry inside a versioned [`RoutingTable`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionRoutingEntry {
    pub partition_id: String,
    /// Lowercase hex inclusive lower bound (empty = `-inf`).
    #[serde(default)]
    pub min_key_hex: String,
    /// Lowercase hex exclusive upper bound (empty = `+inf`).
    #[serde(default)]
    pub max_key_hex: String,
    pub epoch: Epoch,
    pub owner: String,
    pub replicas: Vec<String>,
    #[serde(default)]
    pub sealed: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub child_partition_ids: Vec<String>,
}

impl PartitionRoutingEntry {
    /// Decodes `min_key_hex` into raw encoded key bytes (empty for `-inf`).
    pub fn min_key_bytes(&self) -> Result<Bytes, CatalogError> {
        decode_hex(&self.min_key_hex)
    }

    /// Decodes `max_key_hex` into raw encoded key bytes (empty for `+inf`).
    pub fn max_key_bytes(&self) -> Result<Bytes, CatalogError> {
        decode_hex(&self.max_key_hex)
    }

    /// Returns `true` when `encoded_key` falls inside `[min_key, max_key)`.
    pub fn contains_key(&self, encoded_key: &[u8]) -> Result<bool, CatalogError> {
        let min = self.min_key_bytes()?;
        let max = self.max_key_bytes()?;
        Ok(encoded_key >= min.as_ref() && (max.is_empty() || encoded_key < max.as_ref()))
    }

    /// Returns `true` when this partition overlaps half-open `[start, end)` (`end = []` means `+inf`).
    pub fn overlaps_range(&self, start: &[u8], end: &[u8]) -> Result<bool, CatalogError> {
        let min = self.min_key_bytes()?;
        let max = self.max_key_bytes()?;
        let after_start = max.is_empty() || max.as_ref() > start;
        let before_end = end.is_empty() || min.as_ref() < end;
        Ok(after_start && before_end)
    }
}

/// Immutable versioned routing table for one keyspace (`v-{ver:012}.json`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingTable {
    pub generation: NonZeroU64,
    pub keyspace_id: KeyspaceId,
    pub namespace: String,
    pub keyspace: String,
    pub version: NonZeroU64,
    pub updated_at_ms: u64,
    pub partitions: Vec<PartitionRoutingEntry>,
}

impl RoutingTable {
    /// Validates contiguous, non-overlapping full-keyspace coverage across active partitions.
    pub fn validate(&self) -> Result<(), CatalogError> {
        validate_keyspace_name(&self.namespace, &self.keyspace)?;
        let active: Vec<&PartitionRoutingEntry> =
            self.partitions.iter().filter(|p| !p.sealed).collect();
        if active.is_empty() {
            return Err(CatalogError::InvalidRouting(
                "routing table must contain at least one active partition".to_owned(),
            ));
        }
        let mut expected_min = Bytes::new();
        for (idx, part) in active.iter().enumerate() {
            if part.partition_id.is_empty() || part.owner.is_empty() {
                return Err(CatalogError::InvalidRouting(
                    "partition entry requires non-empty partition_id and owner".to_owned(),
                ));
            }
            let min = part.min_key_bytes()?;
            let max = part.max_key_bytes()?;
            if min != expected_min {
                return Err(CatalogError::InvalidRouting(format!(
                    "partition {} min_key does not match previous upper bound",
                    part.partition_id
                )));
            }
            if !max.is_empty() && max <= min {
                return Err(CatalogError::InvalidRouting(format!(
                    "partition {} max_key must exceed min_key",
                    part.partition_id
                )));
            }
            if idx + 1 < active.len() && max.is_empty() {
                return Err(CatalogError::InvalidRouting(format!(
                    "non-final partition {} cannot have unbounded max_key",
                    part.partition_id
                )));
            }
            expected_min = max;
        }
        if !expected_min.is_empty() {
            return Err(CatalogError::InvalidRouting(
                "final active partition must have unbounded max_key".to_owned(),
            ));
        }
        Ok(())
    }

    /// Resolves the active partition owning `encoded_key`.
    pub fn route_key(
        &self,
        encoded_key: &[u8],
    ) -> Result<Option<&PartitionRoutingEntry>, CatalogError> {
        for part in &self.partitions {
            if !part.sealed && part.contains_key(encoded_key)? {
                return Ok(Some(part));
            }
        }
        Ok(None)
    }

    /// Returns all active partitions whose key range overlaps `[start, end)`.
    pub fn overlapping_partitions(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Vec<&PartitionRoutingEntry>, CatalogError> {
        let mut out = Vec::new();
        for part in &self.partitions {
            if !part.sealed && part.overlaps_range(start, end)? {
                out.push(part);
            }
        }
        Ok(out)
    }
}

/// Mutable CAS hint pointer stored at `gen-{g}/keyspaces/{ns}/{ks}/routing/current`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingPointer {
    pub generation: NonZeroU64,
    pub namespace: String,
    pub keyspace: String,
    pub version: NonZeroU64,
    pub updated_at_ms: u64,
}

/// Returns `gen-{g}/keyspaces/{ns}/{ks}/routing/v-{ver:012}.json`.
pub fn routing_version_path(
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    version: NonZeroU64,
) -> Result<ObjectPath, CatalogError> {
    validate_keyspace_name(namespace, keyspace)?;
    parse_catalog_path(format!(
        "gen-{}/keyspaces/{namespace}/{keyspace}/routing/v-{:012}.json",
        generation.get(),
        version.get()
    ))
}

/// Returns `gen-{g}/keyspaces/{ns}/{ks}/routing/current`.
pub fn routing_current_path(
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
) -> Result<ObjectPath, CatalogError> {
    validate_keyspace_name(namespace, keyspace)?;
    parse_catalog_path(format!(
        "gen-{}/keyspaces/{namespace}/{keyspace}/routing/current",
        generation.get()
    ))
}

/// Loads a specific historical routing table version (`v-{ver:012}.json`).
pub async fn load_routing_version(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    version: NonZeroU64,
) -> Result<RoutingTable, CatalogError> {
    load_routing_version_inner(store, generation, namespace, keyspace, version, false).await
}

async fn load_routing_version_inner(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    version: NonZeroU64,
    for_readback: bool,
) -> Result<RoutingTable, CatalogError> {
    let path = routing_version_path(generation, namespace, keyspace, version)?;
    let range = Some(0..MAX_CATALOG_JSON_BYTES as u64 + 1);
    let res = if for_readback {
        store.get_for_readback(&path, range).await
    } else {
        store.get(&path, range).await
    };
    let obj = match res {
        Ok(obj) => obj,
        Err(StoreError::NotFound(_)) => {
            return Err(CatalogError::RoutingNotFound {
                namespace: namespace.to_owned(),
                keyspace: keyspace.to_owned(),
                version: version.get(),
            });
        }
        Err(err) => return Err(err.into()),
    };
    if obj.bytes.len() > MAX_CATALOG_JSON_BYTES {
        return Err(CatalogError::InvalidRouting(format!(
            "routing version at {path} exceeds {MAX_CATALOG_JSON_BYTES} bytes"
        )));
    }
    let table: RoutingTable = serde_json::from_slice(&obj.bytes)?;
    table.validate()?;
    if table.generation != generation
        || table.namespace != namespace
        || table.keyspace != keyspace
        || table.version != version
    {
        return Err(CatalogError::InvalidRouting(format!(
            "routing scope/version mismatch at {path}"
        )));
    }
    Ok(table)
}

/// Loads the latest routing table, probing forward `v+1, v+2, ...` past `routing/current`
/// to recover seamlessly if a prior writer crashed between creating `v+1` and updating `current`
/// (`specs/formats.md` §5).
pub async fn load_latest_routing(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
) -> Result<(RoutingTable, Option<VersionToken>), CatalogError> {
    let current_path = routing_current_path(generation, namespace, keyspace)?;
    let (hint_version, mut pointer_token) = match store
        .get(&current_path, Some(0..MAX_CATALOG_JSON_BYTES as u64 + 1))
        .await
    {
        Ok(obj) => {
            let ptr =
                decode_routing_pointer(&obj.bytes, &current_path, generation, namespace, keyspace)?;
            (Some(ptr.version), Some(obj.token))
        }
        Err(StoreError::NotFound(_)) => (None, None),
        Err(err) => return Err(err.into()),
    };

    let start_ver = hint_version.unwrap_or(NonZeroU64::MIN);
    let mut latest =
        load_routing_version(store, generation, namespace, keyspace, start_ver).await?;
    let mut probed_newer = hint_version.is_none();

    for _ in 0..MAX_FORWARD_PROBES {
        let Some(next_ver) = latest.version.checked_add(1) else {
            break;
        };
        match load_routing_version(store, generation, namespace, keyspace, next_ver).await {
            Ok(newer) => {
                latest = newer;
                probed_newer = true;
            }
            Err(CatalogError::RoutingNotFound { .. }) => break,
            Err(err) => return Err(err),
        }
    }

    if probed_newer {
        let ptr = RoutingPointer {
            generation,
            namespace: namespace.to_owned(),
            keyspace: keyspace.to_owned(),
            version: latest.version,
            updated_at_ms: latest.updated_at_ms,
        };
        if let Ok(new_tok) =
            update_routing_pointer(store, &current_path, &ptr, pointer_token.as_ref()).await
        {
            pointer_token = Some(new_tok);
        }
    }
    Ok((latest, pointer_token))
}

fn decode_routing_pointer(
    bytes: &[u8],
    path: &ObjectPath,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
) -> Result<RoutingPointer, CatalogError> {
    if bytes.len() > MAX_CATALOG_JSON_BYTES {
        return Err(CatalogError::InvalidRouting(format!(
            "routing pointer at {path} exceeds {MAX_CATALOG_JSON_BYTES} bytes"
        )));
    }
    let ptr: RoutingPointer = serde_json::from_slice(bytes)?;
    if ptr.generation != generation || ptr.namespace != namespace || ptr.keyspace != keyspace {
        return Err(CatalogError::InvalidRouting(format!(
            "routing pointer scope mismatch at {path}"
        )));
    }
    Ok(ptr)
}

/// Publishes a new immutable routing version `v-{ver:012}.json` and advances `routing/current`.
///
/// Idempotent on retries: if the exact `table` bytes already exist at `v-{ver:012}.json`,
/// proceeds to advance `routing/current` cleanly.
pub async fn publish_routing_version(
    store: &impl ObjectStore,
    table: &RoutingTable,
    expected_pointer_token: Option<&VersionToken>,
) -> Result<VersionToken, CatalogError> {
    table.validate()?;
    let ver_path = routing_version_path(
        table.generation,
        &table.namespace,
        &table.keyspace,
        table.version,
    )?;
    let body = Bytes::from(serde_json::to_vec(table)?);
    if body.len() > MAX_CATALOG_JSON_BYTES {
        return Err(CatalogError::InvalidRouting(format!(
            "routing table exceeds {MAX_CATALOG_JSON_BYTES} bytes"
        )));
    }
    match store.put(&ver_path, body, PutMode::Create).await {
        Ok(_) => {}
        Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => {
            let existing = load_routing_version_inner(
                store,
                table.generation,
                &table.namespace,
                &table.keyspace,
                table.version,
                true,
            )
            .await?;
            if &existing != table {
                return Err(CatalogError::VersionConflict {
                    expected: table.version.get(),
                    actual: existing.version.get(),
                });
            }
        }
        Err(err @ StoreError::Indeterminate(_)) => {
            let existing = load_routing_version_inner(
                store,
                table.generation,
                &table.namespace,
                &table.keyspace,
                table.version,
                true,
            )
            .await
            .map_err(|read_err| match read_err {
                CatalogError::RoutingNotFound { .. } | CatalogError::Store(_) => err.clone().into(),
                other => other,
            })?;
            if &existing != table {
                return Err(CatalogError::VersionConflict {
                    expected: table.version.get(),
                    actual: existing.version.get(),
                });
            }
        }
        Err(err) => return Err(err.into()),
    }

    let current_path = routing_current_path(table.generation, &table.namespace, &table.keyspace)?;
    let ptr = RoutingPointer {
        generation: table.generation,
        namespace: table.namespace.clone(),
        keyspace: table.keyspace.clone(),
        version: table.version,
        updated_at_ms: table.updated_at_ms,
    };
    update_routing_pointer(store, &current_path, &ptr, expected_pointer_token).await
}

async fn update_routing_pointer(
    store: &impl ObjectStore,
    current_path: &ObjectPath,
    ptr: &RoutingPointer,
    expected_token: Option<&VersionToken>,
) -> Result<VersionToken, CatalogError> {
    let body = Bytes::from(serde_json::to_vec(ptr)?);
    let mode = match expected_token {
        Some(tok) => PutMode::Update(tok.clone()),
        None => PutMode::Create,
    };
    match store.put(current_path, body, mode).await {
        Ok(stored) => Ok(stored.token),
        Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => {
            confirm_routing_pointer_after_conflict(store, current_path, ptr, None).await
        }
        Err(err @ StoreError::Indeterminate(_)) => {
            confirm_routing_pointer_after_conflict(store, current_path, ptr, Some(err)).await
        }
        Err(err) => Err(err.into()),
    }
}

async fn confirm_routing_pointer_after_conflict(
    store: &impl ObjectStore,
    current_path: &ObjectPath,
    ptr: &RoutingPointer,
    indeterminate: Option<StoreError>,
) -> Result<VersionToken, CatalogError> {
    let obj = match store
        .get_for_readback(current_path, Some(0..MAX_CATALOG_JSON_BYTES as u64 + 1))
        .await
    {
        Ok(obj) => obj,
        Err(read_err) => {
            return Err(indeterminate.unwrap_or(read_err).into());
        }
    };
    let current = decode_routing_pointer(
        &obj.bytes,
        current_path,
        ptr.generation,
        &ptr.namespace,
        &ptr.keyspace,
    )?;
    if current.version >= ptr.version {
        Ok(obj.token)
    } else if let Some(indet) = indeterminate {
        Err(indet.into())
    } else {
        Err(CatalogError::VersionConflict {
            expected: ptr.version.get(),
            actual: current.version.get(),
        })
    }
}

/// Encodes raw key bytes into lowercase hex for [`PartitionRoutingEntry`] bounds.
#[must_use]
pub fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// Decodes an even-length lowercase hex string into raw key bytes.
pub fn decode_hex(hex: &str) -> Result<Bytes, CatalogError> {
    if !hex.len().is_multiple_of(2) {
        return Err(CatalogError::InvalidRouting(
            "hex key bound must have even length".to_owned(),
        ));
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    let bytes = hex.as_bytes();
    let (pairs, _) = bytes.as_chunks::<2>();
    for &[hi_byte, lo_byte] in pairs {
        let hi = hex_nibble(hi_byte)?;
        let lo = hex_nibble(lo_byte)?;
        out.push((hi << 4) | lo);
    }
    Ok(Bytes::from(out))
}

fn hex_nibble(byte: u8) -> Result<u8, CatalogError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(CatalogError::InvalidRouting(format!(
            "invalid lowercase hex byte 0x{byte:02x}"
        ))),
    }
}
