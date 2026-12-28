//! Typed immutable table metadata and the small mutable visibility pointer.

mod hex_key;

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::{Epoch, LogPosition, ObjectPath};

use crate::catalog::decode_hex;
use crate::coord::KeyRangeHex;
use crate::coord::error::validate_segment_id;
use crate::sst::MAX_SST_BYTES;

use super::{ManifestError, ManifestScope};

/// Immutable table reference. Bounds are inclusive stored keys in byte order.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SstRef {
    pub file_id: String,
    pub path: ObjectPath,
    pub size_bytes: u64,
    /// Whole-object SHA-256, which may be absent in historical manifests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_sha256: Option<String>,
    #[serde(with = "hex_key")]
    pub min_key: Bytes,
    #[serde(with = "hex_key")]
    pub max_key: Bytes,
    pub key_count: NonZeroU64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_expires_at_us: Option<u64>,
    pub source_partition_id: String,
}

impl SstRef {
    /// Validates a table reference owned strictly by `scope.partition_id()`.
    pub(in crate::sst) fn validate_local(
        &self,
        scope: &ManifestScope,
    ) -> Result<(), ManifestError> {
        if self.source_partition_id != scope.partition_id() {
            return Err(ManifestError::Invalid(
                "SST reference source is outside the manifest partition",
            ));
        }
        self.validate_structure(scope)
    }

    /// Validates a table reference whose source is either `scope.partition_id()` or a declared
    /// inherited ancestor partition in `inherited_partitions`.
    pub(in crate::sst) fn validate_with_lineage(
        &self,
        scope: &ManifestScope,
        inherited_partitions: &BTreeSet<String>,
    ) -> Result<(), ManifestError> {
        let allowed = self.source_partition_id == scope.partition_id()
            || inherited_partitions.contains(&self.source_partition_id);
        if !allowed {
            return Err(ManifestError::Invalid(
                "SST reference source is outside the manifest partition and lineage",
            ));
        }
        self.validate_structure(scope)
    }

    /// Validates object path, bounds, size, and digest format against `scope.generation()`.
    pub(in crate::sst) fn validate_structure(
        &self,
        scope: &ManifestScope,
    ) -> Result<(), ManifestError> {
        validate_segment_id(&self.source_partition_id)
            .map_err(|_| ManifestError::Invalid("invalid SST source partition ID"))?;
        if self.path != scope.table_path(&self.source_partition_id, &self.file_id)? {
            return Err(ManifestError::Invalid(
                "SST reference path does not match its source",
            ));
        }
        if self.size_bytes == 0 || self.size_bytes > MAX_SST_BYTES as u64 {
            return Err(ManifestError::Invalid(
                "SST reference size is outside the object limit",
            ));
        }
        if self.content_sha256.as_ref().is_some_and(|digest| {
            digest.len() != 64
                || !digest
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        }) {
            return Err(ManifestError::Invalid("invalid SST content digest"));
        }
        if !hex_key::valid(&self.min_key)
            || !hex_key::valid(&self.max_key)
            || self.min_key > self.max_key
            || (self.min_key == self.max_key) != (self.key_count.get() == 1)
        {
            return Err(ManifestError::Invalid("invalid SST key bounds"));
        }
        if self.min_expires_at_us == Some(0) {
            return Err(ManifestError::Invalid(
                "SST reference min_expires_at_us must be nonzero when set",
            ));
        }
        Ok(())
    }
}

/// Journal metadata measured through the manifest's applied position.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FoldedReplay {
    /// Epoch of the exact applied log entry, which can precede the writer epoch.
    pub applied_epoch: Epoch,
    /// Last document log position, including logged no-ops. Zero means none.
    pub last_mutation_position: LogPosition,
}

impl FoldedReplay {
    fn validate(
        self,
        applied_position: LogPosition,
        applied_hlc_us: u64,
        writer_epoch: Epoch,
    ) -> Result<(), ManifestError> {
        if self.applied_epoch.0 == 0
            || self.applied_epoch > writer_epoch
            || self.last_mutation_position > applied_position
            || (self.last_mutation_position.0 == 0 && applied_hlc_us != 0)
        {
            return Err(ManifestError::Invalid(
                "folded replay metadata is outside the applied prefix",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct ManifestPrefix {
    pub applied_position: LogPosition,
    pub applied_hlc_us: u64,
    pub folded_replay: Option<FoldedReplay>,
}

impl ManifestPrefix {
    pub(crate) const fn new(applied_position: LogPosition, applied_hlc_us: u64) -> Self {
        Self {
            applied_position,
            applied_hlc_us,
            folded_replay: None,
        }
    }

    pub(super) fn regresses(self, previous: Self) -> bool {
        self.applied_position < previous.applied_position
            || self.applied_hlc_us < previous.applied_hlc_us
            || self
                .folded_replay
                .zip(previous.folded_replay)
                .is_some_and(|(next, prior)| {
                    next.applied_epoch < prior.applied_epoch
                        || next.last_mutation_position < prior.last_mutation_position
                        || (self.applied_position == previous.applied_position && next != prior)
                        || (next.last_mutation_position != prior.last_mutation_position
                            && next.last_mutation_position <= previous.applied_position)
                        || (next.last_mutation_position == prior.last_mutation_position
                            && self.applied_hlc_us != previous.applied_hlc_us)
                })
    }
}

/// An immutable base-store prefix and the exact tables that cover it.
///
/// Level zero is ordered newest to oldest and can overlap. Higher levels are
/// sorted by first key and non-overlapping within a level.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SstManifest {
    pub generation: NonZeroU64,
    pub partition_id: String,
    pub manifest_version: NonZeroU64,
    pub writer_epoch: Epoch,
    pub applied_position: LogPosition,
    pub applied_hlc_us: u64,
    /// Present when the fold can account for the journal metadata of this prefix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folded_replay: Option<FoldedReplay>,
    /// Whether publication verified all table references against durable objects.
    #[serde(default)]
    pub(in crate::sst) table_refs_verified: bool,
    /// Ancestor partition IDs whose immutable SSTs may be referenced zero-copy after a split.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub inherited_partitions: BTreeSet<String>,
    /// Partition key range `[min_key_hex, max_key_hex)` filtering inherited parent SST records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_range: Option<KeyRangeHex>,
    pub levels: Vec<Vec<SstRef>>,
}

impl SstManifest {
    pub(super) fn candidate(
        scope: &ManifestScope,
        version: NonZeroU64,
        writer_epoch: Epoch,
        prefix: ManifestPrefix,
        levels: Vec<Vec<SstRef>>,
    ) -> Self {
        Self {
            generation: scope.generation(),
            partition_id: scope.partition_id().to_owned(),
            manifest_version: version,
            writer_epoch,
            applied_position: prefix.applied_position,
            applied_hlc_us: prefix.applied_hlc_us,
            folded_replay: prefix.folded_replay,
            table_refs_verified: true,
            inherited_partitions: BTreeSet::new(),
            key_range: None,
            levels,
        }
    }

    /// Constructs a zero-copy v1 manifest for a newly split child partition inheriting
    /// overlapping SST references from its sealed parent.
    #[must_use]
    pub fn inherited_split_child(
        scope: &ManifestScope,
        writer_epoch: Epoch,
        applied_hlc_us: u64,
        inherited_partitions: BTreeSet<String>,
        key_range: KeyRangeHex,
        levels: Vec<Vec<SstRef>>,
    ) -> Self {
        Self {
            generation: scope.generation(),
            partition_id: scope.partition_id().to_owned(),
            manifest_version: NonZeroU64::MIN,
            writer_epoch,
            applied_position: LogPosition(1),
            applied_hlc_us,
            folded_replay: None,
            table_refs_verified: true,
            inherited_partitions,
            key_range: Some(key_range),
            levels,
        }
    }

    /// Decodes `self.key_range` into raw `(min_key, max_key)` bytes (empty slices = unbounded).
    pub(crate) fn decoded_key_range(&self) -> Result<(Bytes, Bytes), ManifestError> {
        let Some(range) = &self.key_range else {
            return Ok((Bytes::new(), Bytes::new()));
        };
        let min = decode_hex(&range.min_key_hex)
            .map_err(|_| ManifestError::Invalid("invalid manifest min_key_hex"))?;
        let max = decode_hex(&range.max_key_hex)
            .map_err(|_| ManifestError::Invalid("invalid manifest max_key_hex"))?;
        Ok((min, max))
    }

    /// Carries forward `inherited_partitions` (pruned to partitions still referenced in `levels`)
    /// and `key_range` from `previous` across folds and compactions.
    pub(super) fn inherit_lineage_from(&mut self, previous: &Self) {
        self.apply_lineage(&previous.inherited_partitions, previous.key_range.as_ref());
    }

    pub(super) fn apply_lineage(
        &mut self,
        inherited: &BTreeSet<String>,
        key_range: Option<&KeyRangeHex>,
    ) {
        self.key_range = key_range.cloned();
        let referenced: BTreeSet<&str> = self
            .levels
            .iter()
            .flatten()
            .map(|r| r.source_partition_id.as_str())
            .collect();
        self.inherited_partitions = inherited
            .iter()
            .filter(|pid| referenced.contains(pid.as_str()))
            .cloned()
            .collect();
    }

    pub(crate) const fn prefix(&self) -> ManifestPrefix {
        ManifestPrefix {
            applied_position: self.applied_position,
            applied_hlc_us: self.applied_hlc_us,
            folded_replay: self.folded_replay,
        }
    }

    pub(in crate::sst) fn table_version_limits(&self) -> (LogPosition, Epoch) {
        self.folded_replay
            .map_or((self.applied_position, self.writer_epoch), |replay| {
                (replay.last_mutation_position, replay.applied_epoch)
            })
    }

    pub(crate) fn is_content_bound(&self) -> bool {
        self.table_refs_verified
            && self
                .levels
                .iter()
                .flatten()
                .all(|table| table.content_sha256.is_some())
    }

    pub(super) fn check_verified_size(
        mut self,
        scope: &ManifestScope,
    ) -> Result<(), ManifestError> {
        for reference in self.levels.iter_mut().flatten() {
            // Table verification fills in digests on historical references.
            reference
                .content_sha256
                .get_or_insert_with(|| "0".repeat(64));
        }
        self.validate(scope)?;
        super::io::encode_json(&self, super::MAX_MANIFEST_BYTES)?;
        Ok(())
    }

    pub(super) fn table_digests(&self) -> impl Iterator<Item = (&ObjectPath, &str)> {
        self.levels.iter().flatten().filter_map(|table| {
            table
                .content_sha256
                .as_deref()
                .map(|digest| (&table.path, digest))
        })
    }

    fn validate_lineage_fields(&self, scope: &ManifestScope) -> Result<(), ManifestError> {
        if let Some(range) = &self.key_range {
            range
                .validate()
                .map_err(|_| ManifestError::Invalid("invalid manifest key_range"))?;
        }
        for parent in &self.inherited_partitions {
            validate_segment_id(parent)
                .map_err(|_| ManifestError::Invalid("invalid inherited partition ID"))?;
            if parent == scope.partition_id() {
                return Err(ManifestError::Invalid(
                    "manifest cannot list itself as an inherited partition",
                ));
            }
        }
        Ok(())
    }

    pub(super) fn validate(&self, scope: &ManifestScope) -> Result<(), ManifestError> {
        if self.generation != scope.generation() || self.partition_id != scope.partition_id() {
            return Err(ManifestError::Invalid("manifest scope mismatch"));
        }
        if self.writer_epoch.0 == 0 || self.applied_position.0 == 0 {
            return Err(ManifestError::Invalid(
                "manifest needs an applied position and writer epoch",
            ));
        }
        if let Some(replay) = self.folded_replay {
            replay.validate(
                self.applied_position,
                self.applied_hlc_us,
                self.writer_epoch,
            )?;
        }
        self.validate_lineage_fields(scope)?;
        let mut paths = BTreeSet::new();
        for (level, tables) in self.levels.iter().enumerate() {
            for table in tables {
                table.validate_with_lineage(scope, &self.inherited_partitions)?;
                if !paths.insert(&table.path) {
                    return Err(ManifestError::Invalid("duplicate SST reference"));
                }
            }
            if level > 0
                && tables
                    .windows(2)
                    .any(|pair| pair[0].max_key >= pair[1].min_key)
            {
                return Err(ManifestError::Invalid(
                    "overlapping or unordered SSTs above level zero",
                ));
            }
        }
        Ok(())
    }
}

/// Current visibility and reservation boundary for one manifest namespace.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CurrentManifest {
    pub generation: NonZeroU64,
    pub partition_id: String,
    /// Zero represents an empty base store before its first fold.
    pub manifest_version: u64,
    pub writer_epoch: Epoch,
    pub applied_position: LogPosition,
    pub updated_at_ms: u64,
    /// Versions reserved by cancelled or failed folds stay allocated.
    pub reserved_through: u64,
    /// CRC32C of the exact immutable manifest bytes, absent before the first fold.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_crc32c: Option<u32>,
    pub(crate) write_nonce: u64,
}

impl CurrentManifest {
    pub(super) fn validate(&self) -> Result<(), ManifestError> {
        if self.writer_epoch.0 == 0
            || self.manifest_version > self.reserved_through
            || (self.manifest_version == 0) != (self.applied_position.0 == 0)
            || (self.manifest_version == 0) != self.manifest_crc32c.is_none()
        {
            return Err(ManifestError::Invalid("invalid current manifest pointer"));
        }
        Ok(())
    }
}
