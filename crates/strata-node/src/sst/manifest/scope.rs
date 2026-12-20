//! Canonical base-store paths within a cluster generation.

use std::num::NonZeroU64;

use strata_substrate::{LogPoint, ObjectPath};

use crate::coord::error::validate_segment_id;
use crate::sst::file_id;

use super::ManifestError;

/// Object namespace of one partition's base store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestScope {
    generation: NonZeroU64,
    partition_id: String,
}

impl ManifestScope {
    pub fn new(
        generation: NonZeroU64,
        partition_id: impl Into<String>,
    ) -> Result<Self, ManifestError> {
        let partition_id = partition_id.into();
        validate_segment_id(&partition_id)?;
        Ok(Self {
            generation,
            partition_id,
        })
    }

    #[must_use]
    pub const fn generation(&self) -> NonZeroU64 {
        self.generation
    }

    #[must_use]
    pub fn partition_id(&self) -> &str {
        &self.partition_id
    }

    pub fn manifest_path(&self, version: NonZeroU64) -> Result<ObjectPath, ManifestError> {
        self.partition_path(
            &self.partition_id,
            &format!("manifests/m-{version:012}.json"),
        )
    }

    pub fn current_path(&self) -> Result<ObjectPath, ManifestError> {
        self.partition_path(&self.partition_id, "manifests/current")
    }

    /// Builds the immutable published fold reference for an exact journal point.
    pub fn cut_checkpoint_path(&self, point: LogPoint) -> Result<ObjectPath, ManifestError> {
        if point.position.0 == 0 || point.epoch.0 == 0 {
            return Err(ManifestError::Invalid("invalid fold checkpoint point"));
        }
        self.partition_path(
            &self.partition_id,
            &format!("manifests/cuts/{}-{}.bin", point.position.0, point.epoch.0),
        )
    }

    /// Builds a table's canonical path from its source partition. Manifest
    /// validation separately checks whether that source is allowed.
    pub fn table_path(
        &self,
        source_partition: &str,
        file_id: &str,
    ) -> Result<ObjectPath, ManifestError> {
        validate_segment_id(source_partition)?;
        if !file_id::is_valid(file_id) {
            return Err(ManifestError::Invalid("invalid SST file ULID"));
        }
        self.partition_path(source_partition, &format!("sst/{file_id}.sst"))
    }

    fn partition_path(&self, partition: &str, suffix: &str) -> Result<ObjectPath, ManifestError> {
        ObjectPath::parse(format!(
            "gen-{}/partitions/{partition}/{suffix}",
            self.generation
        ))
        .map_err(|_| ManifestError::Invalid("invalid base-store object path"))
    }
}
