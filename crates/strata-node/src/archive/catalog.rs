use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use strata_substrate::{Epoch, LogPosition, ObjectPath, PathError, StoreError};
use thiserror::Error;

use super::{
    ArchiveError, ArchivePartition, ArchiveProgress, ArchivedSegment, RunIndex, UploadedSegment,
    segment_path_in,
};
use crate::coord::RetentionClass;

// Object stores must support this object size under OS11.
pub(super) const MAX_CATALOG_BYTES: usize = 64 * 1024 * 1024;
const SCHEMA_VERSION: u8 = 1;

/// A malformed, conflicting, or unavailable archive catalog.
#[derive(Debug, Error)]
pub enum CatalogError {
    #[error(transparent)]
    Archive(#[from] ArchiveError),
    #[error(transparent)]
    Path(#[from] PathError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("catalog JSON: {0}")]
    Codec(#[from] serde_json::Error),
    #[error("invalid archive catalog: {0}")]
    Format(&'static str),
    #[error("archive catalog exceeds {MAX_CATALOG_BYTES} bytes")]
    TooLarge,
    #[error("archive catalog {0} already exists with different contents")]
    Conflict(ObjectPath),
    #[error("archive catalog write outcome is indeterminate: {0}")]
    AmbiguousWrite(String),
    #[error("archive gap on partition {partition_id:016x}: verified through {}, next run starts at {}", verified.0, first.0)]
    PositionGap {
        partition_id: u64,
        verified: LogPosition,
        first: LogPosition,
    },
}

/// Position metadata for one partition and upload epoch inside a cataloged segment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogSpan {
    pub partition_id: String,
    pub upload_epoch: Epoch,
    pub first_pos: LogPosition,
    pub last_pos: LogPosition,
}

impl CatalogSpan {
    fn new(partition_id: String, run: &RunIndex) -> Self {
        Self {
            partition_id,
            upload_epoch: run.upload_epoch,
            first_pos: run.first_pos,
            last_pos: run.last_pos,
        }
    }

    fn partition(&self) -> Result<ArchivePartition, CatalogError> {
        if self.upload_epoch.0 == 0 || self.first_pos.0 == 0 || self.last_pos < self.first_pos {
            return Err(CatalogError::Format("invalid catalog partition span"));
        }
        ArchivePartition::parse(&self.partition_id)
            .ok_or(CatalogError::Format("invalid catalog partition ID"))
    }
}

/// Reference to a segment in one retention-class stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogSegment {
    pub retention_class: RetentionClass,
    pub seq: u64,
    pub path: ObjectPath,
    pub partitions: Vec<CatalogSpan>,
}

impl CatalogSegment {
    fn validate(
        &self,
        generation: u64,
        node_id: &str,
        node_epoch: u64,
    ) -> Result<(), CatalogError> {
        let mut namespace = None;
        for span in &self.partitions {
            let scoped = match span.partition()? {
                ArchivePartition::Canonical(_) => None,
                textual => Some(textual),
            };
            if namespace
                .as_ref()
                .is_some_and(|expected| expected != &scoped)
            {
                return Err(CatalogError::Format(
                    "catalog segment mixes partition namespaces",
                ));
            }
            namespace = Some(scoped);
        }
        if self.path
            != segment_path_in(
                namespace.flatten().as_ref(),
                generation,
                self.retention_class,
                node_id,
                node_epoch,
                self.seq,
            )?
        {
            return Err(CatalogError::Format(
                "catalog segment path does not match its identity",
            ));
        }
        Ok(())
    }
}

/// Advisory discovery metadata for a single node-incarnation minute.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeCatalog {
    schema_version: u8,
    pub node_id: String,
    pub node_epoch: u64,
    pub created_at_ms: u64,
    pub segments: Vec<CatalogSegment>,
    pub archived_hwm: BTreeMap<String, LogPosition>,
}

/// A catalog prepared for publication from uploader receipts and verified archive progress.
#[derive(Debug)]
pub struct CatalogDraft(pub(super) NodeCatalog);

impl CatalogDraft {
    /// Returns the advisory record that will be published.
    #[must_use]
    pub fn catalog(&self) -> &NodeCatalog {
        &self.0
    }
}

impl NodeCatalog {
    pub(super) fn validate(&self, generation: u64) -> Result<(), CatalogError> {
        if self.schema_version != SCHEMA_VERSION {
            return Err(CatalogError::Format("unsupported catalog schema version"));
        }
        super::catalog_path(
            generation,
            &self.node_id,
            self.node_epoch,
            self.created_at_ms,
        )?;
        let mut slots = BTreeSet::new();
        for segment in &self.segments {
            segment.validate(generation, &self.node_id, self.node_epoch)?;
            if !slots.insert(&segment.path) {
                return Err(CatalogError::Format("duplicate catalog segment"));
            }
        }
        if self.archived_hwm.iter().any(|(partition, position)| {
            ArchivePartition::parse(partition).is_none() || position.0 == 0
        }) {
            return Err(CatalogError::Format("invalid catalog watermark"));
        }
        Ok(())
    }
}

/// Collects durable segment receipts for one UTC minute across retention classes.
pub struct CatalogBuilder {
    generation: u64,
    node_id: String,
    node_epoch: u64,
    created_at_ms: u64,
    segments: BTreeMap<(RetentionClass, u64, ObjectPath), CatalogSegment>,
    segment_bytes: usize,
}

impl CatalogBuilder {
    /// Starts a bucket whose timestamp is in the UTC minute being cataloged.
    pub fn new(
        generation: u64,
        node_id: impl Into<String>,
        node_epoch: u64,
        created_at_ms: u64,
    ) -> Result<Self, CatalogError> {
        let node_id = node_id.into();
        super::catalog_path(generation, &node_id, node_epoch, created_at_ms)?;
        Ok(Self {
            generation,
            node_id,
            node_epoch,
            created_at_ms,
            segments: BTreeMap::new(),
            segment_bytes: 0,
        })
    }

    /// Adds an uploaded segment to the minute in which the publisher observes it.
    ///
    /// Repeated receipts for the same segment share a single catalog entry. Segment
    /// metadata alone cannot advance an archive watermark.
    pub fn record(&mut self, receipt: &UploadedSegment) -> Result<(), CatalogError> {
        if receipt.header.node_epoch != self.node_epoch {
            return Err(CatalogError::Format(
                "catalog receipt is from another incarnation",
            ));
        }
        let segment = CatalogSegment {
            seq: receipt.header.sequence,
            retention_class: receipt.retention_class,
            path: receipt.path.clone(),
            partitions: receipt
                .runs
                .iter()
                .map(|run| CatalogSpan::new(format!("{:016x}", run.partition_id), run))
                .collect(),
        };
        self.record_segment(segment)
    }

    /// Adds the trusted partition runs of a segment read from durable storage.
    /// A segment with no trusted runs for this partition contributes no catalog entry.
    pub fn record_verified(&mut self, archived: &ArchivedSegment) -> Result<(), CatalogError> {
        if archived.generation != self.generation || archived.header.node_epoch != self.node_epoch {
            return Err(CatalogError::Format(
                "verified segment is from another generation or incarnation",
            ));
        }
        if archived.runs().is_empty() {
            return Ok(());
        }
        self.record_segment(CatalogSegment {
            seq: archived.header.sequence,
            retention_class: archived.retention_class,
            path: archived.path.clone(),
            partitions: archived
                .runs()
                .iter()
                .map(|run| CatalogSpan::new(archived.partition_head_id.clone(), run.index()))
                .collect(),
        })
    }

    fn record_segment(&mut self, segment: CatalogSegment) -> Result<(), CatalogError> {
        segment.validate(self.generation, &self.node_id, self.node_epoch)?;
        let key = (segment.retention_class, segment.seq, segment.path.clone());
        if let Some(previous) = self.segments.get(&key) {
            return if *previous == segment {
                Ok(())
            } else {
                Err(CatalogError::Format("conflicting catalog segment receipts"))
            };
        }
        let size = serde_json::to_vec(&segment)?.len() + 1;
        if self.segment_bytes.saturating_add(size) > MAX_CATALOG_BYTES {
            return Err(CatalogError::TooLarge);
        }
        self.segment_bytes += size;
        self.segments.insert(key, segment);
        Ok(())
    }

    /// Finishes the bucket with the verified prefix positions for represented partitions.
    pub fn finish(self, progress: &ArchiveProgress) -> Result<CatalogDraft, CatalogError> {
        if progress.generation != self.generation {
            return Err(CatalogError::Format(
                "catalog progress belongs to another generation",
            ));
        }
        let segments: Vec<_> = self.segments.into_values().collect();
        let archived_hwm = segments
            .iter()
            .flat_map(|segment| &segment.partitions)
            .filter_map(|span| {
                let id = ArchivePartition::parse(&span.partition_id)?;
                let position = progress.partition_watermark(&id);
                (position.0 != 0).then(|| (span.partition_id.clone(), position))
            })
            .collect();
        Ok(CatalogDraft(NodeCatalog {
            schema_version: SCHEMA_VERSION,
            node_id: self.node_id,
            node_epoch: self.node_epoch,
            created_at_ms: self.created_at_ms,
            segments,
            archived_hwm,
        }))
    }
}
