//! Reconstructs the document image from one content-bound SST manifest.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::ops::ControlFlow;

use bytes::Bytes;
use strata_substrate::{Env, ObjectStore, SharedPrimaryStore};

use crate::coord::PartitionHead;
use crate::repl::{PartitionOwner, ReplError};
use crate::sst::{
    BaseSnapshot, MAX_SST_BYTES, SstRecord, SstStoreError,
    manifest::{ManifestPrefix, ManifestScope, SstManifest},
};

use super::{DocError, StoredDocument};

const MAX_BASE_MERGE_ROWS: usize = 65_536;

pub(super) struct RecoveredBase {
    pub(super) fold: RecoveredFold,
    pub(super) documents: BTreeMap<Bytes, StoredDocument>,
}

pub(super) struct RecoveredOverlay<S: ObjectStore + 'static> {
    pub(super) fold: RecoveredFold,
    pub(super) base: BaseSnapshot<'static, S>,
}

#[derive(Clone, Copy)]
pub(super) struct RecoveredFold {
    pub(super) prefix: ManifestPrefix,
    pub(super) version: NonZeroU64,
}

impl From<&SstManifest> for RecoveredFold {
    fn from(manifest: &SstManifest) -> Self {
        Self {
            prefix: manifest.prefix(),
            version: manifest.manifest_version,
        }
    }
}

impl RecoveredBase {
    pub(super) async fn load<E: Env>(
        owner: &PartitionOwner,
        env: &E,
    ) -> Result<Option<Self>, DocError> {
        let snapshot = BaseSnapshot::load(env, scope(owner)?).await?;
        let Some(manifest) = usable_manifest(owner, &snapshot)? else {
            return Ok(None);
        };

        let mut merge = Some(BaseMerge::default());
        snapshot
            .visit_records(|record| {
                if merge.as_mut().is_some_and(|merge| merge.try_insert(record)) {
                    ControlFlow::Continue(())
                } else {
                    merge = None;
                    ControlFlow::Break(())
                }
            })
            .await?;
        Ok(merge.map(|merge| Self {
            fold: manifest.into(),
            documents: merge.into_documents(),
        }))
    }

    pub(super) async fn pin<E: SharedPrimaryStore>(
        owner: &PartitionOwner,
        env: &E,
    ) -> Result<Option<RecoveredOverlay<E::PrimaryStore>>, DocError> {
        let snapshot = BaseSnapshot::load_cached(
            env.shared_primary_store(),
            scope(owner)?,
            env.shared_clock(),
        )
        .await?;
        let Some(manifest) = usable_manifest(owner, &snapshot)? else {
            return Ok(None);
        };
        snapshot.verify_tables(env.clock(), None).await?;
        Ok(Some(RecoveredOverlay {
            fold: manifest.into(),
            base: snapshot,
        }))
    }
}

pub(super) fn scope(owner: &PartitionOwner) -> Result<ManifestScope, DocError> {
    scope_at_head(owner.head())
}

pub(super) fn scope_at_head(head: &PartitionHead) -> Result<ManifestScope, DocError> {
    let generation = NonZeroU64::new(head.generation)
        .ok_or_else(|| DocError::Codec("zero generation during base recovery".into()))?;
    ManifestScope::new(generation, &head.partition_id)
        .map_err(SstStoreError::from)
        .map_err(DocError::from)
}

fn usable_manifest<'m, S: ObjectStore>(
    owner: &PartitionOwner,
    snapshot: &'m BaseSnapshot<'_, S>,
) -> Result<Option<&'m SstManifest>, DocError> {
    let head = owner.head();
    if let Some(epoch) = snapshot.pointer_epoch().filter(|epoch| *epoch > head.epoch) {
        return Err(ReplError::Fenced {
            promised_epoch: epoch,
        }
        .into());
    }
    let Some(manifest) = snapshot.manifest() else {
        return Ok(None);
    };
    if manifest.writer_epoch > head.epoch || manifest.applied_position > owner.commit_index() {
        return Err(DocError::Codec(
            "SST base is ahead of the recovered owner prefix".into(),
        ));
    }
    Ok(manifest.is_content_bound().then_some(manifest))
}

#[derive(Default)]
struct BaseMerge {
    rows: BTreeMap<Bytes, SstRecord>,
    retained_bytes: usize,
}

impl BaseMerge {
    fn try_insert(&mut self, record: SstRecord) -> bool {
        let row_count = self.rows.len();
        let previous = self.rows.get_mut(record.key.as_ref());
        let value_len = record.value.as_ref().map_or(0, Bytes::len);
        let total = match previous.as_ref() {
            Some(row) if row.version >= record.version => return true,
            Some(row) => self.retained_bytes - row.value.as_ref().map_or(0, Bytes::len) + value_len,
            None if row_count >= MAX_BASE_MERGE_ROWS => return false,
            None => self.retained_bytes + record.key.len() + value_len,
        };
        if total > MAX_SST_BYTES {
            return false;
        }
        self.retained_bytes = total;
        // Detach retained keys and values so a single row cannot pin a decoded block.
        if let Some(row) = previous {
            *row = detached(row.key.clone(), record);
        } else {
            let key = Bytes::copy_from_slice(&record.key);
            self.rows.insert(key.clone(), detached(key, record));
        }
        true
    }

    fn into_documents(self) -> BTreeMap<Bytes, StoredDocument> {
        self.rows
            .into_iter()
            .filter_map(|(key, row)| {
                row.value.map(|json| {
                    (
                        key,
                        StoredDocument {
                            key: row.key,
                            json,
                            version: row.version,
                            updated_at_micros: row.updated_at_micros,
                            expiry: row.expiry,
                        },
                    )
                })
            })
            .collect()
    }
}

fn detached(key: Bytes, record: SstRecord) -> SstRecord {
    SstRecord {
        key,
        value: record.value.map(|value| Bytes::copy_from_slice(&value)),
        ..record
    }
}

#[cfg(test)]
mod tests {
    use strata_substrate::{Epoch, LogPosition};

    use super::*;
    use crate::doc::DocumentVersion;

    fn row(key: Bytes, position: u64, value: Option<Bytes>) -> SstRecord {
        SstRecord {
            key,
            version: DocumentVersion {
                epoch: Epoch(1),
                position: LogPosition(position),
            },
            updated_at_micros: 1,
            value,
            expiry: crate::doc::DocumentExpiry::default(),
        }
    }

    #[test]
    fn tombstones_count_toward_the_merge_limit() {
        let mut merge = BaseMerge::default();
        for index in 0..MAX_BASE_MERGE_ROWS {
            let key = Bytes::copy_from_slice(&index.to_be_bytes());
            assert!(merge.try_insert(row(key, 1, None)));
        }
        assert!(!merge.try_insert(row(Bytes::from_static(b"extra"), 1, None)));
        assert_eq!(merge.rows.len(), MAX_BASE_MERGE_ROWS);
        assert!(merge.into_documents().is_empty());
    }

    #[test]
    fn byte_budget_charges_only_retained_versions() {
        let key = Bytes::from_static(b"key");
        let mut merge = BaseMerge::default();
        assert!(merge.try_insert(row(key.clone(), 1, Some(Bytes::from_static(b"1")))));
        merge.retained_bytes = MAX_SST_BYTES;
        assert!(merge.try_insert(row(key.clone(), 1, Some(Bytes::from_static(b"larger")))));
        assert!(!merge.try_insert(row(key.clone(), 2, Some(Bytes::from_static(b"22")))));
        assert!(merge.try_insert(row(key.clone(), 2, None)));
        assert_eq!(merge.retained_bytes, MAX_SST_BYTES - 1);
        assert!(merge.try_insert(row(key.clone(), 1, Some(Bytes::from_static(b"older")))));
        assert_eq!(merge.rows[&key].value, None);
    }
}
