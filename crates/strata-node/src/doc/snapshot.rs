//! Single-partition consistent `Snapshot` cuts for gap-free `Snapshot -> Subscribe` handoff.

use bytes::Bytes;
use strata_substrate::Env;

use super::error::DocError;
use super::scan::{ScanPattern, ScanRequest};
use super::store::PartitionDocumentStore;
use super::types::{DocumentVersion, StoredDocument};

/// Default maximum documents emitted per [`SnapshotPage`].
pub const DEFAULT_SNAPSHOT_BATCH_SIZE: usize = 256;

/// Hard maximum documents permitted per [`SnapshotPage`].
pub const MAX_SNAPSHOT_BATCH_SIZE: usize = 1_000;

/// Single-partition consistent snapshot cut request.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SnapshotRequest {
    /// Exclusive encoded key cursor from the previous batch (`None` starts at partition minimum).
    pub resume_after: Option<Bytes>,
    /// Maximum documents per page (`0` uses [`DEFAULT_SNAPSHOT_BATCH_SIZE`]).
    pub batch_size: usize,
}

/// One key-ordered page of live non-expired documents cut at linearizable `snapshot_position`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotPage {
    pub documents: Vec<StoredDocument>,
    pub snapshot_position: DocumentVersion,
    pub resume_after: Option<Bytes>,
    pub done: bool,
}

impl PartitionDocumentStore {
    /// Reads one key-ordered page of live non-expired documents at a linearizable owner cut
    /// (`snapshot_position`) for gap-free `Snapshot -> Subscribe` handoff (`specs/proto.md` §3).
    pub async fn snapshot_page<E: Env>(
        &mut self,
        env: &E,
        req: &SnapshotRequest,
    ) -> Result<SnapshotPage, DocError> {
        let limit = if req.batch_size == 0 {
            DEFAULT_SNAPSHOT_BATCH_SIZE
        } else {
            req.batch_size.min(MAX_SNAPSHOT_BATCH_SIZE)
        };
        let page = self
            .scan_linearizable(
                env,
                &ScanRequest {
                    pattern: ScanPattern::new(),
                    limit,
                    page_token: req.resume_after.clone(),
                    reverse: false,
                    include_metrics: false,
                    ..ScanRequest::default()
                },
            )
            .await?;
        let done = page.next_page_token.is_none();
        let resume_after = page
            .next_page_token
            .or_else(|| page.documents.last().map(|d| d.key.clone()));
        let snapshot_position = DocumentVersion {
            epoch: self.owner().head().epoch,
            position: page.read_position,
        };
        Ok(SnapshotPage {
            documents: page.documents,
            snapshot_position,
            resume_after,
            done,
        })
    }
}
