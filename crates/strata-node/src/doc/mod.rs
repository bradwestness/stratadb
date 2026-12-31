//! Owner document write path (`Get`, `Put`, `Patch`, `Delete`, `Batch`), lazy UTF-8 JSON
//! splicing (`I13`), delete before-images (`I14`), optimistic concurrency (`if_version`),
//! and in-flight/durable idempotency (`I6`).

mod admission;
mod archive_journal;
mod archive_prefix;
mod archive_queue;
mod base_recovery;
mod delete_range;
pub mod error;
mod expiry_sweeper;
pub mod explain;
mod fold;
pub mod get_many;
mod group_cap;
mod idempotency;
mod indexed;
mod json_increment;
mod json_lexer;
mod json_pointer;
pub mod json_scan;
pub mod json_splice;
mod json_validate;
mod lookup;
mod reclaimed_replay;
pub mod record;
mod replay;
mod replica_view;
pub mod scan;
pub mod snapshot;
mod state;
pub mod store;
pub mod ttl;
pub mod types;
pub(crate) mod validate;

pub use archive_journal::{ArchiveJournal, ArchiveJournalFrame};
pub use archive_prefix::ArchivePrefix;
pub use archive_queue::{
    JournalReceipt, JournalReceiptCollector, JournalUploadError, JournalUploadQueue,
    StagedJournalUpload,
};
pub(crate) use archive_queue::{ResumeRequest, ResumedCoverage};
pub use delete_range::{DEFAULT_DELETE_RANGE_MAX_DELETES, DeleteRangeRequest, DeleteRangeResult};
pub use error::{DocError, PatchError};
pub use expiry_sweeper::{
    DEFAULT_MAX_EXPIRED_DELETES_PER_SWEEP, ExpirySweepConfig, ExpirySweepReport,
};
pub use explain::{ExplainMode, ExplainPlan, explain_scan};
pub use fold::{
    CommittedFold, DocumentCompaction, FoldAdoption, FoldError, FoldMeasurement,
    PreparedDocumentCompaction, PublishedFold,
};
pub use get_many::{GetManyEntry, GetManyRequest, GetManyResult, MAX_GET_MANY_KEYS};
pub use json_scan::{MAX_JSON_DEPTH, MAX_JSON_POINTER_BYTES, parse_json_pointer};
pub use json_splice::{IncrementDelta, PatchOp, apply_patch_ops};
pub use lookup::OwnerReadView;
pub use reclaimed_replay::{
    ArchivedJournalCut, ArchivedJournalCutError, ArchivedJournalCutRef, DocumentReplayContext,
    ReclaimedJournalStartup, ReclaimedReplayError, SealedRecoveryCut,
};
pub use record::{
    CommittedMutation, DOC_RECORD_HEADER_BYTES, DocLogRecord, DocRecordKind, PreviousDocSnapshot,
    mutation_encoded_len,
};
pub use replica_view::ReplicaDocumentView;
pub use scan::{
    CompiledScanPlan, DEFAULT_SCAN_LIMIT, MAX_SCAN_LIMIT, SKIP_SCAN_FALLBACK_EMPTY_SEEKS,
    ScanComponent, ScanMetrics, ScanPage, ScanPattern, ScanRequest,
};
pub use snapshot::{
    DEFAULT_SNAPSHOT_BATCH_SIZE, FrozenSnapshotCut, MAX_SNAPSHOT_BATCH_SIZE, SnapshotPage,
    SnapshotRequest,
};
pub use state::{ColdMutationRead, MutationReads, OwnerRead, PointRead};
pub use store::PartitionDocumentStore;
pub use ttl::{DeleteReason, DocumentExpiry, TtlMode, WriteExpiry};
pub use types::{
    BatchMutation, BatchOpOutcome, BatchRequest, BatchResult, DEFAULT_MAX_IDEMPOTENCY_BYTES,
    DEFAULT_MAX_IDEMPOTENCY_ENTRIES, DeleteRequest, DeleteResult, DocStoreConfig, DocumentVersion,
    MAX_BATCH_OPS, MAX_DOC_LOG_RECORD_BYTES, MAX_DOCUMENT_BYTES, MAX_IDEMPOTENCY_KEY_BYTES,
    MAX_PATCH_OPS, PatchRequest, PatchResult, PutRequest, PutResult, StoredDocument,
    fingerprint_batch, fingerprint_delete, fingerprint_patch, fingerprint_put,
};
pub use validate::{
    validate_batch_request, validate_delete_request, validate_patch_request, validate_put_request,
};
