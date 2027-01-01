//! First-class Rust SDK (`StrataClient`), scale-out change-feed processor, opt-in
//! client-side field encryption, and embedded in-process `object`-profile mode for StrataDB
//! (`specs/client-behavior.md`).

pub mod auth;
pub mod client;
pub mod competing;
pub mod crypto;
#[cfg(feature = "embedded")]
pub mod embedded;
pub mod error;
pub mod feed;
pub mod processor;
mod processor_dlq;
pub mod processor_leases;
pub mod processor_runner;
pub mod routing;
pub mod typed;
pub mod types;
mod wire;

pub use auth::{AccessToken, FnTokenProvider, TokenCache, TokenFuture, TokenProvider};
pub use client::index::{INDEX_SCHEMA_CACHE_TTL, IndexScanOptions};
pub use client::query::MAX_GET_MANY_CONCURRENCY;
pub use client::query_ext::{
    AggregateBucket, AggregateOp, AggregateOptions, AggregateResult, AggregateScalar,
    AggregateSpec, HistoryEntry, HistoryOptions, HistoryPage, WatchChangeEvent, WatchItemEvent,
    WatchOptions, WatchStream, WatchTransitionKind,
};
pub use client::schema_types::{
    ApplySchemaRequest, ApplySchemaResponse, ClientFeedImageMode, ClientIndexScope,
    ClientIndexState, ClientKeyLevelKind, ClientTierProfile, ConsumerInfo, DeleteRangeOutcome,
    DropKeyspaceOutcome, IndexKeyLevelSpec, IndexRecommendation, IndexSpec, KeyLevelSpec,
    KeyspaceDescription, KeyspaceSpec, NamespaceAccessSpec, SchemaChange, UpgradeGateStatus,
};
pub use client::{ConsumerRegistration, ExplainPlan, HealthStatus, StrataClient};
pub use competing::{
    CompetingBatchOutcome, CompetingConsumerConfig, CompetingFeedConsumer, ConsumeMode,
    LeasedFeedEvent,
};
pub use crypto::{
    AesGcmFieldEncryptor, EncryptedFieldEnvelope, EncryptedFieldPayload, FieldEncryptor,
};
#[cfg(feature = "embedded")]
pub use embedded::EmbeddedClient;
pub use error::{ClientError, IndexQueryState};
pub use feed::{
    FeedChangeEvent, FeedItemEvent, FeedStartMode, FeedSubscription, OnPositionExpired,
    SnapshotHandoffResult,
};
pub use processor::{
    ChangeFeedProcessor, FeedBatchRecord, PoisonChange, PoisonPolicy, ProcessorBatchOutcome,
};
pub use processor_leases::RebalanceReport;
pub use processor_runner::LiveFeedProcessor;
pub use routing::{
    CachedRoutingTable, ClientConfig, ClientTlsConfig, MAX_IMMEDIATE_REDIRECTS,
    NODE_FAILURES_BEFORE_REFRESH, PartitionRouteEntry, RoutingCache, compute_backoff,
};
pub use strata_keys::{KeyElement, KeyPattern, PatternElem};
pub use typed::{TypedDocument, TypedKeyspace, TypedScanPage};
pub use types::{
    BatchMutation, BatchOutcome, ClientDeleteReason, DeleteOptions, DeleteOutcome, DocVersion,
    Document, FieldNamingPolicy, KeyspaceRef, MAX_CLIENT_DOC_BYTES, PatchOp, PatchOptions,
    PatchOutcome, PutOptions, PutOutcome, QueryMetricsSummary, ReadMode, ScanOptions, ScanPage,
    WriteDurability, build_uuidv7, generate_uuidv7, parse_key_pattern_string, translate_field_name,
    validate_ttl_duration, validate_ttl_seconds,
};
