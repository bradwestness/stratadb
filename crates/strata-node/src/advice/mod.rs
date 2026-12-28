//! Opt-in query metrics analysis, client-side index/pattern recommendations, and cluster-wide
//! `GetIndexAdvice` aggregation (`specs/client-behavior.md` §4, `specs/formats.md` §5,
//! `specs/proto.md` §5).

mod recommend;
mod store;
#[cfg(test)]
mod tests;

use strata_substrate::StoreError;
use thiserror::Error;

use crate::cel::CelError;

pub use recommend::{
    ClauseKind, ExtractedPredicate, MIN_ESTIMATED_REDUCTION, QueryMetricsSummary,
    QueryRecommendation, RecommendationKind, WASTE_RATIO_THRESHOLD, analyze_query,
    extract_filter_predicates, normalize_filter_shape, split_top_level_and,
};
pub use store::{
    ADVICE_RETENTION_MS, ClusterIndexRecommendation, MAX_ADVICE_JSON_BYTES, NodeAdviceSummary,
    QueryShapeSample, SuggestedField, advice_object_path, format_advice_bucket_utc,
    load_cluster_advice_summaries, merge_cluster_advice, write_node_advice_summary,
};

/// Errors raised while persisting, loading, or merging index advice summaries.
#[derive(Debug, Error)]
pub enum AdviceError {
    #[error("invalid advice object path: {0}")]
    InvalidPath(String),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Cel(#[from] CelError),
}
