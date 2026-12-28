//! Per-node sampled query-shape summary storage (`gen-{g}/advice/{node_id}/{YYYYMMDDTHHMM}.json`)
//! and cluster-wide `GetIndexAdvice` merger (`specs/formats.md` §5, `specs/proto.md` §5).

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use bytes::Bytes;
use chrono::DateTime;
use serde::{Deserialize, Serialize};
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError};

use crate::catalog::{IndexKeyLevelDef, IndexScope, KeyLevelKind, KeyspaceSchema};

use super::AdviceError;
use super::recommend::{
    ClauseKind, ExtractedPredicate, WASTE_RATIO_THRESHOLD, build_suggested_index,
};

/// Retention window for per-node advice summaries (`7 d`, `specs/formats.md` §5).
pub const ADVICE_RETENTION_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

/// Maximum serialized JSON byte size for one node advice summary object (`256 KiB`).
pub const MAX_ADVICE_JSON_BYTES: usize = 256 * 1024;

/// One stripped predicate column captured inside a [`QueryShapeSample`] (zero literal values).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SuggestedField {
    pub field_path: String,
    pub is_equality: bool,
    pub inferred_type: KeyLevelKind,
}

/// Aggregated literal-free telemetry for one query shape observed on one node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryShapeSample {
    pub namespace: String,
    pub keyspace: String,
    /// Literal-stripped CEL expression shape (produced by [`super::normalize_filter_shape`]).
    pub normalized_filter: String,
    pub pattern_prefix_depth: usize,
    pub predicate_fields: Vec<SuggestedField>,
    pub observed_scans: u64,
    pub total_keys_examined: u64,
    pub total_docs_returned: u64,
}

/// Per-node sampled query-shape summary stored at `gen-{g}/advice/{node_id}/{YYYYMMDDTHHMM}.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeAdviceSummary {
    pub generation: NonZeroU64,
    pub node_id: String,
    pub bucket_utc: String,
    pub captured_at_ms: u64,
    pub shapes: Vec<QueryShapeSample>,
}

/// Cluster-wide ranked secondary index recommendation returned by `StrataAdmin::GetIndexAdvice`.
#[derive(Clone, Debug, PartialEq)]
pub struct ClusterIndexRecommendation {
    pub suggested_name: String,
    pub scope: IndexScope,
    pub key_levels: Vec<IndexKeyLevelDef>,
    pub rationale: String,
    pub observed_scans: u64,
    pub total_keys_examined: u64,
    pub total_docs_returned: u64,
    pub avg_waste_ratio: f64,
}

/// Deterministically formats a UTC millisecond timestamp into `YYYYMMDDTHHMM` (`specs/formats.md`).
#[must_use]
pub fn format_advice_bucket_utc(epoch_ms: u64) -> String {
    let ms_i64 = i64::try_from(epoch_ms).unwrap_or(i64::MAX);
    DateTime::from_timestamp_millis(ms_i64).map_or_else(
        || "19700101T0000".to_owned(),
        |dt| dt.format("%Y%m%dT%H%M").to_string(),
    )
}

/// Returns the canonical path `gen-{g}/advice/{node_id}/{YYYYMMDDTHHMM}.json`.
pub fn advice_object_path(
    generation: NonZeroU64,
    node_id: &str,
    bucket_utc: &str,
) -> Result<ObjectPath, AdviceError> {
    if node_id.is_empty()
        || node_id.contains('/')
        || bucket_utc.is_empty()
        || bucket_utc.contains('/')
    {
        return Err(AdviceError::InvalidPath(format!(
            "invalid advice path components node_id={node_id:?} bucket_utc={bucket_utc:?}"
        )));
    }
    ObjectPath::parse(format!(
        "gen-{}/advice/{node_id}/{bucket_utc}.json",
        generation.get()
    ))
    .map_err(|e| AdviceError::InvalidPath(e.to_string()))
}

/// Writes a per-node sampled advice summary via `PutMode::Create` (idempotent if bucket exists).
pub async fn write_node_advice_summary(
    store: &impl ObjectStore,
    summary: &NodeAdviceSummary,
) -> Result<bool, AdviceError> {
    let path = advice_object_path(summary.generation, &summary.node_id, &summary.bucket_utc)?;
    let bytes = Bytes::from(serde_json::to_vec(summary)?);
    if bytes.len() > MAX_ADVICE_JSON_BYTES {
        return Err(AdviceError::InvalidPath(format!(
            "advice summary exceeds {MAX_ADVICE_JSON_BYTES} bytes"
        )));
    }
    match store.put(&path, bytes, PutMode::Create).await {
        Ok(_) => Ok(true),
        Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => Ok(false),
        Err(err) => Err(err.into()),
    }
}

/// Loads all non-expired per-node advice summaries (`now_ms - captured_at_ms <= 7d`) for `gen`.
pub async fn load_cluster_advice_summaries(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    now_ms: u64,
) -> Result<Vec<NodeAdviceSummary>, AdviceError> {
    let prefix = ObjectPath::parse(format!("gen-{}/advice", generation.get()))
        .map_err(|e| AdviceError::InvalidPath(e.to_string()))?;
    let mut start_after: Option<ObjectPath> = None;
    let mut paths = Vec::new();
    for _ in 0..64 {
        let metas = store.list(Some(&prefix), start_after.as_ref()).await?;
        if metas.is_empty() {
            break;
        }
        for meta in &metas {
            if meta.path.as_str().strip_suffix(".json").is_some() {
                paths.push(meta.path.clone());
            }
        }
        let next = metas.last().map(|m| m.path.clone());
        if next == start_after {
            break;
        }
        start_after = next;
    }

    let cutoff_ms = now_ms.saturating_sub(ADVICE_RETENTION_MS);
    let mut out = Vec::new();
    for path in paths {
        let Ok(obj) = store
            .get(&path, Some(0..MAX_ADVICE_JSON_BYTES as u64 + 1))
            .await
        else {
            continue;
        };
        if obj.bytes.len() > MAX_ADVICE_JSON_BYTES {
            continue;
        }
        let Ok(summary) = serde_json::from_slice::<NodeAdviceSummary>(&obj.bytes) else {
            continue;
        };
        if summary.captured_at_ms >= cutoff_ms {
            out.push(summary);
        }
    }
    Ok(out)
}

#[derive(Default)]
struct ShapeAggregate {
    fields: Vec<SuggestedField>,
    observed_scans: u64,
    total_keys_examined: u64,
    total_docs_returned: u64,
}

/// Merges per-node advice summaries for `schema` and ranks top high-waste query shapes into
/// actionable [`ClusterIndexRecommendation`] entries stripped of all literal values.
#[must_use]
#[allow(clippy::cast_precision_loss)]
pub fn merge_cluster_advice(
    schema: &KeyspaceSchema,
    summaries: &[NodeAdviceSummary],
    max_results: usize,
) -> Vec<ClusterIndexRecommendation> {
    let mut merged: BTreeMap<(String, usize), ShapeAggregate> = BTreeMap::new();
    for summary in summaries {
        for shape in &summary.shapes {
            if shape.namespace != schema.namespace
                || shape.keyspace != schema.keyspace
                || shape.predicate_fields.is_empty()
            {
                continue;
            }
            let entry = merged
                .entry((shape.normalized_filter.clone(), shape.pattern_prefix_depth))
                .or_default();
            if entry.fields.is_empty() {
                entry.fields.clone_from(&shape.predicate_fields);
            }
            entry.observed_scans = entry.observed_scans.saturating_add(shape.observed_scans);
            entry.total_keys_examined = entry
                .total_keys_examined
                .saturating_add(shape.total_keys_examined);
            entry.total_docs_returned = entry
                .total_docs_returned
                .saturating_add(shape.total_docs_returned);
        }
    }

    let mut ranked: Vec<(u64, ClusterIndexRecommendation)> = Vec::new();
    for ((normalized, prefix_depth), agg) in merged {
        let waste = agg.total_keys_examined as f64 / agg.total_docs_returned.max(1) as f64;
        if waste <= WASTE_RATIO_THRESHOLD {
            continue;
        }
        let mut preds: Vec<ExtractedPredicate> = agg
            .fields
            .iter()
            .map(|f| ExtractedPredicate {
                field_path: f.field_path.clone(),
                kind: if f.is_equality {
                    ClauseKind::Equality
                } else {
                    ClauseKind::Range
                },
                inferred_type: f.inferred_type,
            })
            .collect();
        preds.sort_by(|a, b| a.kind.cmp(&b.kind).then(a.field_path.cmp(&b.field_path)));
        preds.dedup_by(|a, b| a.field_path == b.field_path);
        let pred_refs: Vec<&ExtractedPredicate> = preds.iter().collect();
        let (scope, key_levels, suggested_name) =
            build_suggested_index(schema, prefix_depth, &pred_refs);
        if schema.indexes.iter().any(|i| i.name == suggested_name) {
            continue;
        }
        let wasted_reads = agg
            .total_keys_examined
            .saturating_sub(agg.total_docs_returned);
        ranked.push((
            wasted_reads,
            ClusterIndexRecommendation {
                suggested_name,
                scope,
                key_levels,
                rationale: format!(
                    "filter shape {normalized:?} examined {} keys for {} docs across {} scans (avg waste {waste:.1}x)",
                    agg.total_keys_examined, agg.total_docs_returned, agg.observed_scans
                ),
                observed_scans: agg.observed_scans,
                total_keys_examined: agg.total_keys_examined,
                total_docs_returned: agg.total_docs_returned,
                avg_waste_ratio: waste,
            },
        ));
    }

    ranked.sort_by(|(w_a, rec_a), (w_b, rec_b)| {
        w_b.cmp(w_a)
            .then_with(|| rec_b.observed_scans.cmp(&rec_a.observed_scans))
            .then_with(|| rec_a.suggested_name.cmp(&rec_b.suggested_name))
    });
    ranked
        .into_iter()
        .take(max_results)
        .map(|(_, rec)| rec)
        .collect()
}
