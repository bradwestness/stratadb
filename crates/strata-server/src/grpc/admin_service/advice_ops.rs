//! `StrataAdmin::GetIndexAdvice` handler merging per-node sampled advice summaries.

use std::num::NonZeroU64;

use strata_node::advice::{load_cluster_advice_summaries, merge_cluster_advice};
use strata_node::catalog::{IndexScope, KeyLevelKind, load_keyspace_schema};
use strata_proto::v1;
use strata_proto::validate::validate_keyspace_ref;
use strata_substrate::{Clock, Env};
use tokio::sync::watch;
use tonic::Status;

use crate::grpc::{ServerContext, map_catalog_error, map_proto_error, wait_for_shutdown};

const DEFAULT_GENERATION: NonZeroU64 = NonZeroU64::MIN;
const MAX_ADVICE_RESULTS: usize = 16;

pub(super) async fn get_index_advice_op(
    ctx: &ServerContext,
    req: v1::GetIndexAdviceRequest,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::GetIndexAdviceResponse, Status> {
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    let (namespace, keyspace) =
        validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
    let store = ctx.env.primary_store();
    let (schema, _) = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = load_keyspace_schema(store, DEFAULT_GENERATION, namespace, keyspace) => {
            res.map_err(|e| map_catalog_error(&e))?
        }
    };
    let now_ms = ctx.env.clock().wall().0 / 1_000;
    let summaries = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = load_cluster_advice_summaries(store, DEFAULT_GENERATION, now_ms) => {
            res.map_err(|e| Status::internal(e.to_string()))?
        }
    };
    let merged = merge_cluster_advice(&schema, &summaries, MAX_ADVICE_RESULTS);
    let recommendations = merged
        .into_iter()
        .map(|rec| {
            let scope = match rec.scope {
                IndexScope::Local => v1::IndexScope::Local,
                IndexScope::Global => v1::IndexScope::Global,
            };
            let key_levels = rec
                .key_levels
                .into_iter()
                .map(|lvl| v1::IndexKeyLevelSpec {
                    name: lvl.name,
                    level_type: key_level_kind_to_proto(lvl.level_type) as i32,
                    source_expr: lvl.source_expr,
                })
                .collect();
            v1::IndexRecommendation {
                suggested_name: rec.suggested_name,
                recommended_scope: scope as i32,
                key_levels,
                rationale: rec.rationale,
                observed_scans: rec.observed_scans,
            }
        })
        .collect();
    Ok(v1::GetIndexAdviceResponse { recommendations })
}

const fn key_level_kind_to_proto(kind: KeyLevelKind) -> v1::KeyLevelType {
    match kind {
        KeyLevelKind::String => v1::KeyLevelType::String,
        KeyLevelKind::Int64 => v1::KeyLevelType::Int64,
        KeyLevelKind::Uint64 => v1::KeyLevelType::Uint64,
        KeyLevelKind::Float64 => v1::KeyLevelType::Float64,
        KeyLevelKind::Bool => v1::KeyLevelType::Bool,
        KeyLevelKind::Bytes => v1::KeyLevelType::Bytes,
        KeyLevelKind::Uuid => v1::KeyLevelType::Uuid,
        KeyLevelKind::Timestamp => v1::KeyLevelType::Timestamp,
    }
}
