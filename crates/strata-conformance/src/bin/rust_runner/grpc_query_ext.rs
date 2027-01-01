//! Extended query handlers (`history`, `aggregate`) for the native Rust conformance runner.

use serde_json::{Value, json};
use strata_conformance::protocol::RunnerResponse;
use stratadb_client::{
    AggregateOp, AggregateOptions, AggregateScalar, AggregateSpec, HistoryOptions, KeyspaceRef,
    StrataClient,
};

use super::codec::{map_client_error, parse_simple_key, parse_simple_pattern};

pub(crate) async fn handle_history(
    client: &StrataClient,
    ks: &KeyspaceRef,
    args: &Value,
) -> RunnerResponse {
    let Ok(key) = parse_simple_key(args.get("key")) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_KEY", "invalid key", false, 1);
    };
    let opts = HistoryOptions {
        limit: u32::try_from(args.get("limit").and_then(Value::as_u64).unwrap_or(100))
            .unwrap_or(100),
        ..HistoryOptions::default()
    };
    match client.history(ks, &key, opts).await {
        Ok(page) => {
            let entries: Vec<Value> = page
                .entries
                .iter()
                .map(|e| {
                    json!({
                        "json": e.json.as_deref()
                            .and_then(|b| serde_json::from_slice::<Value>(b).ok())
                            .unwrap_or(Value::Null),
                        "committed_at_micros": e.committed_at_micros,
                        "is_delete": e.deleted,
                        "version": { "epoch": e.version.epoch, "position": e.version.position }
                    })
                })
                .collect();
            RunnerResponse::success(json!({ "entries": entries }), 1)
        }
        Err(e) => map_client_error(&e, 1),
    }
}

pub(crate) async fn handle_aggregate(
    client: &StrataClient,
    ks: &KeyspaceRef,
    args: &Value,
) -> RunnerResponse {
    let pattern = parse_simple_pattern(args.get("pattern"));
    let group_by: Vec<String> = args
        .get("group_by")
        .and_then(Value::as_array)
        .map_or_default(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        });
    let metrics: Vec<AggregateSpec> = args
        .get("metrics")
        .and_then(Value::as_array)
        .map_or_default(|arr| arr.iter().map(parse_agg_spec).collect());
    let opts = AggregateOptions {
        filter_cel: args
            .get("filter_cel")
            .and_then(Value::as_str)
            .map(str::to_owned),
        group_by,
        metrics,
        include_metrics: args
            .get("include_metrics")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        ..AggregateOptions::default()
    };
    match client.aggregate(ks, &pattern, opts).await {
        Ok(res) => {
            let buckets: Vec<Value> = res
                .buckets
                .iter()
                .map(|b| {
                    let vals: serde_json::Map<String, Value> = b
                        .values
                        .iter()
                        .map(|(k, v)| (k.clone(), scalar_to_json(v)))
                        .collect();
                    json!({
                        "group_values": b.group_values,
                        "values": vals
                    })
                })
                .collect();
            RunnerResponse::success(
                json!({
                    "buckets": buckets,
                    "total_matched_docs": res.total_matched_docs
                }),
                1,
            )
        }
        Err(e) => map_client_error(&e, 1),
    }
}

fn parse_agg_spec(raw: &Value) -> AggregateSpec {
    let alias = raw
        .get("alias")
        .and_then(Value::as_str)
        .unwrap_or("val")
        .to_owned();
    let op = match raw.get("op").and_then(Value::as_str).unwrap_or("COUNT") {
        "SUM" | "sum" => AggregateOp::Sum,
        "MIN" | "min" => AggregateOp::Min,
        "MAX" | "max" => AggregateOp::Max,
        "AVG" | "avg" => AggregateOp::Avg,
        _ => AggregateOp::Count,
    };
    let field_path = raw
        .get("field_path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    AggregateSpec {
        alias,
        op,
        field_path,
    }
}

fn scalar_to_json(s: &AggregateScalar) -> Value {
    match s {
        AggregateScalar::Int(i) => json!(i),
        AggregateScalar::Float(f) => json!(f),
        AggregateScalar::Null | _ => Value::Null,
    }
}
