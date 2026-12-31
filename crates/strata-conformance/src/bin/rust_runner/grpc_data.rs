//! Data RPC handlers for the native Rust conformance runner backed by [`StrataClient`].

use bytes::Bytes;
use serde_json::{Value, json};
use strata_conformance::protocol::RunnerResponse;
use strata_keys::KeyElement;
use stratadb_client::{
    BatchMutation, DeleteOptions, IndexScanOptions, KeyspaceRef, PatchOptions, PutOptions,
    ReadMode, ScanOptions, StrataClient,
};

use super::codec::{
    doc_to_json, map_client_error, parse_opt_version, parse_patch_ops, parse_simple_key,
    parse_simple_pattern,
};
use super::grpc_query_ext::{handle_aggregate, handle_history};

pub(crate) async fn try_handle(
    client: &StrataClient,
    ks: &KeyspaceRef,
    op: &str,
    args: &Value,
) -> Option<RunnerResponse> {
    let resp = match op {
        "put" => handle_put(client, ks, args).await,
        "get" => handle_get(client, ks, args).await,
        "get_as_of" => handle_get_as_of(client, ks, args).await,
        "get_many" => handle_get_many(client, ks, args).await,
        "patch" => handle_patch(client, ks, args).await,
        "delete" => handle_delete(client, ks, args).await,
        "delete_range" => handle_delete_range(client, ks, args).await,
        "batch" => handle_batch(client, ks, args).await,
        "scan" => handle_scan(client, ks, args).await,
        "index_scan" => handle_index_scan(client, ks, args).await,
        "explain" => handle_explain(client, ks, args).await,
        "snapshot" => handle_snapshot(client, ks, args).await,
        "history" => handle_history(client, ks, args).await,
        "aggregate" => handle_aggregate(client, ks, args).await,
        _ => return None,
    };
    Some(resp)
}

async fn handle_put(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let Ok(key) = parse_simple_key(args.get("key")) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_KEY", "invalid key", false, 1);
    };
    let body = Bytes::from(
        serde_json::to_vec(args.get("json").unwrap_or(&Value::Null)).unwrap_or_default(),
    );
    let opts = PutOptions {
        if_version: parse_opt_version(args.get("if_version")),
        if_not_exists: args
            .get("if_not_exists")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        idempotency_key: args
            .get("idempotency_key")
            .and_then(Value::as_str)
            .map(str::to_owned),
        ttl_seconds: args.get("ttl_seconds").and_then(Value::as_u64),
        ..PutOptions::default()
    };
    match client.put(ks, &key, body, opts).await {
        Ok(out) => RunnerResponse::success(
            json!({
                "version": { "epoch": out.version.epoch, "position": out.version.position },
                "deduplicated": out.deduplicated
            }),
            out.attempts,
        ),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_get(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let Ok(key) = parse_simple_key(args.get("key")) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_KEY", "invalid key", false, 1);
    };
    let mode = match args.get("consistency").and_then(Value::as_str) {
        Some("linearizable" | "LINEARIZABLE") => Some(ReadMode::Linearizable),
        Some("eventual" | "EVENTUAL") => Some(ReadMode::Eventual),
        _ => None,
    };
    match client.get(ks, &key, mode).await {
        Ok(Some(doc)) => RunnerResponse::success(json!({ "document": doc_to_json(&doc) }), 1),
        Ok(None) => RunnerResponse::success(json!({ "document": Value::Null }), 1),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_get_as_of(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let Ok(key) = parse_simple_key(args.get("key")) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_KEY", "invalid key", false, 1);
    };
    let Some(as_of) = args.get("as_of_micros").and_then(Value::as_i64) else {
        return RunnerResponse::failure(
            "InvalidArgument",
            "MISSING_AS_OF",
            "missing as_of_micros",
            false,
            1,
        );
    };
    match client.get_as_of(ks, &key, as_of, None).await {
        Ok(Some(doc)) => RunnerResponse::success(json!({ "document": doc_to_json(&doc) }), 1),
        Ok(None) => RunnerResponse::success(json!({ "document": Value::Null }), 1),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_get_many(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let Some(arr) = args.get("keys").and_then(Value::as_array) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_KEYS", "missing keys", false, 1);
    };
    let mut keys: Vec<Vec<KeyElement>> = Vec::with_capacity(arr.len());
    for raw in arr {
        match parse_simple_key(Some(raw)) {
            Ok(k) => keys.push(k),
            Err(_) => {
                return RunnerResponse::failure(
                    "InvalidArgument",
                    "BAD_KEY",
                    "invalid key in get_many",
                    false,
                    1,
                );
            }
        }
    }
    match client.get_many(ks, &keys, None, None).await {
        Ok(results) => {
            let items: Vec<Value> = results
                .iter()
                .map(|opt| match opt {
                    Some(doc) => json!({ "found": true, "document": doc_to_json(doc) }),
                    None => json!({ "found": false, "document": Value::Null }),
                })
                .collect();
            RunnerResponse::success(json!({ "items": items }), 1)
        }
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_patch(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let Ok(key) = parse_simple_key(args.get("key")) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_KEY", "invalid key", false, 1);
    };
    let Ok(ops) = parse_patch_ops(args.get("ops")) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_OPS", "invalid ops", false, 1);
    };
    let patch_opts = PatchOptions {
        precondition_cel: args
            .get("precondition_cel")
            .and_then(Value::as_str)
            .map(str::to_owned),
        if_version: parse_opt_version(args.get("if_version")),
        idempotency_key: args
            .get("idempotency_key")
            .and_then(Value::as_str)
            .map(str::to_owned),
        ttl_seconds: args.get("ttl_seconds").and_then(Value::as_u64),
        return_document: true,
        ..PatchOptions::default()
    };
    match client.patch(ks, &key, &ops, patch_opts).await {
        Ok(out) => RunnerResponse::success(
            json!({
                "version": { "epoch": out.version.epoch, "position": out.version.position },
                "deduplicated": out.deduplicated
            }),
            out.attempts,
        ),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_delete(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let Ok(key) = parse_simple_key(args.get("key")) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_KEY", "invalid key", false, 1);
    };
    let opts = DeleteOptions {
        if_version: parse_opt_version(args.get("if_version")),
        idempotency_key: args
            .get("idempotency_key")
            .and_then(Value::as_str)
            .map(str::to_owned),
        ..DeleteOptions::default()
    };
    match client.delete(ks, &key, opts).await {
        Ok(out) => RunnerResponse::success(
            json!({ "deleted": out.deleted, "deduplicated": out.deduplicated }),
            out.attempts,
        ),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_delete_range(
    client: &StrataClient,
    ks: &KeyspaceRef,
    args: &Value,
) -> RunnerResponse {
    let start = args
        .get("start_key")
        .and_then(|v| parse_simple_key(Some(v)).ok());
    let end = args
        .get("end_key")
        .and_then(|v| parse_simple_key(Some(v)).ok());
    let max_deletes =
        u32::try_from(args.get("max_deletes").and_then(Value::as_u64).unwrap_or(0)).unwrap_or(0);
    match client
        .delete_range(ks, start.as_deref(), end.as_deref(), max_deletes, None)
        .await
    {
        Ok(out) => RunnerResponse::success(
            json!({
                "deleted_count": out.deleted_count,
                "has_more": out.has_more,
            }),
            out.attempts,
        ),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_batch(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let Some(arr) = args.get("ops").and_then(Value::as_array) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_OPS", "missing ops", false, 1);
    };
    let mut ops = Vec::with_capacity(arr.len());
    for raw in arr {
        let kind = raw.get("op").and_then(Value::as_str).unwrap_or("");
        let Ok(key) = parse_simple_key(raw.get("key")) else {
            return RunnerResponse::failure(
                "InvalidArgument",
                "BAD_KEY",
                "bad batch key",
                false,
                1,
            );
        };
        match kind {
            "put" => {
                let body = Bytes::from(
                    serde_json::to_vec(raw.get("json").unwrap_or(&Value::Null)).unwrap_or_default(),
                );
                ops.push(BatchMutation::Put {
                    key,
                    json: body,
                    options: PutOptions {
                        if_version: parse_opt_version(raw.get("if_version")),
                        if_not_exists: raw
                            .get("if_not_exists")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        ttl_seconds: raw.get("ttl_seconds").and_then(Value::as_u64),
                        ..PutOptions::default()
                    },
                });
            }
            "delete" => ops.push(BatchMutation::Delete {
                key,
                options: DeleteOptions {
                    if_version: parse_opt_version(raw.get("if_version")),
                    ..DeleteOptions::default()
                },
            }),
            _ => {
                return RunnerResponse::failure(
                    "InvalidArgument",
                    "BAD_BATCH_OP",
                    format!("unsupported batch op '{kind}'"),
                    false,
                    1,
                );
            }
        }
    }
    let idem = args
        .get("idempotency_key")
        .and_then(Value::as_str)
        .map(str::to_owned);
    match client.batch(ks, &ops, idem, None).await {
        Ok(out) => RunnerResponse::success(
            json!({
                "committed_epoch": out.version.epoch,
                "committed_position": out.version.position,
                "deduplicated": out.deduplicated
            }),
            out.attempts,
        ),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_scan(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let pattern = parse_simple_pattern(args.get("pattern"));
    let opts = ScanOptions {
        filter_cel: args
            .get("filter_cel")
            .and_then(Value::as_str)
            .map(str::to_owned),
        limit: u32::try_from(args.get("limit").and_then(Value::as_u64).unwrap_or(100))
            .unwrap_or(100),
        populate_metrics: args
            .get("include_metrics")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        reverse: args
            .get("reverse")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        ..ScanOptions::default()
    };
    match client.scan(ks, &pattern, opts).await {
        Ok(page) => {
            let docs: Vec<Value> = page.documents.iter().map(doc_to_json).collect();
            RunnerResponse::success(
                json!({ "documents": docs, "filter_errors": page.filter_errors }),
                page.attempts,
            )
        }
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_index_scan(
    client: &StrataClient,
    ks: &KeyspaceRef,
    args: &Value,
) -> RunnerResponse {
    let index_name = args.get("index_name").and_then(Value::as_str).unwrap_or("");
    let pattern = parse_simple_pattern(args.get("pattern"));
    let opts = IndexScanOptions {
        limit: u32::try_from(args.get("limit").and_then(Value::as_u64).unwrap_or(100))
            .unwrap_or(100),
        allow_partial: args
            .get("allow_partial")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        ..IndexScanOptions::default()
    };
    match client.index_scan(ks, index_name, &pattern, opts).await {
        Ok(found) => {
            let docs: Vec<Value> = found.iter().map(doc_to_json).collect();
            RunnerResponse::success(json!({ "documents": docs }), 1)
        }
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_explain(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let pattern = parse_simple_pattern(args.get("pattern"));
    let filter = args
        .get("filter_cel")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let reverse = args
        .get("reverse")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    match client.explain(ks, &pattern, filter, reverse).await {
        Ok(plan) => RunnerResponse::success(
            json!({
                "mode": plan.mode,
                "routing_version": plan.routing_version,
                "pruned_partition_ids": plan.pruned_partition_ids,
                "reverse": plan.reverse
            }),
            1,
        ),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_snapshot(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let batch_size =
        u32::try_from(args.get("batch_size").and_then(Value::as_u64).unwrap_or(50)).unwrap_or(50);
    match client.snapshot_with_handoff(ks, batch_size).await {
        Ok(res) => {
            let docs: Vec<Value> = res.documents.iter().map(doc_to_json).collect();
            RunnerResponse::success(
                json!({ "documents": docs, "cursor_token": res.cursor_token }),
                1,
            )
        }
        Err(e) => map_client_error(&e, 1),
    }
}
