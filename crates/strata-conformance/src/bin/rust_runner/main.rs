//! Thin Rust SDK conformance runner implementing the stdio JSON-lines protocol
//! (`specs/conformance.md` §1.3) backed by `strata-keys` and `strata-client`.

mod codec;
mod http;

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use serde_json::{Value, json};
use strata_conformance::parity::hex_encode;
use strata_conformance::protocol::{RunnerRequest, RunnerResponse};
use strata_keys::{KeyElement, PatternElem, decode_tuple, encode_tuple};
use stratadb_client::{
    ClientConfig, DeleteOptions, FieldNamingPolicy, KeyspaceRef, PatchOptions, PutOptions,
    ReadMode, ScanOptions, StrataClient, parse_key_pattern_string, translate_field_name,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use self::codec::{
    handle_decrypt_field, handle_encrypt_field, hex_decode, map_client_error, parse_opt_version,
    parse_patch_ops, parse_simple_key, parse_simple_pattern, parse_typed_element,
};
use self::http::{HttpAuthState, handle_http_op};

struct RunnerState {
    base_url: Option<String>,
    grpc_client: Option<StrataClient>,
    keyspace: KeyspaceRef,
    max_retries: u32,
    http_auth: HttpAuthState,
}

impl Default for RunnerState {
    fn default() -> Self {
        Self {
            base_url: None,
            grpc_client: None,
            keyspace: KeyspaceRef::new("default", "default"),
            max_retries: 3,
            http_auth: HttpAuthState::default(),
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin);
    let mut state = RunnerState::default();
    let mut line = String::new();

    loop {
        line.clear();
        if reader.read_line(&mut line).await? == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let (is_close, resp) = match serde_json::from_str::<RunnerRequest>(trimmed) {
            Ok(req) => {
                let close = req.op == "close";
                (close, handle_request(&mut state, req).await)
            }
            Err(err) => (
                false,
                RunnerResponse::failure(
                    "InvalidArgument",
                    "BAD_RUNNER_JSON",
                    err.to_string(),
                    false,
                    1,
                ),
            ),
        };
        write_line(&mut stdout, &resp).await?;
        if is_close {
            break;
        }
    }
    Ok(())
}

async fn write_line(stdout: &mut tokio::io::Stdout, resp: &RunnerResponse) -> Result<()> {
    let mut out = serde_json::to_string(resp)?;
    out.push('\n');
    stdout.write_all(out.as_bytes()).await?;
    stdout.flush().await?;
    Ok(())
}

async fn handle_request(state: &mut RunnerState, req: RunnerRequest) -> RunnerResponse {
    match req.op.as_str() {
        "configure" => handle_configure(state, &req.args).await,
        "encode_key" => handle_encode_key(&req.args),
        "decode_key" => handle_decode_key(&req.args),
        "field_name" => handle_field_name(&req.args),
        "parse_pattern" => handle_parse_pattern(&req.args),
        "encrypt_field" => handle_encrypt_field(&req.args),
        "decrypt_field" => handle_decrypt_field(&req.args),
        "health" | "get_routing" | "describe_keyspace" | "create_keyspace" | "list_keyspaces"
        | "drop_keyspace" | "undrop_keyspace" | "list_consumers" | "drop_consumer"
        | "get_index_advice" | "put" | "get" | "get_as_of" | "get_many" | "patch" | "delete"
        | "batch" | "scan" | "explain" | "snapshot" | "history" | "aggregate" | "watch"
        | "ensure_consumer" | "subscribe" | "checkpoint" | "get_checkpoints" => {
            handle_data_op(state, &req.op, &req.args).await
        }
        "close" => RunnerResponse::success(json!({"closed": true}), 1),
        other => RunnerResponse::failure(
            "InvalidArgument",
            "UNKNOWN_OP",
            format!("unsupported runner op '{other}'"),
            false,
            1,
        ),
    }
}

async fn handle_configure(state: &mut RunnerState, args: &Value) -> RunnerResponse {
    let ns = args
        .get("namespace")
        .and_then(Value::as_str)
        .unwrap_or("default");
    let ks = args
        .get("keyspace")
        .and_then(Value::as_str)
        .unwrap_or("default");
    state.keyspace = KeyspaceRef::new(ns, ks);
    state.base_url = args
        .get("base_url")
        .and_then(Value::as_str)
        .map(str::to_owned);
    state.max_retries =
        u32::try_from(args.get("max_retries").and_then(Value::as_u64).unwrap_or(3)).unwrap_or(3);
    let refresh_tokens: Vec<String> = args
        .get("refresh_tokens")
        .and_then(Value::as_array)
        .map_or_default(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        });
    let bearer_token = if refresh_tokens.is_empty() {
        args.get("bearer_token")
            .and_then(Value::as_str)
            .map(str::to_owned)
    } else {
        None
    };
    state.http_auth = HttpAuthState {
        bearer_token,
        refresh_tokens: Arc::new(refresh_tokens),
        refresh_idx: Arc::new(AtomicUsize::new(0)),
    };
    state.grpc_client = None;

    if let Some(grpc_url) = args.get("grpc_url").and_then(Value::as_str) {
        let mut cfg = ClientConfig::new(grpc_url);
        if let Some(ms) = args.get("timeout_ms").and_then(Value::as_u64) {
            cfg.attempt_timeout = Duration::from_millis(ms);
        }
        match StrataClient::connect(cfg).await {
            Ok(client) => state.grpc_client = Some(client),
            Err(err) => return map_client_error(&err, 1),
        }
    }
    RunnerResponse::success(json!({"configured": true}), 1)
}

fn handle_encode_key(args: &Value) -> RunnerResponse {
    let Some(arr) = args.get("elements").and_then(Value::as_array) else {
        return RunnerResponse::failure(
            "InvalidArgument",
            "MISSING_ELEMENTS",
            "missing elements array",
            false,
            1,
        );
    };
    let mut elements = Vec::with_capacity(arr.len());
    for item in arr {
        match parse_typed_element(item) {
            Ok(el) => elements.push(el),
            Err(err) => {
                return RunnerResponse::failure(
                    "InvalidArgument",
                    "BAD_KEY_ELEMENT",
                    err.to_string(),
                    false,
                    1,
                );
            }
        }
    }
    match encode_tuple(&elements) {
        Ok(bytes) => RunnerResponse::success(json!({ "hex": hex_encode(&bytes) }), 1),
        Err(err) => RunnerResponse::failure(
            "InvalidArgument",
            "KEY_ENCODE_ERROR",
            err.to_string(),
            false,
            1,
        ),
    }
}

fn handle_decode_key(args: &Value) -> RunnerResponse {
    let Some(hex) = args.get("hex").and_then(Value::as_str) else {
        return RunnerResponse::failure("InvalidArgument", "MISSING_HEX", "missing hex", false, 1);
    };
    let Ok(raw) = hex_decode(hex) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_HEX", "invalid hex", false, 1);
    };
    match decode_tuple(&raw) {
        Ok(tuple) => RunnerResponse::success(json!({ "count": tuple.len() }), 1),
        Err(err) => {
            RunnerResponse::failure("InvalidArgument", "DECODE_ERROR", err.to_string(), false, 1)
        }
    }
}

fn handle_field_name(args: &Value) -> RunnerResponse {
    let name = args.get("name").and_then(Value::as_str).unwrap_or("");
    let policy = match args.get("policy").and_then(Value::as_str) {
        Some("camel_case" | "camelCase") => FieldNamingPolicy::CamelCase,
        Some("snake_case" | "snakeCase") => FieldNamingPolicy::SnakeCase,
        Some("pascal_case" | "PascalCase") => FieldNamingPolicy::PascalCase,
        _ => FieldNamingPolicy::Exact,
    };
    RunnerResponse::success(
        json!({ "translated": translate_field_name(name, policy) }),
        1,
    )
}

fn handle_parse_pattern(args: &Value) -> RunnerResponse {
    let raw = args.get("pattern").and_then(Value::as_str).unwrap_or("");
    let pattern = match parse_key_pattern_string(raw) {
        Ok(p) => p,
        Err(err) => return map_client_error(&err, 1),
    };
    let parts: Vec<Value> = pattern
        .0
        .into_iter()
        .map(|el| match el {
            PatternElem::Any => json!("*"),
            PatternElem::Eq(KeyElement::String(s)) => json!(s),
            PatternElem::Eq(KeyElement::Int64(i)) => json!(i),
            PatternElem::Eq(_) => json!("?"),
        })
        .collect();
    RunnerResponse::success(json!({ "elements": parts }), 1)
}

async fn handle_data_op(state: &RunnerState, op: &str, args: &Value) -> RunnerResponse {
    if let Some(client) = &state.grpc_client {
        return handle_grpc_op(client, &state.keyspace, op, args).await;
    }
    if let Some(base_url) = &state.base_url {
        return handle_http_op(
            base_url,
            &state.keyspace,
            state.max_retries,
            &state.http_auth,
            op,
            args,
        )
        .await;
    }
    RunnerResponse::failure(
        "InvalidArgument",
        "NOT_CONFIGURED",
        "runner not configured with grpc_url or base_url",
        false,
        1,
    )
}

async fn handle_grpc_op(
    client: &StrataClient,
    ks: &KeyspaceRef,
    op: &str,
    args: &Value,
) -> RunnerResponse {
    match op {
        "health" => match client.health().await {
            Ok(h) => RunnerResponse::success(
                json!({"node_id": h.node_id, "zone": h.zone, "ready": h.ready}),
                1,
            ),
            Err(e) => map_client_error(&e, 1),
        },
        "put" => grpc_put(client, ks, args).await,
        "get" => grpc_get(client, ks, args).await,
        "patch" => grpc_patch(client, ks, args).await,
        "delete" => grpc_delete(client, ks, args).await,
        "scan" => grpc_scan(client, ks, args).await,
        "explain" => grpc_explain(client, ks, args).await,
        _ => RunnerResponse::failure("InvalidArgument", "UNSUPPORTED_GRPC_OP", op, false, 1),
    }
}

async fn grpc_put(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let Ok(key) = parse_simple_key(args.get("key")) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_KEY", "invalid key", false, 1);
    };
    let body = Bytes::from(
        serde_json::to_vec(args.get("json").unwrap_or(&Value::Null)).unwrap_or_default(),
    );
    let put_opts = PutOptions {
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
    match client.put(ks, &key, body, put_opts).await {
        Ok(out) => RunnerResponse::success(
            json!({
                "version": {"epoch": out.version.epoch, "position": out.version.position},
                "deduplicated": out.deduplicated
            }),
            out.attempts,
        ),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn grpc_get(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let Ok(key) = parse_simple_key(args.get("key")) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_KEY", "invalid key", false, 1);
    };
    let mode = match args.get("consistency").and_then(Value::as_str) {
        Some("linearizable" | "LINEARIZABLE") => Some(ReadMode::Linearizable),
        Some("eventual" | "EVENTUAL") => Some(ReadMode::Eventual),
        _ => None,
    };
    match client.get(ks, &key, mode).await {
        Ok(Some(doc)) => RunnerResponse::success(
            json!({
                "document": {
                    "json": serde_json::from_slice::<Value>(&doc.json).unwrap_or(Value::Null),
                    "version": {"epoch": doc.version.epoch, "position": doc.version.position}
                }
            }),
            1,
        ),
        Ok(None) => RunnerResponse::success(json!({ "document": Value::Null }), 1),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn grpc_patch(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let Ok(key) = parse_simple_key(args.get("key")) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_KEY", "invalid key", false, 1);
    };
    let Ok(patch_ops) = parse_patch_ops(args.get("ops")) else {
        return RunnerResponse::failure(
            "InvalidArgument",
            "BAD_OPS",
            "invalid patch ops",
            false,
            1,
        );
    };
    let options = PatchOptions {
        precondition_cel: args
            .get("precondition_cel")
            .and_then(Value::as_str)
            .map(str::to_owned),
        if_version: parse_opt_version(args.get("if_version")),
        idempotency_key: args
            .get("idempotency_key")
            .and_then(Value::as_str)
            .map(str::to_owned),
        return_document: true,
        ..PatchOptions::default()
    };
    match client.patch(ks, &key, &patch_ops, options).await {
        Ok(out) => RunnerResponse::success(
            json!({
                "version": {"epoch": out.version.epoch, "position": out.version.position},
                "deduplicated": out.deduplicated
            }),
            out.attempts,
        ),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn grpc_delete(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let Ok(key) = parse_simple_key(args.get("key")) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_KEY", "invalid key", false, 1);
    };
    let del_opts = DeleteOptions {
        if_version: parse_opt_version(args.get("if_version")),
        idempotency_key: args
            .get("idempotency_key")
            .and_then(Value::as_str)
            .map(str::to_owned),
        ..DeleteOptions::default()
    };
    match client.delete(ks, &key, del_opts).await {
        Ok(out) => RunnerResponse::success(
            json!({ "deleted": out.deleted, "deduplicated": out.deduplicated }),
            out.attempts,
        ),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn grpc_scan(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let pattern = parse_simple_pattern(args.get("pattern"));
    let scan_opts = ScanOptions {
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
    match client.scan(ks, &pattern, scan_opts).await {
        Ok(page) => {
            let docs: Vec<Value> = page
                .documents
                .iter()
                .map(|d| {
                    json!({
                        "json": serde_json::from_slice::<Value>(&d.json).unwrap_or(Value::Null),
                        "version": {"epoch": d.version.epoch, "position": d.version.position}
                    })
                })
                .collect();
            RunnerResponse::success(
                json!({ "documents": docs, "filter_errors": page.filter_errors }),
                1,
            )
        }
        Err(e) => map_client_error(&e, 1),
    }
}

async fn grpc_explain(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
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
                "pruned_partition_ids": plan.pruned_partition_ids,
                "reverse": plan.reverse
            }),
            1,
        ),
        Err(e) => map_client_error(&e, 1),
    }
}
