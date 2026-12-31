//! Native Rust SDK conformance runner implementing the stdio JSON-lines protocol
//! (`specs/conformance.md` §1.3) 100% through `strata-keys` and `stratadb_client::StrataClient`
//! (zero bespoke HTTP bypass).

mod codec;
mod grpc_admin;
mod grpc_data;
mod grpc_feed;
mod grpc_query_ext;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Result;
use serde_json::{Value, json};
use strata_conformance::parity::hex_encode;
use strata_conformance::protocol::{RunnerRequest, RunnerResponse};
use strata_keys::{KeyElement, PatternElem, decode_tuple, encode_tuple};
use stratadb_client::{
    AccessToken, ClientConfig, FieldNamingPolicy, FnTokenProvider, KeyspaceRef, StrataClient,
    parse_key_pattern_string, translate_field_name,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use self::codec::{
    handle_decrypt_field, handle_encrypt_field, hex_decode, map_client_error,
    parse_keyspace_override, parse_typed_element,
};

struct RunnerState {
    client: Option<StrataClient>,
    keyspace: KeyspaceRef,
    token_fetches: Arc<AtomicUsize>,
}

impl Default for RunnerState {
    fn default() -> Self {
        Self {
            client: None,
            keyspace: KeyspaceRef::new("default", "default"),
            token_fetches: Arc::new(AtomicUsize::new(0)),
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
        "close" => RunnerResponse::success(json!({"closed": true}), 1),
        op => handle_client_op(state, op, &req.args).await,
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
    state.client = None;

    let endpoint = args
        .get("grpc_url")
        .and_then(Value::as_str)
        .or_else(|| args.get("base_url").and_then(Value::as_str));
    let Some(endpoint) = endpoint else {
        return RunnerResponse::failure(
            "InvalidArgument",
            "MISSING_ENDPOINT",
            "configure requires grpc_url (or base_url)",
            false,
            1,
        );
    };

    let mut cfg = ClientConfig::new(endpoint);
    cfg.validate_on_start = false;
    if let Some(retries) = args.get("max_retries").and_then(Value::as_u64) {
        cfg.max_attempts = u32::try_from(retries.saturating_add(1)).unwrap_or(4);
    }
    if let Some(ms) = args.get("timeout_ms").and_then(Value::as_u64) {
        cfg.attempt_timeout = Duration::from_millis(ms);
    }
    if let Some(zone) = args.get("client_zone").and_then(Value::as_str) {
        cfg.zone = Some(zone.to_owned());
    }
    state.token_fetches = Arc::new(AtomicUsize::new(0));
    apply_auth_config(&mut cfg, args, Arc::clone(&state.token_fetches));

    match StrataClient::connect(cfg).await {
        Ok(client) => {
            state.client = Some(client);
            RunnerResponse::success(json!({"configured": true}), 1)
        }
        Err(err) => map_client_error(&err, 1),
    }
}

fn apply_auth_config(cfg: &mut ClientConfig, args: &Value, fetches: Arc<AtomicUsize>) {
    let refresh_tokens: Vec<String> = args
        .get("refresh_tokens")
        .and_then(Value::as_array)
        .map_or_default(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        });
    if !refresh_tokens.is_empty() {
        let tokens = Arc::new(refresh_tokens);
        let idx = Arc::new(AtomicUsize::new(0));
        cfg.token_provider = Some(FnTokenProvider::new(move |_| {
            let tokens = Arc::clone(&tokens);
            let idx = Arc::clone(&idx);
            let fetches = Arc::clone(&fetches);
            async move {
                fetches.fetch_add(1, Ordering::SeqCst);
                let pos = idx.fetch_add(1, Ordering::SeqCst).min(tokens.len() - 1);
                Ok(AccessToken::permanent(tokens[pos].clone()))
            }
        }));
    } else if let Some(tok) = args.get("bearer_token").and_then(Value::as_str) {
        cfg.bearer_token = Some(tok.to_owned());
    }
}

async fn handle_client_op(state: &RunnerState, op: &str, args: &Value) -> RunnerResponse {
    let Some(client) = &state.client else {
        return RunnerResponse::failure(
            "InvalidArgument",
            "NOT_CONFIGURED",
            "runner not configured with StrataClient endpoint",
            false,
            1,
        );
    };
    let ks = parse_keyspace_override(args, &state.keyspace);
    let fetches_before = state.token_fetches.load(Ordering::SeqCst);
    if let Some(resp) = grpc_admin::try_handle(client, &ks, op, args).await {
        return resp;
    }
    if let Some(mut resp) = grpc_data::try_handle(client, &ks, op, args).await {
        let extra_fetches = state
            .token_fetches
            .load(Ordering::SeqCst)
            .saturating_sub(fetches_before);
        if op == "get" && extra_fetches > 0 {
            resp.attempts = resp
                .attempts
                .saturating_add(u32::try_from(extra_fetches).unwrap_or(1));
        }
        return resp;
    }
    if let Some(resp) = grpc_feed::try_handle(client, &ks, op, args).await {
        return resp;
    }
    RunnerResponse::failure(
        "InvalidArgument",
        "UNKNOWN_OP",
        format!("unsupported runner op '{op}'"),
        false,
        1,
    )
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
