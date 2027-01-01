//! Built-in Alpine Precision Observability Portal & optional Document Explorer (`GET /`).
//!
//! Honors `[network.web_ui]` (`WebUiMode`):
//! - `Observability` (production default): read-only telemetry, latency histograms, partition
//!   health, and index advice with zero document browsing/editing DOM or scripts.
//! - `ReadOnly`: observability portal plus hierarchical Namespace/Keyspace/Prefix Document
//!   Explorer (browse and scan only, no write controls).
//! - `Full` (`dev` default): observability portal plus read/write Document Explorer.
//! - `Disabled`: `GET /` and `/v1/console/catalog` return `404 Not Found`.

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use serde_json::{Value, json};
use strata_node::catalog::{KeyspaceState, list_all_keyspace_schemas};
use strata_node::security::AccessLevel;
use strata_substrate::Env;

use crate::config::WebUiMode;
use crate::grpc::ServerContext;

use super::{HttpAuth, HttpResponse};

const CONSOLE_CSS: &str = include_str!("inspector/console.css");
const CONSOLE_JS: &str = include_str!("inspector/console.js");
const CONSOLE_SHELL_HTML: &str = include_str!("inspector/console_shell.html");
const EXPLORER_CEL_JS: &str = include_str!("inspector/console_explorer_cel.js");
const EXPLORER_JS: &str = include_str!("inspector/console_explorer.js");
const BRAND_ICON_PNG: &[u8] = include_bytes!("inspector/icon.png");

/// Serves `GET /` and `GET /index.html` according to `ctx.web_ui`.
pub(super) fn handle_console(ctx: &Arc<ServerContext>) -> HttpResponse {
    if ctx.web_ui == WebUiMode::Disabled {
        return HttpResponse::json(
            404,
            "Not Found",
            &json!({
                "code": "NotFound",
                "reason": "WEB_UI_DISABLED",
                "message": "built-in web console is disabled on this node"
            }),
        );
    }
    let mut resp = HttpResponse::html(cached_console_html(ctx.web_ui));
    resp.extra_headers
        .push(("X-Content-Type-Options".to_owned(), "nosniff".to_owned()));
    resp.extra_headers.push((
        "Content-Security-Policy".to_owned(),
        "default-src 'self'; script-src 'self'; style-src 'self'; style-src-attr 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'".to_owned(),
    ));
    resp
}

/// Serves embedded console stylesheet and JS bundles under `/assets/*` with strict `nosniff`
/// headers so the web console CSP can enforce `script-src 'self'` without `'unsafe-inline'`.
pub(super) fn handle_static_asset(ctx: &Arc<ServerContext>, path: &str) -> HttpResponse {
    if path == "/assets/icon.png" {
        return handle_icon(ctx);
    }
    if ctx.web_ui == WebUiMode::Disabled {
        return HttpResponse::json(
            404,
            "Not Found",
            &json!({
                "code": "NotFound",
                "reason": "WEB_UI_DISABLED",
                "message": "built-in web console is disabled on this node"
            }),
        );
    }
    let show_explorer = matches!(ctx.web_ui, WebUiMode::ReadOnly | WebUiMode::Full);
    let (content_type, body): (&'static str, &'static str) = match path {
        "/assets/console.css" => ("text/css; charset=utf-8", CONSOLE_CSS),
        "/assets/console.js" => ("application/javascript; charset=utf-8", CONSOLE_JS),
        "/assets/console_explorer_cel.js" if show_explorer => {
            ("application/javascript; charset=utf-8", EXPLORER_CEL_JS)
        }
        "/assets/console_explorer.js" if show_explorer => {
            ("application/javascript; charset=utf-8", EXPLORER_JS)
        }
        _ => {
            return HttpResponse::json(
                404,
                "Not Found",
                &json!({
                    "code": "NotFound",
                    "reason": "ASSET_NOT_FOUND",
                    "message": format!("console asset {path} is not enabled")
                }),
            );
        }
    };
    HttpResponse {
        status: 200,
        reason: "OK",
        content_type,
        extra_headers: vec![
            ("Cache-Control".to_owned(), "public, max-age=300".to_owned()),
            ("X-Content-Type-Options".to_owned(), "nosniff".to_owned()),
        ],
        body: body.as_bytes().to_vec(),
    }
}

/// Serves the embedded StrataDB brand icon at `GET /assets/icon.png` and `GET /favicon.ico`.
pub(super) fn handle_icon(ctx: &Arc<ServerContext>) -> HttpResponse {
    if ctx.web_ui == WebUiMode::Disabled {
        return HttpResponse::json(
            404,
            "Not Found",
            &json!({
                "code": "NotFound",
                "reason": "WEB_UI_DISABLED",
                "message": "built-in web console is disabled on this node"
            }),
        );
    }
    HttpResponse {
        status: 200,
        reason: "OK",
        content_type: "image/png",
        extra_headers: vec![
            (
                "Cache-Control".to_owned(),
                "public, max-age=86400".to_owned(),
            ),
            ("X-Content-Type-Options".to_owned(), "nosniff".to_owned()),
        ],
        body: BRAND_ICON_PNG.to_vec(),
    }
}

fn cached_console_html(mode: WebUiMode) -> &'static str {
    static OBS: OnceLock<String> = OnceLock::new();
    static RO: OnceLock<String> = OnceLock::new();
    static FULL: OnceLock<String> = OnceLock::new();
    match mode {
        WebUiMode::Observability => OBS.get_or_init(|| render_console_html(mode)),
        WebUiMode::ReadOnly => RO.get_or_init(|| render_console_html(mode)),
        WebUiMode::Full | WebUiMode::Disabled => FULL.get_or_init(|| render_console_html(mode)),
    }
}

/// Serves `GET /v1/console/catalog` listing namespaces and active keyspaces visible to the caller.
pub(super) async fn handle_catalog(ctx: &Arc<ServerContext>, auth: HttpAuth<'_>) -> HttpResponse {
    if ctx.web_ui == WebUiMode::Disabled {
        return HttpResponse::json(
            404,
            "Not Found",
            &json!({
                "code": "NotFound",
                "reason": "WEB_UI_DISABLED",
                "message": "built-in web console is disabled on this node"
            }),
        );
    }
    let auth_enabled = ctx.is_auth_enabled_fast();
    let verified_caller = if auth_enabled {
        if auth.auth_header.is_none() && auth.peer_cert.is_none() {
            return HttpResponse::json(
                200,
                "OK",
                &json!({ "namespaces": [], "auth_required": true }),
            );
        }
        match ctx
            .verify_http_caller(auth.auth_header, auth.peer_cert)
            .await
        {
            Ok(caller) => caller,
            Err(status) => return super::codec::status_to_http(&status),
        }
    } else {
        None
    };

    let active_schemas: Vec<_> =
        match list_all_keyspace_schemas(ctx.env.primary_store(), ctx.generation()).await {
            Ok(schemas) => schemas
                .into_iter()
                .filter(|s| s.state == KeyspaceState::Active)
                .collect(),
            Err(_) => Vec::new(),
        };

    let mut targets = Vec::with_capacity(1 + active_schemas.len());
    targets.push((ctx.namespace.clone(), Some(ctx.keyspace.clone())));
    for s in &active_schemas {
        targets.push((s.namespace.clone(), Some(s.keyspace.clone())));
    }
    let allowed = if let Some(ref caller) = verified_caller {
        ctx.check_verified_caller_access(caller, &targets, AccessLevel::Read)
            .await
    } else {
        vec![true; targets.len()]
    };

    let mut grouped: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    if allowed.first().copied().unwrap_or(false) {
        grouped
            .entry(ctx.namespace.clone())
            .or_default()
            .push(json!({
                "name": ctx.keyspace,
                "tier_profile": "full",
                "key_levels": [],
                "indexes": 0,
            }));
    }
    for (idx, schema) in active_schemas.into_iter().enumerate() {
        if !allowed.get(idx + 1).copied().unwrap_or(false) {
            continue;
        }
        let levels: Vec<Value> = schema
            .key_levels
            .iter()
            .map(|l| json!({ "name": l.name, "level_type": format!("{:?}", l.level_type) }))
            .collect();
        let entry = grouped.entry(schema.namespace.clone()).or_default();
        entry.retain(|item| item["name"] != schema.keyspace);
        entry.push(json!({
            "name": schema.keyspace,
            "tier_profile": format!("{:?}", schema.tier_profile),
            "key_levels": levels,
            "indexes": schema.indexes.len(),
        }));
    }
    let namespaces: Vec<Value> = grouped
        .into_iter()
        .map(|(name, keyspaces)| json!({ "name": name, "keyspaces": keyspaces }))
        .collect();
    HttpResponse::json(200, "OK", &json!({ "namespaces": namespaces }))
}

/// Serves `GET /v1/console/cluster` from the node's in-memory zero-seed peer discovery cache
/// without issuing any extra object-store calls or inter-node RPCs.
pub(super) async fn handle_cluster(ctx: &Arc<ServerContext>, auth: HttpAuth<'_>) -> HttpResponse {
    if ctx.web_ui == WebUiMode::Disabled {
        return HttpResponse::json(
            404,
            "Not Found",
            &json!({
                "code": "NotFound",
                "reason": "WEB_UI_DISABLED",
                "message": "built-in web console is disabled on this node"
            }),
        );
    }
    if ctx.is_auth_enabled_fast() {
        if auth.auth_header.is_none() && auth.peer_cert.is_none() {
            return HttpResponse::json(
                200,
                "OK",
                &json!({
                    "self_node_id": "",
                    "nodes": [],
                    "auth_required": true
                }),
            );
        }
        if let Err(status) = ctx
            .authorize_http_cluster_admin(auth.auth_header, auth.peer_cert)
            .await
        {
            return super::codec::status_to_http(&status);
        }
    }
    let mut peers = ctx.peer_discovery.snapshot();
    peers.sort_by(|a, b| {
        (b.node_id == ctx.node_id)
            .cmp(&(a.node_id == ctx.node_id))
            .then_with(|| a.node_id.cmp(&b.node_id))
    });
    let mut nodes: Vec<Value> = peers
        .into_iter()
        .map(|p| {
            let is_self = p.node_id == ctx.node_id;
            let profiles: Vec<String> = p
                .capabilities
                .profiles
                .iter()
                .map(|pr| format!("{pr:?}").to_ascii_lowercase())
                .collect();
            json!({
                "node_id": p.node_id,
                "is_self": is_self,
                "zone": p.zone,
                "advertise_addr": p.advertise_addr.as_str(),
                "live": p.live,
                "draining": p.capabilities.draining,
                "profiles": profiles,
                "log_device": p.capabilities.log_device,
                "incarnation": p.incarnation,
                "heartbeat_seq": p.heartbeat_seq,
                "owned_partitions": p.owned_partitions,
            })
        })
        .collect();
    if nodes.is_empty() {
        nodes.push(json!({
            "node_id": ctx.node_id,
            "is_self": true,
            "zone": ctx.zone,
            "advertise_addr": ctx.advertise_addr.as_str(),
            "live": ctx.is_ready(),
            "draining": ctx.is_draining(),
            "profiles": [],
            "log_device": "local",
            "incarnation": 1,
            "heartbeat_seq": 0,
            "owned_partitions": 0,
        }));
    }
    HttpResponse::json(
        200,
        "OK",
        &json!({ "self_node_id": ctx.node_id, "nodes": nodes }),
    )
}

fn render_console_html(mode: WebUiMode) -> String {
    let (mode_attr, mode_badge) = match mode {
        WebUiMode::Observability => ("observability", "Observability"),
        WebUiMode::ReadOnly => ("read-only", "Read-Only Explorer"),
        WebUiMode::Full => ("full", "Full Dev"),
        WebUiMode::Disabled => ("disabled", "Disabled"),
    };
    let show_explorer = matches!(mode, WebUiMode::ReadOnly | WebUiMode::Full);
    let explorer_tab = if show_explorer {
        r#"<button class="tab-btn" data-view="view-explorer"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M20 20a2 2 0 0 0 2-2V8a2 2 0 0 0-2-2h-7.9a2 2 0 0 1-1.69-.9L9.6 3.9A2 2 0 0 0 7.93 3H4a2 2 0 0 0-2 2v13a2 2 0 0 0 2 2Z"/></svg>Document Explorer</button>"#
    } else {
        ""
    };
    let put_section = if mode == WebUiMode::Full {
        PUT_SECTION_HTML
    } else {
        ""
    };
    let explorer_view = if show_explorer {
        EXPLORER_VIEW_HTML.replace("__PUT_SECTION__", put_section)
    } else {
        String::new()
    };
    let explorer_script = if show_explorer {
        "<script defer src=\"/assets/console_explorer_cel.js\"></script>\n<script defer src=\"/assets/console_explorer.js\"></script>"
    } else {
        ""
    };

    CONSOLE_SHELL_HTML
        .replace("__MODE_ATTR__", mode_attr)
        .replace("__MODE_BADGE__", mode_badge)
        .replace("__EXPLORER_TAB__", explorer_tab)
        .replace("__EXPLORER_VIEW__", &explorer_view)
        .replace("__EXPLORER_SCRIPT__", explorer_script)
}

const EXPLORER_VIEW_HTML: &str = r#"
  <section id="view-explorer" class="view">
    <div class="explorer-grid">
      <aside class="tree-panel">
        <div class="tree-section"><span>Namespaces &amp; Keyspaces</span></div>
        <div id="navTree"><div class="empty-state">Loading tree...</div></div>
      </aside>
      <div class="explorer-main">
        <div class="card">
          <div id="crumbBar" class="crumb-bar"></div>
          <div class="query-row">
            <input id="expPattern" class="input" value="*" placeholder="tuple pattern (e.g. electronics, audio, *)" style="flex:1.1" />
            <input id="expCel" class="input" value="" placeholder="CEL filter (e.g. doc.price >= 100 && doc.in_stock == true)" style="flex:1.3" />
            <button id="celClearBtn" class="btn" type="button" style="display:none">Clear</button>
            <button id="expScanBtn" class="btn primary"><svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="11" cy="11" r="8"/><path d="m21 21-4.3-4.3"/></svg>Scan</button>
          </div>
          <div class="cel-builder">
            <span class="cel-label">Filter</span>
            <select id="celField" class="select-sm" aria-label="Document field"></select>
            <select id="celOp" class="select-sm" aria-label="Filter operator"></select>
            <input id="celVal" class="input-sm" list="celValHints" placeholder="value..." aria-label="Filter value" />
            <datalist id="celValHints"></datalist>
            <button id="celAddBtn" class="btn-sm" type="button"><svg width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M5 12h14"/><path d="M12 5v14"/></svg>Add</button>
            <div id="celChips" class="cel-chips"></div>
          </div>
          <div id="expMetrics" class="metrics-strip"></div>
          <div class="doc-split">
            <div id="expDocList" class="doc-list"><div class="empty-state">Select a keyspace or run a scan.</div></div>
            <div class="doc-inspector-pane">
              <div class="doc-inspector-head">
                <span id="expDocMeta" class="card-meta">Select a document</span>
                <button id="copyJsonBtn" class="btn-sm" type="button" aria-label="Copy JSON"><svg width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect width="14" height="14" x="8" y="8" rx="2"/><path d="M4 16c-1.1 0-2-.9-2-2V4c0-1.1.9-2 2-2h10c1.1 0 2 .9 2 2"/></svg>Copy</button>
              </div>
              <pre id="expJson" class="json-view">{}</pre>
            </div>
          </div>
        </div>
        __PUT_SECTION__
      </div>
    </div>
  </section>
"#;

const PUT_SECTION_HTML: &str = r#"
        <div class="card">
          <div class="card-head">
            <h2 class="card-title"><svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M5 12h14"/><path d="M12 5v14"/></svg>Put Document</h2>
            <span id="putStatus" class="card-meta">Dev write mode enabled</span>
          </div>
          <div class="query-row">
            <input id="putKey" class="input" value="demo, item-1" placeholder="tuple key (comma-separated)" style="flex:1" />
            <button id="putSaveBtn" class="btn primary">Save Document</button>
          </div>
          <textarea id="putJson" class="textarea" rows="4" style="width:100%">{"hello":"strata"}</textarea>
        </div>
"#;
