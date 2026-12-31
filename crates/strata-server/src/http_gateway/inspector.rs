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
use std::num::NonZeroU64;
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
const EXPLORER_CEL_JS: &str = include_str!("inspector/console_explorer_cel.js");
const EXPLORER_JS: &str = include_str!("inspector/console_explorer.js");
const BRAND_ICON_PNG: &[u8] = include_bytes!("inspector/icon.png");

const DEFAULT_GENERATION: NonZeroU64 = NonZeroU64::MIN;

/// Serves `GET /` and `GET /index.html` according to `ctx.web_ui`.
pub(super) fn handle_console(ctx: &Arc<ServerContext>) -> HttpResponse {
    if ctx.web_ui == WebUiMode::Disabled {
        return HttpResponse::json(
            404,
            "Not Found",
            &json!({
                "code": "NOT_FOUND",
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
        "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'".to_owned(),
    ));
    resp
}

/// Serves the embedded StrataDB brand icon at `GET /assets/icon.png` and `GET /favicon.ico`.
pub(super) fn handle_icon(ctx: &Arc<ServerContext>) -> HttpResponse {
    if ctx.web_ui == WebUiMode::Disabled {
        return HttpResponse::json(
            404,
            "Not Found",
            &json!({
                "code": "NOT_FOUND",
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
                "code": "NOT_FOUND",
                "reason": "WEB_UI_DISABLED",
                "message": "built-in web console is disabled on this node"
            }),
        );
    }
    let auth_enabled = ctx.is_auth_enabled_fast();
    if auth_enabled && auth.auth_header.is_none() && auth.peer_cert.is_none() {
        return HttpResponse::json(
            200,
            "OK",
            &json!({ "namespaces": [], "auth_required": true }),
        );
    }
    let mut grouped: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    let bootstrap_allowed = !auth_enabled
        || ctx
            .authorize_http_header(
                auth.auth_header,
                auth.peer_cert,
                &ctx.namespace,
                Some(&ctx.keyspace),
                AccessLevel::Read,
            )
            .await
            .is_ok();
    if bootstrap_allowed {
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
    if let Ok(schemas) =
        list_all_keyspace_schemas(ctx.env.primary_store(), DEFAULT_GENERATION).await
    {
        for schema in schemas {
            if schema.state != KeyspaceState::Active {
                continue;
            }
            if auth_enabled
                && ctx
                    .authorize_http_header(
                        auth.auth_header,
                        auth.peer_cert,
                        &schema.namespace,
                        Some(&schema.keyspace),
                        AccessLevel::Read,
                    )
                    .await
                    .is_err()
            {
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
    }
    let namespaces: Vec<Value> = grouped
        .into_iter()
        .map(|(name, keyspaces)| json!({ "name": name, "keyspaces": keyspaces }))
        .collect();
    HttpResponse::json(200, "OK", &json!({ "namespaces": namespaces }))
}

/// Serves `GET /v1/console/cluster` from the node's in-memory zero-seed peer discovery cache
/// without issuing any extra object-store calls or inter-node RPCs.
pub(super) fn handle_cluster(ctx: &Arc<ServerContext>, auth: HttpAuth<'_>) -> HttpResponse {
    if ctx.web_ui == WebUiMode::Disabled {
        return HttpResponse::json(
            404,
            "Not Found",
            &json!({
                "code": "NOT_FOUND",
                "reason": "WEB_UI_DISABLED",
                "message": "built-in web console is disabled on this node"
            }),
        );
    }
    let redact_addrs =
        ctx.is_auth_enabled_fast() && auth.auth_header.is_none() && auth.peer_cert.is_none();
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
                "advertise_addr": if redact_addrs { "" } else { p.advertise_addr.as_str() },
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
            "advertise_addr": if redact_addrs { "" } else { ctx.advertise_addr.as_str() },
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
        format!("<script>{EXPLORER_CEL_JS}</script>\n<script>{EXPLORER_JS}</script>")
    } else {
        String::new()
    };

    CONSOLE_SHELL_HTML
        .replace("__CONSOLE_CSS__", CONSOLE_CSS)
        .replace("__MODE_ATTR__", mode_attr)
        .replace("__MODE_BADGE__", mode_badge)
        .replace("__EXPLORER_TAB__", explorer_tab)
        .replace("__EXPLORER_VIEW__", &explorer_view)
        .replace("__CONSOLE_JS__", CONSOLE_JS)
        .replace("__EXPLORER_SCRIPT__", &explorer_script)
}

const CONSOLE_SHELL_HTML: &str = r#"<!doctype html>
<html lang="en" data-theme="dark">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>StrataDB Inspector &amp; Observability Console</title>
<link rel="icon" href="/assets/icon.png" type="image/png" />
<style>__CONSOLE_CSS__</style>
</head>
<body data-mode="__MODE_ATTR__">
<header class="topbar">
  <div class="brand-group">
    <div class="brand">
      <img class="brand-mark" src="/assets/icon.png" alt="StrataDB" width="28" height="28" />
      <span>StrataDB</span>
    </div>
    <span class="pill glacier">__MODE_BADGE__</span>
    <nav class="tabs" aria-label="Console Views">
      <button class="tab-btn active" data-view="view-obs"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M22 12h-2.48a2 2 0 0 0-1.93 1.46l-2.35 8.36a.25.25 0 0 1-.48 0L9.24 2.18a.25.25 0 0 0-.48 0l-2.35 8.36A2 2 0 0 1 4.49 12H2"/></svg>Observability</button>
      __EXPLORER_TAB__
    </nav>
  </div>
  <div class="controls">
    <span id="nodeMeta" class="card-meta">connecting...</span>
    <span id="statusPill" class="pill"><span class="dot"></span>CONNECTING</span>
    <button id="authBtn" class="btn" style="display:none"><svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect width="18" height="11" x="3" y="11" rx="2"/><path d="M7 11V7a5 5 0 0 1 10 0v4"/></svg>Auth</button>
    <label id="refreshWrap" class="refresh-wrap live" title="Auto-refresh interval (pauses automatically when tab is hidden)">
      <span class="live-dot"></span>
      <select id="refreshSelect" class="refresh-select" aria-label="Auto-refresh interval">
        <option value="2000" selected>Live 2s</option>
        <option value="5000">Live 5s</option>
        <option value="15000">Live 15s</option>
        <option value="0">Paused</option>
      </select>
    </label>
    <button id="refreshBtn" class="btn" aria-label="Refresh"><svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8"/><path d="M21 3v5h-5"/></svg></button>
    <button id="themeBtn" class="btn" aria-label="Toggle theme"><svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="4"/><path d="M12 2v2"/><path d="M12 20v2"/><path d="m4.93 4.93 1.41 1.41"/><path d="m17.66 17.66 1.41 1.41"/><path d="M2 12h2"/><path d="M20 12h2"/><path d="m6.34 17.66-1.41 1.41"/><path d="m19.07 4.93-1.41 1.41"/></svg></button>
  </div>
</header>
<div id="authDrawer" class="auth-drawer">
  <span class="card-meta">Bearer JWT (kept in memory only):</span>
  <input id="tokenInput" class="input" type="password" placeholder="paste JWT token..." style="flex:1;max-width:460px" />
  <button id="applyTokenBtn" class="btn primary">Apply</button>
</div>
<main class="shell">
  <section id="view-obs" class="view active">
    <div class="kpi-grid">
      <div class="kpi"><div class="kpi-label"><span>Partitions</span><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect width="7" height="7" x="3" y="3" rx="1"/><rect width="7" height="7" x="14" y="3" rx="1"/><rect width="7" height="7" x="14" y="14" rx="1"/><rect width="7" height="7" x="3" y="14" rx="1"/></svg></div><div id="kpiStatus" class="kpi-val">0</div><div id="kpiStatusSub" class="kpi-sub">in-flight RPCs: 0</div></div>
      <div class="kpi"><div class="kpi-label"><span>Write p99</span><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 20h9"/><path d="M16.5 3.5a2.12 2.12 0 0 1 3 3L7 19l-4 1 1-4Z"/></svg></div><div id="kpiWrite" class="kpi-val">n/a</div><div id="kpiWriteSub" class="kpi-sub">0 writes</div></div>
      <div class="kpi"><div class="kpi-label"><span>Read p99</span><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="11" cy="11" r="8"/><path d="m21 21-4.3-4.3"/></svg></div><div id="kpiRead" class="kpi-val">n/a</div><div id="kpiReadSub" class="kpi-sub">0 reads</div></div>
      <div class="kpi"><div class="kpi-label"><span>Archive Upload Lag</span><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4 14.899A7 7 0 1 1 15.71 8h1.79a4.5 4.5 0 0 1 2.5 8.242"/><path d="M12 12v9"/><path d="m16 16-4-4-4 4"/></svg></div><div id="kpiLag" class="kpi-val">0 ms</div><div id="kpiLagSub" class="kpi-sub">fold lag 0 · DR queue 0</div></div>
      <div class="kpi"><div class="kpi-label"><span>Memtable &amp; Journal</span><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><ellipse cx="12" cy="5" rx="9" ry="3"/><path d="M3 5v14a9 3 0 0 0 18 0V5"/><path d="M3 12a9 3 0 0 0 18 0"/></svg></div><div id="kpiMem" class="kpi-val">0 B</div><div id="kpiMemSub" class="kpi-sub">journal 0 B</div></div>
    </div>

    <div class="resource-grid">
      <div class="res-card">
        <div class="res-top"><span class="res-title"><svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect width="16" height="16" x="4" y="4" rx="2"/><rect width="6" height="6" x="9" y="9" rx="1"/><path d="M15 2v2"/><path d="M15 20v2"/><path d="M2 15h2"/><path d="M2 9h2"/><path d="M20 15h2"/><path d="M20 9h2"/><path d="M9 2v2"/><path d="M9 20v2"/></svg>CPU</span><span id="resCpuVal" class="res-val">n/a</span></div>
        <div class="res-bar-track"><div id="resCpuBar" class="res-bar-fill" style="width:0%"></div></div>
        <div id="resCpuSub" class="res-sub">proc n/a · 0 cores</div>
      </div>
      <div class="res-card">
        <div class="res-top"><span class="res-title"><svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M6 19v-3"/><path d="M10 19v-3"/><path d="M14 19v-3"/><path d="M18 19v-3"/><path d="M8 11V9"/><path d="M16 11V9"/><path d="M12 11V9"/><path d="M2 15h20"/><path d="M2 7a2 2 0 0 1 2-2h16a2 2 0 0 1 2 2v1.1a2 2 0 0 0 0 3.837V17a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2v-5.1a2 2 0 0 0 0-3.837Z"/></svg>Memory</span><span id="resMemVal" class="res-val">n/a</span></div>
        <div class="res-bar-track"><div id="resMemBar" class="res-bar-fill" style="width:0%"></div></div>
        <div id="resMemSub" class="res-sub">node RSS n/a</div>
      </div>
      <div class="res-card">
        <div class="res-top"><span class="res-title"><svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><line x1="22" x2="2" y1="12" y2="12"/><path d="M5.45 5.11 2 12v6a2 2 0 0 0 2 2h16a2 2 0 0 0 2-2v-6l-3.45-6.89A2 2 0 0 0 16.76 4H7.24a2 2 0 0 0-1.79 1.11z"/><line x1="6" x2="6.01" y1="16" y2="16"/><line x1="10" x2="10.01" y1="16" y2="16"/></svg>Data Volume</span><span id="resDiskVal" class="res-val">n/a</span></div>
        <div class="res-bar-track"><div id="resDiskBar" class="res-bar-fill" style="width:0%"></div></div>
        <div id="resDiskSub" class="res-sub">free n/a</div>
      </div>
      <div class="res-card">
        <div class="res-top"><span class="res-title"><svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"/><polyline points="12 6 12 12 16 14"/></svg>Process Uptime</span><span id="resUptimeVal" class="res-val">0s</span></div>
        <div class="res-bar-track"><div class="res-bar-fill" style="width:100%;opacity:0.45"></div></div>
        <div id="resUptimeSub" class="res-sub">2s cached /metrics sampler</div>
      </div>
    </div>

    <div class="grid-wide">
      <div class="card">
        <div class="card-head">
          <h2 class="card-title"><svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 3v18h18"/><rect width="4" height="7" x="7" y="10" rx="1"/><rect width="4" height="12" x="15" y="5" rx="1"/></svg>Latency Distribution</h2>
          <span id="lastUpdated" class="card-meta">live</span>
        </div>
        <div class="hist-split">
          <div><div class="hist-head"><span class="hist-name">Writes</span><span id="writeHistStats" class="hist-stats">--</span></div><div id="writeHist"></div></div>
          <div><div class="hist-head"><span class="hist-name">Reads &amp; Queries</span><span id="readHistStats" class="hist-stats">--</span></div><div id="readHist"></div></div>
        </div>
      </div>

      <div class="card">
        <div class="card-head">
          <h2 class="card-title"><svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10"/></svg>RPC Throughput &amp; Reliability</h2>
          <a href="/metrics" target="_blank" class="card-meta" style="color:var(--glacier);text-decoration:none">/metrics</a>
        </div>
        <table><thead><tr><th>Method</th><th class="num">OK</th><th class="num">Error</th></tr></thead><tbody id="rpcBody"></tbody></table>
        <div class="signal-grid">
          <div class="signal-box"><div class="signal-lbl">Failovers</div><div id="sigFailovers" class="signal-val">0</div></div>
          <div class="signal-box"><div class="signal-lbl">Shrink / Regrow</div><div id="sigMembership" class="signal-val">0</div></div>
          <div class="signal-box"><div class="signal-lbl">Backpressure</div><div id="sigBackpressure" class="signal-val">0</div></div>
          <div class="signal-box"><div class="signal-lbl">MOVED Redirects</div><div id="sigMoved" class="signal-val">0</div></div>
          <div class="signal-box"><div class="signal-lbl">Auth Denials</div><div id="sigAuthDenied" class="signal-val">0</div></div>
          <div class="signal-box"><div class="signal-lbl">Object Store</div><div id="sigStoreOps" class="signal-val">0 / 0 err</div></div>
        </div>
      </div>
    </div>

    <div class="grid-wide">
      <div class="card">
        <div class="card-head">
          <h2 class="card-title"><svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect width="18" height="18" x="3" y="3" rx="2"/><path d="M3 9h18"/><path d="M9 21V9"/></svg>Hosted Partitions</h2>
          <span id="catalogSummary" class="card-meta">0 namespace(s)</span>
        </div>
        <table><thead><tr><th>Partition</th><th>State</th><th class="num">Epoch</th><th class="num">Replication</th><th class="num">Memtable</th><th class="num">Fold Lag</th></tr></thead><tbody id="partBody"></tbody></table>
      </div>

      <div class="card">
        <div class="card-head">
          <h2 class="card-title"><svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M15 14c.2-1 .7-1.7 1.5-2.5 1-.9 1.5-2.2 1.5-3.5A6 6 0 0 0 6 8c0 1 .2 2.2 1.5 3.5.7.7 1.3 1.5 1.5 2.5"/><path d="M9 18h6"/><path d="M10 22h4"/></svg>Index Advice</h2>
          <span class="card-meta">GetIndexAdvice</span>
        </div>
        <div id="adviceList"><div class="empty-state">Loading recommendations...</div></div>
      </div>
    </div>

    <div class="card">
      <div class="card-head">
        <h2 class="card-title"><svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10"/><path d="m9 12 2 2 4-4"/></svg>Disaster Recovery &amp; Cross-Region Replication</h2>
        <span id="drSummary" class="card-meta">active</span>
      </div>
      <div class="signal-grid">
        <div class="signal-box"><div class="signal-lbl">DR Role</div><div id="drRoleVal" class="signal-val">Active</div></div>
        <div class="signal-box"><div class="signal-lbl">Write Gate</div><div id="drGateVal" class="signal-val">Open</div></div>
        <div class="signal-box"><div class="signal-lbl">Mirror Queue / Flushes</div><div id="drMirrorVal" class="signal-val">0 pending</div></div>
        <div class="signal-box"><div class="signal-lbl">Replica Lag</div><div id="drLagVal" class="signal-val">n/a</div></div>
        <div class="signal-box"><div class="signal-lbl">Witness Lease</div><div id="drWitnessVal" class="signal-val">Not configured</div></div>
        <div class="signal-box"><div class="signal-lbl">Auto-Promotions</div><div id="drPromoVal" class="signal-val">0</div></div>
      </div>
    </div>

    <div class="card">
      <div class="card-head">
        <h2 class="card-title"><svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect width="20" height="8" x="2" y="2" rx="2"/><rect width="20" height="8" x="2" y="14" rx="2"/><line x1="6" x2="6.01" y1="6" y2="6"/><line x1="6" x2="6.01" y1="18" y2="18"/></svg>Cluster Nodes</h2>
        <span id="clusterSummary" class="card-meta">discovering...</span>
      </div>
      <table><thead><tr><th>Node</th><th>Zone</th><th>State</th><th>Profiles</th><th class="num">Incarnation / HB</th><th>Address</th></tr></thead><tbody id="clusterBody"></tbody></table>
    </div>
  </section>
  __EXPLORER_VIEW__
</main>
<script>__CONSOLE_JS__</script>
__EXPLORER_SCRIPT__
</body>
</html>
"#;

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
