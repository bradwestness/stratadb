//! Lightweight zero-dependency built-in Web Document Inspector served at `GET /`.
//!
//! Uses semantic HTML, minimal CSS, and crisp inline Lucide SVG icons (zero raw glyphs/emoji).

/// Self-contained HTML/CSS/JS inspector page interacting with the node's HTTP-JSON & SSE gateway.
pub(super) const INSPECTOR_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>StrataDB Inspector</title>
<style>
  :root { color-scheme: dark; --bg: #0f1419; --card: #161d24; --border: #2a3441; --text: #e6edf3; --muted: #8b949e; --accent: #38bdf8; }
  body { margin: 0; font-family: ui-sans-serif, system-ui, sans-serif; background: var(--bg); color: var(--text); }
  header { display: flex; align-items: center; justify-content: space-between; padding: 14px 20px; border-bottom: 1px solid var(--border); background: var(--card); }
  .brand { display: flex; align-items: center; gap: 10px; font-weight: 600; }
  main { max-width: 1080px; margin: 20px auto; padding: 0 16px; display: grid; gap: 16px; }
  section { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 16px; }
  h2 { margin: 0 0 12px; font-size: 15px; display: flex; align-items: center; gap: 8px; }
  .row { display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 10px; }
  input, textarea, button { font: inherit; color: var(--text); background: var(--bg); border: 1px solid var(--border); border-radius: 6px; padding: 8px 10px; }
  button { cursor: pointer; display: inline-flex; align-items: center; gap: 6px; background: #1e293b; }
  button:hover { border-color: var(--accent); }
  pre { margin: 0; padding: 12px; background: #0b1015; border-radius: 8px; overflow: auto; font-size: 13px; }
  .badge { font-size: 12px; color: var(--accent); }
</style>
</head>
<body>
<header>
  <div class="brand">
    <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><ellipse cx="12" cy="5" rx="9" ry="3"/><path d="M3 5v14a9 3 0 0 0 18 0V5"/><path d="M3 12a9 3 0 0 0 18 0"/></svg>
    <span>StrataDB Inspector</span>
  </div>
  <span id="health" class="badge">Connecting...</span>
</header>
<main>
  <section>
    <h2>
      <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="11" cy="11" r="8"/><path d="m21 21-4.3-4.3"/></svg>
      Scan Documents
    </h2>
    <div class="row">
      <input id="ns" value="default" placeholder="namespace" />
      <input id="ks" value="default" placeholder="keyspace" />
      <input id="pattern" value="*" placeholder="pattern (comma-separated, e.g. acme,*)" style="flex:1" />
      <input id="cel" value="" placeholder="optional CEL filter" style="flex:1" />
      <button onclick="runScan()">
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8"/><path d="M21 3v5h-5"/></svg>
        Scan
      </button>
    </div>
    <pre id="scanOut">[]</pre>
  </section>
  <section>
    <h2>
      <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M5 12h14"/><path d="M12 5v14"/></svg>
      Put Document
    </h2>
    <div class="row">
      <input id="putKey" value="demo,item-1" placeholder="tuple key (comma-separated)" style="flex:1" />
      <button onclick="runPut()">Save</button>
    </div>
    <textarea id="putJson" rows="4" style="width:100%;box-sizing:border-box">{"hello":"strata"}</textarea>
  </section>
</main>
<script>
async function rpc(path, payload) {
  const res = await fetch(path, { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify(payload) });
  return res.json();
}
async function loadHealth() {
  const h = await (await fetch('/healthz')).json();
  document.getElementById('health').textContent = `${h.node_id} (${h.zone}) · ready=${h.ready}`;
}
async function runScan() {
  const pat = document.getElementById('pattern').value.split(',').map(s => s.trim()).filter(Boolean);
  const cel = document.getElementById('cel').value.trim();
  const body = { keyspace: { namespace: ns.value, keyspace: ks.value }, pattern: pat, limit: 50, include_metrics: true };
  if (cel) body.filter_cel = cel;
  document.getElementById('scanOut').textContent = JSON.stringify(await rpc('/strata.v1.StrataData/Scan', body), null, 2);
}
async function runPut() {
  const key = document.getElementById('putKey').value.split(',').map(s => s.trim()).filter(Boolean);
  const json = JSON.parse(document.getElementById('putJson').value);
  await rpc('/strata.v1.StrataData/Put', { keyspace: { namespace: ns.value, keyspace: ks.value }, key, json });
  await runScan();
}
loadHealth();
</script>
</body>
</html>
"#;
