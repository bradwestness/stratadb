(function () {
  const root = document.documentElement;
  const mode = document.body.dataset.mode || 'observability';
  let bearerToken = '';
  let refreshIntervalMs = 2000;
  let timer = null;
  let inFlightRefresh = false;

  const state = {
    catalog: [],
    metrics: null,
    health: null,
    ready: null,
  };

  window.StrataConsole = {
    mode,
    getAuthHeaders() {
      return bearerToken ? { Authorization: `Bearer ${bearerToken}` } : {};
    },
    async rpc(path, payload) {
      const res = await fetch(path, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', ...this.getAuthHeaders() },
        body: JSON.stringify(payload),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.message || `HTTP ${res.status}`);
      return data;
    },
    getCatalog() {
      return state.catalog;
    },
    refreshAll,
  };

  function esc(s) {
    return String(s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  }

  function fmtBytes(n) {
    if (!Number.isFinite(n) || n <= 0) return '0 B';
    const units = ['B', 'KiB', 'MiB', 'GiB'];
    let i = 0;
    let v = n;
    while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
    return `${v >= 100 || i === 0 ? v.toFixed(0) : v.toFixed(1)} ${units[i]}`;
  }

  function fmtMs(secs) {
    if (!Number.isFinite(secs) || secs <= 0) return '0.0 ms';
    const ms = secs * 1000;
    if (ms < 1) return `${(ms * 1000).toFixed(0)} us`;
    if (ms < 100) return `${ms.toFixed(2)} ms`;
    return `${ms.toFixed(0)} ms`;
  }

  function parsePrometheus(text) {
    const out = { gauges: {}, counters: {}, histograms: {} };
    for (const raw of text.split('\n')) {
      const line = raw.trim();
      if (!line || line.startsWith('#')) continue;
      const m = line.match(/^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{([^}]*)\})?\s+([+-]?[0-9.eE+-]+|NaN|\+Inf|-Inf)$/);
      if (!m) continue;
      const [, name, , labelStr, valStr] = m;
      const val = Number(valStr);
      const labels = {};
      if (labelStr) {
        for (const pair of labelStr.matchAll(/([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"/g)) {
          labels[pair[1]] = pair[2].replace(/\\"/g, '"').replace(/\\\\/g, '\\');
        }
      }
      if (name.endsWith('_bucket')) {
        const base = name.slice(0, -7);
        const h = (out.histograms[base] ||= { buckets: [], sum: 0, count: 0 });
        h.buckets.push({ le: labels.le === '+Inf' ? Infinity : Number(labels.le), count: val });
      } else if (name.endsWith('_sum')) {
        const base = name.slice(0, -4);
        (out.histograms[base] ||= { buckets: [], sum: 0, count: 0 }).sum = val;
      } else if (name.endsWith('_count')) {
        const base = name.slice(0, -6);
        (out.histograms[base] ||= { buckets: [], sum: 0, count: 0 }).count = val;
      } else {
        (out.gauges[name] ||= []).push({ labels, val });
      }
    }
    for (const h of Object.values(out.histograms)) {
      h.buckets.sort((a, b) => a.le - b.le);
    }
    return out;
  }

  function histogramQuantile(hist, q) {
    if (!hist || !hist.count || !hist.buckets.length) return 0;
    const rank = q * hist.count;
    let prevCount = 0;
    let prevBound = 0;
    for (const b of hist.buckets) {
      if (b.count >= rank) {
        if (!Number.isFinite(b.le)) return prevBound;
        const span = Math.max(1, b.count - prevCount);
        const frac = Math.min(1, Math.max(0, (rank - prevCount) / span));
        return prevBound + (b.le - prevBound) * frac;
      }
      prevCount = b.count;
      prevBound = Number.isFinite(b.le) ? b.le : prevBound;
    }
    return prevBound;
  }

  function fmtUptime(secs) {
    if (!Number.isFinite(secs) || secs < 0) return '0s';
    const s = Math.floor(secs);
    const d = Math.floor(s / 86400);
    const h = Math.floor((s % 86400) / 3600);
    const m = Math.floor((s % 3600) / 60);
    const rem = s % 60;
    if (d > 0) return `${d}d ${h}h`;
    if (h > 0) return `${h}h ${m}m`;
    if (m > 0) return `${m}m ${rem}s`;
    return `${rem}s`;
  }

  function hasMetric(parsed, name) {
    return Boolean(parsed.gauges[name] && parsed.gauges[name].length);
  }

  function setMeter(barId, pct) {
    const bar = document.getElementById(barId);
    if (!bar) return;
    const clamped = Math.max(0, Math.min(100, pct));
    bar.style.width = `${clamped.toFixed(1)}%`;
    bar.className = `res-bar-fill${clamped >= 85 ? ' hot' : clamped >= 70 ? ' warn' : ''}`;
  }

  function renderHostResources(parsed) {
    const cores = sumMetric(parsed, 'strata_host_cpu_cores');
    const hasHostCpu = hasMetric(parsed, 'strata_host_cpu_percent');
    const hasProcCpu = hasMetric(parsed, 'strata_process_cpu_percent');
    const hostCpu = hasHostCpu ? sumMetric(parsed, 'strata_host_cpu_percent') : null;
    const procCpu = hasProcCpu ? sumMetric(parsed, 'strata_process_cpu_percent') : null;
    document.getElementById('resCpuVal').textContent = hostCpu !== null ? `${hostCpu.toFixed(1)}%` : 'n/a';
    setMeter('resCpuBar', hostCpu !== null ? hostCpu : 0);
    document.getElementById('resCpuSub').textContent = `proc ${procCpu !== null ? procCpu.toFixed(1) + '%' : 'n/a'} · ${cores || 1} cores`;

    const memTotal = hasMetric(parsed, 'strata_host_memory_total_bytes') ? sumMetric(parsed, 'strata_host_memory_total_bytes') : 0;
    const memUsed = hasMetric(parsed, 'strata_host_memory_used_bytes') ? sumMetric(parsed, 'strata_host_memory_used_bytes') : 0;
    const procRss = hasMetric(parsed, 'strata_process_resident_memory_bytes') ? sumMetric(parsed, 'strata_process_resident_memory_bytes') : null;
    const memPct = memTotal > 0 ? (memUsed / memTotal) * 100 : 0;
    document.getElementById('resMemVal').textContent = memTotal > 0 ? `${fmtBytes(memUsed)} / ${fmtBytes(memTotal)}` : 'n/a';
    setMeter('resMemBar', memPct);
    document.getElementById('resMemSub').textContent = `node RSS ${procRss !== null ? fmtBytes(procRss) : 'n/a'}${memTotal > 0 ? ` · ${memPct.toFixed(0)}% used` : ''}`;

    const diskTotal = hasMetric(parsed, 'strata_host_disk_total_bytes') ? sumMetric(parsed, 'strata_host_disk_total_bytes') : 0;
    const diskAvail = hasMetric(parsed, 'strata_host_disk_available_bytes') ? sumMetric(parsed, 'strata_host_disk_available_bytes') : 0;
    const diskUsed = Math.max(0, diskTotal - diskAvail);
    const diskPct = diskTotal > 0 ? (diskUsed / diskTotal) * 100 : 0;
    document.getElementById('resDiskVal').textContent = diskTotal > 0 ? `${diskPct.toFixed(0)}% used` : 'n/a';
    setMeter('resDiskBar', diskPct);
    document.getElementById('resDiskSub').textContent = diskTotal > 0 ? `${fmtBytes(diskAvail)} free / ${fmtBytes(diskTotal)}` : 'volume stats unavailable';

    const uptime = sumMetric(parsed, 'strata_process_uptime_seconds');
    document.getElementById('resUptimeVal').textContent = fmtUptime(uptime);
  }

  function sumMetric(parsed, name, filter) {
    return (parsed.gauges[name] || []).reduce((acc, s) => {
      if (filter && !Object.entries(filter).every(([k, v]) => s.labels[k] === v)) return acc;
      return acc + s.val;
    }, 0);
  }

  function renderHistogram(containerId, statsId, hist, kind) {
    const el = document.getElementById(containerId);
    const st = document.getElementById(statsId);
    if (!el || !st) return;
    if (!hist || !hist.count) {
      st.textContent = '0 ops';
      el.innerHTML = '<div class="empty-state">No operations recorded yet</div>';
      return;
    }
    const p50 = histogramQuantile(hist, 0.5);
    const p95 = histogramQuantile(hist, 0.95);
    const p99 = histogramQuantile(hist, 0.99);
    st.textContent = `p50 ${fmtMs(p50)} · p95 ${fmtMs(p95)} · p99 ${fmtMs(p99)} · n=${hist.count}`;

    // Derive per-bucket non-cumulative counts for clean visual distribution bars.
    const bars = [];
    let prev = 0;
    let maxBucket = 1;
    for (const b of hist.buckets) {
      const cnt = Math.max(0, b.count - prev);
      prev = b.count;
      if (cnt === 0 && bars.length > 0 && !Number.isFinite(b.le)) continue;
      maxBucket = Math.max(maxBucket, cnt);
      bars.push({
        label: Number.isFinite(b.le) ? `<=${fmtMs(b.le).replace(' ', '')}` : '>10s',
        cnt,
      });
    }
    const compact = bars.filter((b) => b.cnt > 0).slice(0, 8);
    const display = compact.length ? compact : bars.slice(0, 6);
    el.innerHTML = display
      .map((b) => {
        const pct = Math.max(3, Math.round((b.cnt / maxBucket) * 100));
        return `<div class="hist-row"><span>${esc(b.label)}</span><div class="hist-track"><div class="hist-bar ${kind}" style="width:${pct}%"></div></div><span class="hist-cnt">${b.cnt}</span></div>`;
      })
      .join('');
  }

  function renderMetrics(parsed, health, ready) {
    const isReady = Boolean(ready && ready.ready && !ready.draining);
    const draining = Boolean(ready && ready.draining);
    const pill = document.getElementById('statusPill');
    pill.className = `pill ${draining ? 'warn' : isReady ? 'ok' : 'err'}`;
    pill.innerHTML = `<span class="dot"></span>${draining ? 'DRAINING' : isReady ? 'READY' : 'STARTING'}`;
    document.getElementById('nodeMeta').textContent = `${health.node_id} · ${health.zone} · v${health.version}`;

    const authBtn = document.getElementById('authBtn');
    if (authBtn) {
      const authOn = sumMetric(parsed, 'strata_auth_enabled') >= 1;
      authBtn.style.display = authOn ? 'inline-flex' : 'none';
    }

    // Partitions map from per-partition gauges.
    const partMap = new Map();
    const attach = (metricName, field) => {
      for (const s of parsed.gauges[metricName] || []) {
        const pid = s.labels.partition_id || 'p0';
        const row = partMap.get(pid) || { pid, degraded: 0, epoch: 0, replicas: 0, memtable: 0, foldLag: 0 };
        row[field] = s.val;
        partMap.set(pid, row);
      }
    };
    attach('strata_memtable_bytes', 'memtable');
    attach('strata_partition_degraded', 'degraded');
    attach('strata_partition_epoch', 'epoch');
    attach('strata_partition_replicas', 'replicas');
    attach('strata_fold_lag_entries', 'foldLag');
    const partitions = Array.from(partMap.values()).sort((a, b) => a.pid.localeCompare(b.pid));
    const degradedCount = partitions.filter((p) => p.degraded >= 1).length;
    const totalMem = partitions.reduce((a, p) => a + p.memtable, 0);
    const maxFold = partitions.reduce((a, p) => Math.max(a, p.foldLag), 0);

    const wHist = parsed.histograms.strata_write_duration_seconds;
    const rHist = parsed.histograms.strata_read_duration_seconds;
    const uploadMs = (parsed.gauges.strata_upload_lag_ms || []).reduce((max, s) => Math.max(max, s.val), 0);
    const journalBytes = sumMetric(parsed, 'strata_retained_journal_bytes');
    const drPending = sumMetric(parsed, 'strata_dr_mirror_pending_items');
    const inFlight = sumMetric(parsed, 'strata_in_flight_rpcs');

    document.getElementById('kpiStatus').textContent = degradedCount ? `${partitions.length} (${degradedCount} RF=1)` : `${partitions.length} Healthy`;
    document.getElementById('kpiStatusSub').textContent = `in-flight RPCs: ${inFlight}`;
    document.getElementById('kpiWrite').textContent = wHist && wHist.count ? fmtMs(histogramQuantile(wHist, 0.99)) : 'n/a';
    document.getElementById('kpiWriteSub').textContent = wHist && wHist.count ? `p50 ${fmtMs(histogramQuantile(wHist, 0.5))} · ${wHist.count} writes` : '0 writes recorded';
    document.getElementById('kpiRead').textContent = rHist && rHist.count ? fmtMs(histogramQuantile(rHist, 0.99)) : 'n/a';
    document.getElementById('kpiReadSub').textContent = rHist && rHist.count ? `p50 ${fmtMs(histogramQuantile(rHist, 0.5))} · ${rHist.count} reads` : '0 reads recorded';
    document.getElementById('kpiLag').textContent = `${uploadMs} ms`;
    document.getElementById('kpiLagSub').textContent = `fold lag ${maxFold} · DR queue ${drPending}`;
    document.getElementById('kpiMem').textContent = fmtBytes(totalMem);
    document.getElementById('kpiMemSub').textContent = `journal ${fmtBytes(journalBytes)}`;

    renderHostResources(parsed);
    renderDrStatus(parsed, drPending);

    renderHistogram('writeHist', 'writeHistStats', wHist, 'write');
    renderHistogram('readHist', 'readHistStats', rHist, 'read');

    const methods = ['put', 'patch', 'delete', 'batch', 'get', 'get_many', 'scan', 'aggregate', 'history'];
    const rpcRows = methods
      .map((m) => ({
        m,
        ok: sumMetric(parsed, 'strata_rpc_requests_total', { method: m, status: 'ok' }),
        err: sumMetric(parsed, 'strata_rpc_requests_total', { method: m, status: 'error' }),
      }))
      .filter((r) => r.ok > 0 || r.err > 0);
    const rpcBody = document.getElementById('rpcBody');
    rpcBody.innerHTML = rpcRows.length
      ? rpcRows
          .map(
            (r) =>
              `<tr><td class="mono">${esc(r.m)}</td><td class="num">${r.ok}</td><td class="num" style="color:${r.err ? 'var(--rose)' : 'var(--muted)'}">${r.err}</td></tr>`
          )
          .join('')
      : '<tr><td colspan="3" class="muted" style="text-align:center;color:var(--muted)">No RPCs recorded yet</td></tr>';

    document.getElementById('sigFailovers').textContent = String(sumMetric(parsed, 'strata_failover_takeovers_total'));
    document.getElementById('sigMembership').textContent = String(sumMetric(parsed, 'strata_membership_transitions_total'));
    document.getElementById('sigBackpressure').textContent = String(sumMetric(parsed, 'strata_backpressure_events_total'));
    document.getElementById('sigMoved').textContent = String(sumMetric(parsed, 'strata_routing_moved_total'));
    document.getElementById('sigAuthDenied').textContent = String(sumMetric(parsed, 'strata_auth_denied_total'));
    const storeOk = sumMetric(parsed, 'strata_object_store_ops_total', { status: 'ok' });
    const storeErr = sumMetric(parsed, 'strata_object_store_ops_total', { status: 'error' });
    document.getElementById('sigStoreOps').textContent = `${storeOk} / ${storeErr} err`;

    const partBody = document.getElementById('partBody');
    partBody.innerHTML = partitions
      .map((p) => {
        const badge = p.degraded
          ? '<span class="pill warn"><span class="dot"></span>DEGRADED</span>'
          : '<span class="pill ok"><span class="dot"></span>HEALTHY</span>';
        return `<tr><td class="mono">${esc(p.pid)}</td><td>${badge}</td><td class="num">${p.epoch}</td><td class="num">RF ${p.replicas || 1}</td><td class="num">${fmtBytes(p.memtable)}</td><td class="num">${p.foldLag}</td></tr>`;
      })
      .join('');
  }

  function renderDrStatus(parsed, drPending) {
    const roleVal = sumMetric(parsed, 'strata_dr_role');
    const isReplica = roleVal >= 1;
    const isFrozen = sumMetric(parsed, 'strata_dr_frozen') >= 1;
    const evFlush = sumMetric(parsed, 'strata_dr_mirror_flushes_total', { trigger: 'event' });
    const recFlush = sumMetric(parsed, 'strata_dr_mirror_flushes_total', { trigger: 'reconcile' });
    const repLag = sumMetric(parsed, 'strata_replica_lag_seconds');
    const repPos = sumMetric(parsed, 'strata_replica_applied_position');
    const wCfg = sumMetric(parsed, 'strata_dr_witness_configured') >= 1;
    const wHeld = sumMetric(parsed, 'strata_dr_witness_lease_held') >= 1;
    const wRem = sumMetric(parsed, 'strata_dr_witness_lease_remaining_seconds');
    const autoPromos = sumMetric(parsed, 'strata_dr_witness_auto_promotions_total');
    const el = (id) => document.getElementById(id);
    if (!el('drRoleVal')) return;
    el('drRoleVal').textContent = isReplica ? 'Read Replica' : 'Active';
    el('drGateVal').textContent = isReplica ? 'Read-Only' : isFrozen ? 'FROZEN' : 'Open';
    el('drMirrorVal').textContent = `${drPending} pending · ${evFlush}/${recFlush} flushes`;
    el('drLagVal').textContent = isReplica ? `${fmtMs(repLag)} (pos ${repPos})` : 'n/a';
    el('drWitnessVal').textContent = !wCfg ? 'Not configured' : wHeld ? `Held (${wRem.toFixed(1)}s)` : 'Fenced / Standby';
    el('drPromoVal').textContent = String(autoPromos);
    el('drSummary').textContent = isReplica ? 'standby replica' : isFrozen ? 'region frozen' : wCfg ? 'witness active' : 'active';
  }

  async function refreshCatalogAndAdvice() {
    let authRequired = false;
    try {
      const res = await fetch('/v1/console/catalog', { headers: window.StrataConsole.getAuthHeaders() });
      if (res.ok) {
        const data = await res.json();
        authRequired = Boolean(data.auth_required);
        state.catalog = data.namespaces || [];
        document.getElementById('catalogSummary').textContent = authRequired
          ? 'auth required'
          : `${state.catalog.length} namespace(s)`;
        if (window.StrataExplorer) window.StrataExplorer.onCatalog(state.catalog);
      }
    } catch (_) {}

    const adviceEl = document.getElementById('adviceList');
    if (authRequired) {
      adviceEl.innerHTML = '<div class="empty-state">Sign in with a Bearer token to inspect keyspace index advice.</div>';
      return;
    }
    const allRecs = [];
    for (const ns of state.catalog) {
      for (const ks of ns.keyspaces || []) {
        try {
          const data = await window.StrataConsole.rpc('/strata.v1.StrataAdmin/GetIndexAdvice', {
            keyspace: { namespace: ns.name, keyspace: ks.name },
          });
          for (const r of data.recommendations || []) {
            allRecs.push({ ns: ns.name, ks: ks.name, ...r });
          }
        } catch (_) {}
      }
    }
    if (!allRecs.length) {
      adviceEl.innerHTML = '<div class="empty-state">No wasteful scans detected across active keyspaces.</div>';
      return;
    }
    const scopeLabel = (s) => (s === 1 || s === 'LOCAL' ? 'LOCAL' : s === 2 || s === 'GLOBAL' ? 'GLOBAL' : String(s || 'INDEX'));
    adviceEl.innerHTML = allRecs
      .map(
        (r) =>
          `<div class="advice-item"><div class="advice-title"><span class="mono">${esc(r.ns)}/${esc(r.ks)} · ${esc(r.suggested_name)}</span><span class="pill accent">${esc(scopeLabel(r.recommended_scope))}</span></div><div style="font-size:12px;color:var(--muted)">${esc(r.rationale)} (${Number(r.observed_scans) || 0} scans)</div></div>`
      )
      .join('');
  }

  function renderCluster(data) {
    const body = document.getElementById('clusterBody');
    const summary = document.getElementById('clusterSummary');
    if (!body || !summary) return;
    if (data && data.auth_required) {
      summary.textContent = 'auth required';
      body.innerHTML = '<tr><td colspan="6" style="text-align:center;color:var(--muted)">Sign in with a Bearer token to inspect cluster nodes.</td></tr>';
      return;
    }
    const nodes = (data && data.nodes) || [];
    const liveCount = nodes.filter((n) => n.live).length;
    const zones = new Set(nodes.map((n) => n.zone).filter(Boolean)).size;
    summary.textContent = nodes.length <= 1
      ? `${liveCount} live · standalone`
      : `${liveCount}/${nodes.length} live · ${zones} zone(s)`;
    body.innerHTML = nodes
      .map((n) => {
        const selfTag = n.is_self ? ' <span class="pill glacier" style="padding:1px 6px;font-size:10.5px">THIS NODE</span>' : '';
        const st = n.draining
          ? '<span class="pill warn"><span class="dot"></span>DRAINING</span>'
          : n.live
            ? '<span class="pill ok"><span class="dot"></span>LIVE</span>'
            : '<span class="pill err"><span class="dot"></span>EXPIRED</span>';
        const profs = (n.profiles || []).length ? n.profiles.map((p) => `<span class="schema-pill">${esc(p)}</span>`).join(' ') : `<span class="schema-pill">${esc(n.log_device || 'local')}</span>`;
        const addr = n.advertise_addr ? esc(n.advertise_addr) : '<span style="color:var(--muted)">redacted</span>';
        return `<tr><td class="mono">${esc(n.node_id)}${selfTag}</td><td class="mono">${esc(n.zone)}</td><td>${st}</td><td>${profs}</td><td class="num">#${Number(n.incarnation) || 1} · hb ${Number(n.heartbeat_seq) || 0}</td><td class="mono">${addr}</td></tr>`;
      })
      .join('');
  }

  async function refreshAll() {
    if (inFlightRefresh) return;
    inFlightRefresh = true;
    try {
      const [hRes, rRes, mRes, cRes] = await Promise.all([
        fetch('/healthz'),
        fetch('/readyz'),
        fetch('/metrics', { headers: window.StrataConsole.getAuthHeaders() }),
        fetch('/v1/console/cluster', { headers: window.StrataConsole.getAuthHeaders() }),
      ]);
      state.health = await hRes.json();
      state.ready = await rRes.json();
      state.metrics = parsePrometheus(await mRes.text());
      renderMetrics(state.metrics, state.health, state.ready);
      if (cRes.ok) renderCluster(await cRes.json());
      await refreshCatalogAndAdvice();
      document.getElementById('lastUpdated').textContent = `updated ${new Date().toLocaleTimeString()}`;
    } catch (err) {
      document.getElementById('lastUpdated').textContent = `error: ${err.message}`;
    } finally {
      inFlightRefresh = false;
    }
  }

  function activateView(viewId) {
    const btn = document.querySelector(`.tab-btn[data-view="${viewId}"]`);
    const target = document.getElementById(viewId);
    if (!btn || !target) return;
    for (const b of document.querySelectorAll('.tab-btn')) b.classList.remove('active');
    for (const v of document.querySelectorAll('.view')) v.classList.remove('active');
    btn.classList.add('active');
    target.classList.add('active');
    if (viewId === 'view-explorer' && window.StrataExplorer) {
      window.StrataExplorer.onOpen();
    }
  }

  // Tabs
  for (const btn of document.querySelectorAll('.tab-btn')) {
    btn.addEventListener('click', () => activateView(btn.dataset.view));
  }

  // Deep-link support (?tab=explorer, ?theme=light|dark)
  const params = new URLSearchParams(window.location.search);
  const urlTheme = params.get('theme');
  const savedTheme = urlTheme || localStorage.getItem('strata-console-theme');
  if (savedTheme === 'light' || savedTheme === 'dark') root.setAttribute('data-theme', savedTheme);
  document.getElementById('themeBtn').addEventListener('click', () => {
    const cur = root.getAttribute('data-theme') === 'light' ? 'dark' : 'light';
    root.setAttribute('data-theme', cur);
    localStorage.setItem('strata-console-theme', cur);
  });

  // Auto-refresh selector (automatically pauses when tab is hidden)
  const refreshSelect = document.getElementById('refreshSelect');
  const refreshWrap = document.getElementById('refreshWrap');
  function syncTimer() {
    if (timer) clearInterval(timer);
    const active = refreshIntervalMs > 0 && document.visibilityState !== 'hidden';
    timer = active ? setInterval(refreshAll, refreshIntervalMs) : null;
    if (refreshWrap) refreshWrap.classList.toggle('live', active);
  }
  if (refreshSelect) {
    refreshSelect.addEventListener('change', () => {
      refreshIntervalMs = Number(refreshSelect.value) || 0;
      syncTimer();
      if (refreshIntervalMs > 0) refreshAll();
    });
  }
  document.addEventListener('visibilitychange', () => {
    syncTimer();
    if (document.visibilityState === 'visible' && refreshIntervalMs > 0) refreshAll();
  });
  document.getElementById('refreshBtn').addEventListener('click', refreshAll);

  // Optional in-memory bearer token drawer
  const authBtn = document.getElementById('authBtn');
  const authDrawer = document.getElementById('authDrawer');
  if (authBtn && authDrawer) {
    authBtn.addEventListener('click', () => authDrawer.classList.toggle('open'));
    document.getElementById('applyTokenBtn').addEventListener('click', () => {
      bearerToken = document.getElementById('tokenInput').value.trim();
      authDrawer.classList.remove('open');
      refreshAll();
    });
  }

  syncTimer();
  refreshAll().then(() => {
    if (params.get('tab') === 'explorer' || window.location.hash === '#explorer') {
      activateView('view-explorer');
    }
  });
})();
