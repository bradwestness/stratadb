(function () {
  const writable = document.body.dataset.mode === 'full';
  const urlParams = new URLSearchParams(window.location.search);
  let namespaces = [];
  let selectedNs = urlParams.get('ns') || 'default';
  let selectedKs = urlParams.get('ks') || 'default';
  let prefixPath = (urlParams.get('prefix') || '').split(',').map((s) => s.trim()).filter(Boolean);
  let discoveredChildren = new Map(); // key: "ns/ks" -> Set of child values at current depth
  let lastDocs = [];
  let selectedDocIdx = 0;
  let initialized = false;

  function esc(s) {
    return String(s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  }

  function currentKeyspaceMeta() {
    const ns = namespaces.find((n) => n.name === selectedNs);
    return ns && (ns.keyspaces || []).find((k) => k.name === selectedKs);
  }

  function renderTree() {
    const host = document.getElementById('navTree');
    if (!host) return;
    if (!namespaces.length) {
      host.innerHTML = '<div class="empty-state">No keyspaces visible</div>';
      return;
    }
    host.innerHTML = namespaces
      .map((ns) => {
        const ksItems = (ns.keyspaces || [])
          .map((ks) => {
            const active = ns.name === selectedNs && ks.name === selectedKs;
            let prefixHtml = '';
            if (active) {
              const children = Array.from(discoveredChildren.get(`${ns.name}/${ks.name}`) || []).sort();
              const chev = '<svg width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="m9 18 6-6-6-6"/></svg>';
              const trail = prefixPath
                .map((seg, idx) => `<button class="tree-prefix active" style="padding-left:${8 + idx * 8}px" data-depth="${idx + 1}"><span>${esc(seg)}</span></button>`)
                .join('');
              const childBtns = children
                .map((seg) => `<button class="tree-prefix" style="padding-left:${8 + prefixPath.length * 8}px" data-drill="${esc(seg)}"><span>${esc(seg)}</span>${chev}</button>`)
                .join('');
              if (trail || childBtns) {
                prefixHtml = `<div class="tree-prefixes">${trail}${childBtns}</div>`;
              }
            }
            const levelHint = (ks.key_levels || []).length ? `${ks.key_levels.length} lvl` : 'tuple';
            return `<button class="tree-item ${active ? 'active' : ''}" data-ns="${esc(ns.name)}" data-ks="${esc(ks.name)}"><span>${esc(ks.name)}</span><span class="mono" style="font-size:11px;opacity:0.75">${esc(levelHint)}</span></button>${prefixHtml}`;
          })
          .join('');
        return `<div class="tree-ns"><div class="tree-ns-head"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M20 20a2 2 0 0 0 2-2V8a2 2 0 0 0-2-2h-7.9a2 2 0 0 1-1.69-.9L9.6 3.9A2 2 0 0 0 7.93 3H4a2 2 0 0 0-2 2v13a2 2 0 0 0 2 2Z"/></svg><span>${esc(ns.name)}</span></div><div class="tree-ks-list">${ksItems}</div></div>`;
      })
      .join('');

    for (const btn of host.querySelectorAll('.tree-item')) {
      btn.addEventListener('click', () => {
        selectedNs = btn.dataset.ns;
        selectedKs = btn.dataset.ks;
        prefixPath = [];
        if (window.StrataCelBuilder) window.StrataCelBuilder.resetFields();
        syncPatternInput();
        renderTree();
        renderBreadcrumbs();
        runScan();
      });
    }
    for (const btn of host.querySelectorAll('.tree-prefix')) {
      btn.addEventListener('click', () => {
        if (btn.dataset.depth) {
          prefixPath = prefixPath.slice(0, Number(btn.dataset.depth));
        } else {
          prefixPath = [...prefixPath, btn.dataset.drill];
        }
        syncPatternInput();
        renderBreadcrumbs();
        runScan();
      });
    }
  }

  function renderBreadcrumbs() {
    const bar = document.getElementById('crumbBar');
    if (!bar) return;
    const ksMeta = currentKeyspaceMeta();
    const parts = [
      `<button class="crumb" data-depth="0">${esc(selectedNs)} / ${esc(selectedKs)}</button>`,
    ];
    prefixPath.forEach((seg, idx) => {
      parts.push('<span class="crumb-sep">/</span>');
      parts.push(`<button class="crumb" data-depth="${idx + 1}">${esc(seg)}</button>`);
    });
    const levels = (ksMeta && ksMeta.key_levels) || [];
    const schemaHtml = levels.length
      ? `<div class="schema-pills">${levels
          .map((l, idx) => {
            const cls = idx < prefixPath.length ? 'bound' : idx === prefixPath.length ? 'next' : '';
            return `<span class="schema-pill ${cls}">${esc(l.name)}</span>`;
          })
          .join('')}</div>`
      : '';
    bar.innerHTML = parts.join('') + schemaHtml;
    for (const btn of bar.querySelectorAll('.crumb')) {
      btn.addEventListener('click', () => {
        const d = Number(btn.dataset.depth);
        prefixPath = prefixPath.slice(0, d);
        syncPatternInput();
        renderBreadcrumbs();
        runScan();
      });
    }
  }

  function syncPatternInput() {
    const patInput = document.getElementById('expPattern');
    if (!patInput) return;
    const pat = [...prefixPath, '*'];
    patInput.value = pat.join(', ');
  }

  function renderDocInspector(idx) {
    selectedDocIdx = idx;
    const jsonOut = document.getElementById('expJson');
    const docMeta = document.getElementById('expDocMeta');
    const doc = lastDocs[idx];
    for (const row of document.querySelectorAll('.doc-row')) {
      row.classList.toggle('selected', Number(row.dataset.idx) === idx);
    }
    if (!doc) {
      docMeta.textContent = 'Select a document';
      jsonOut.textContent = '{}';
      return;
    }
    const ver = doc.version ? `epoch ${doc.version.epoch} · pos ${doc.version.position}` : '';
    docMeta.textContent = `${(doc.key || []).join(' : ')} ${ver ? '· ' + ver : ''}`;
    if (window.StrataCelBuilder) {
      jsonOut.innerHTML = window.StrataCelBuilder.highlightJson(doc.json);
    } else {
      jsonOut.textContent = JSON.stringify(doc.json, null, 2);
    }
    if (writable) {
      const kInput = document.getElementById('putKey');
      const jInput = document.getElementById('putJson');
      if (kInput && jInput) {
        kInput.value = (doc.key || []).join(', ');
        jInput.value = JSON.stringify(doc.json, null, 2);
      }
    }
  }

  async function runScan() {
    const patRaw = document.getElementById('expPattern').value;
    const pattern = patRaw.split(',').map((s) => s.trim()).filter(Boolean);
    const cel = document.getElementById('expCel').value.trim();
    const body = {
      keyspace: { namespace: selectedNs, keyspace: selectedKs },
      pattern: pattern.length ? pattern : ['*'],
      limit: 50,
      include_metrics: true,
    };
    if (cel) body.filter_cel = cel;

    const listEl = document.getElementById('expDocList');
    const strip = document.getElementById('expMetrics');
    try {
      const data = await window.StrataConsole.rpc('/strata.v1.StrataData/Scan', body);
      lastDocs = data.documents || [];
      const m = data.metrics || {};
      strip.innerHTML = [
        `<span>returned <strong>${Number(m.docs_returned ?? lastDocs.length) || 0}</strong></span>`,
        `<span>examined <strong>${Number(m.keys_examined) || 0}</strong></span>`,
        `<span>seeks <strong>${Number(m.seeks) || 0}</strong></span>`,
        `<span>elapsed <strong>${((Number(m.execution_micros) || 0) / 1000).toFixed(2)} ms</strong></span>`,
        m.used_index ? `<span>index <strong>${esc(m.index_name || 'yes')}</strong></span>` : '',
      ].join('');

      // Discover next-level tuple prefix children for the tree sidebar.
      const nextDepth = prefixPath.length;
      const childSet = new Set();
      for (const d of lastDocs) {
        const k = d.key || [];
        if (k.length > nextDepth + 1) {
          childSet.add(String(k[nextDepth]));
        }
      }
      discoveredChildren.set(`${selectedNs}/${selectedKs}`, childSet);
      if (window.StrataCelBuilder) window.StrataCelBuilder.observeDocs(lastDocs);
      renderTree();

      if (!lastDocs.length) {
        listEl.innerHTML = '<div class="empty-state">No documents matched this key pattern.</div>';
        renderDocInspector(-1);
        return;
      }
      listEl.innerHTML = lastDocs
        .map((d, idx) => {
          const chips = (d.key || []).map((c) => `<span class="key-chip">${esc(c)}</span>`).join('');
          const preview = JSON.stringify(d.json);
          return `<button class="doc-row ${idx === 0 ? 'selected' : ''}" data-idx="${idx}"><div class="key-chips">${chips}</div><div class="doc-preview">${esc(preview)}</div></button>`;
        })
        .join('');
      for (const row of listEl.querySelectorAll('.doc-row')) {
        row.addEventListener('click', () => renderDocInspector(Number(row.dataset.idx)));
      }
      renderDocInspector(0);
    } catch (err) {
      strip.innerHTML = `<span style="color:var(--rose)">${esc(err.message)}</span>`;
      listEl.innerHTML = '<div class="empty-state">Scan failed (check permissions or filter syntax).</div>';
    }
  }

  document.getElementById('expScanBtn')?.addEventListener('click', runScan);
  document.getElementById('expCel')?.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') runScan();
  });
  document.getElementById('copyJsonBtn')?.addEventListener('click', async () => {
    const doc = lastDocs[selectedDocIdx];
    const btn = document.getElementById('copyJsonBtn');
    if (!doc || !btn) return;
    try {
      await navigator.clipboard.writeText(JSON.stringify(doc.json, null, 2));
      const orig = btn.innerHTML;
      btn.textContent = 'Copied';
      setTimeout(() => { btn.innerHTML = orig; }, 1200);
    } catch (_) {}
  });
  if (window.StrataCelBuilder) {
    window.StrataCelBuilder.init(runScan);
  }

  if (writable) {
    document.getElementById('putSaveBtn')?.addEventListener('click', async () => {
      const status = document.getElementById('putStatus');
      try {
        const key = document.getElementById('putKey').value.split(',').map((s) => s.trim()).filter(Boolean);
        const json = JSON.parse(document.getElementById('putJson').value);
        const res = await window.StrataConsole.rpc('/strata.v1.StrataData/Put', {
          keyspace: { namespace: selectedNs, keyspace: selectedKs },
          key,
          json,
        });
        status.textContent = `Saved (pos ${res.version ? res.version.position : '?'})`;
        status.style.color = 'var(--emerald)';
        await runScan();
        window.StrataConsole.refreshAll();
      } catch (err) {
        status.textContent = err.message;
        status.style.color = 'var(--rose)';
      }
    });
  }

  window.StrataExplorer = {
    onCatalog(list) {
      const prevEmpty = namespaces.length === 0;
      namespaces = list || [];
      if (namespaces.length && !currentKeyspaceMeta()) {
        // Prefer the first non-default schema keyspace if present, otherwise first available.
        const richNs = namespaces.find((n) => (n.keyspaces || []).some((k) => (k.key_levels || []).length > 0)) || namespaces[0];
        const richKs = (richNs.keyspaces || []).find((k) => (k.key_levels || []).length > 0) || (richNs.keyspaces || [])[0];
        selectedNs = richNs.name;
        selectedKs = (richKs && richKs.name) || 'default';
        prefixPath = [];
        syncPatternInput();
      }
      renderTree();
      renderBreadcrumbs();
      if (initialized && prevEmpty && namespaces.length) {
        runScan();
      }
    },
    onOpen() {
      if (!initialized) {
        initialized = true;
        if (!namespaces.length) namespaces = window.StrataConsole.getCatalog();
        syncPatternInput();
        renderTree();
        renderBreadcrumbs();
        runScan();
      }
    },
  };
})();
