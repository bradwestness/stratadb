(function () {
  function esc(s) {
    return String(s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  }

  // XSS-safe JSON syntax highlighter: escapes HTML first, then wraps JSON tokens.
  function highlightJson(val) {
    const raw = esc(JSON.stringify(val, null, 2) ?? 'null');
    return raw.replace(
      /(&quot;(?:\\u[a-fA-F0-9]{4}|\\[^u]|[^\\&]|&(?!quot;))*&quot;(?:\s*:)?|\b(?:true|false|null)\b|-?\d+(?:\.\d*)?(?:[eE][+-]?\d+)?)/g,
      (match) => {
        if (match.startsWith('&quot;')) {
          if (match.endsWith(':')) {
            return `<span class="hl-key">${match.slice(0, -1)}</span><span class="hl-punc">:</span>`;
          }
          return `<span class="hl-str">${match}</span>`;
        }
        if (match === 'true' || match === 'false') return `<span class="hl-bool">${match}</span>`;
        if (match === 'null') return `<span class="hl-null">${match}</span>`;
        return `<span class="hl-num">${match}</span>`;
      }
    );
  }

  let fieldMeta = new Map(); // path -> { type: 'number'|'boolean'|'string'|'array', samples: Set }
  let onApplyCb = null;

  function collectFields(obj, prefix, depth) {
    if (!obj || typeof obj !== 'object' || Array.isArray(obj) || depth > 1) return;
    for (const [k, v] of Object.entries(obj)) {
      if (!/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(k)) continue;
      const path = prefix ? `${prefix}.${k}` : k;
      if (v === null || v === undefined) continue;
      if (Array.isArray(v)) {
        const entry = fieldMeta.get(path) || { type: 'array', samples: new Set() };
        for (const item of v) {
          if ((typeof item === 'string' || typeof item === 'number') && entry.samples.size < 12) {
            entry.samples.add(String(item));
          }
        }
        fieldMeta.set(path, entry);
      } else if (typeof v === 'object') {
        collectFields(v, path, depth + 1);
      } else {
        const kind = typeof v === 'number' ? 'number' : typeof v === 'boolean' ? 'boolean' : 'string';
        const entry = fieldMeta.get(path) || { type: kind, samples: new Set() };
        if (entry.samples.size < 12) entry.samples.add(String(v));
        fieldMeta.set(path, entry);
      }
    }
  }

  function opsForType(kind) {
    if (kind === 'number') return [['>=', '>='], ['<=', '<='], ['==', '=='], ['!=', '!='], ['>', '>'], ['<', '<']];
    if (kind === 'boolean') return [['==', '=='], ['!=', '!=']];
    if (kind === 'array') return [['in', 'contains item']];
    return [['==', '=='], ['!=', '!='], ['contains', 'contains'], ['startsWith', 'starts with']];
  }

  function quoteCelStr(raw) {
    return `'${String(raw).replace(/\\/g, '\\\\').replace(/'/g, "\\'")}'`;
  }

  function formatClause(path, op, rawVal, kind) {
    const fieldExpr = `doc.${path}`;
    const trimmed = String(rawVal).trim();
    if (!trimmed) return '';
    if (op === 'in') {
      return `${quoteCelStr(trimmed)} in ${fieldExpr}`;
    }
    if (op === 'contains') {
      return `${fieldExpr}.contains(${quoteCelStr(trimmed)})`;
    }
    if (op === 'startsWith') {
      return `${fieldExpr}.startsWith(${quoteCelStr(trimmed)})`;
    }
    let rhs = quoteCelStr(trimmed);
    if (kind === 'number' && /^-?\d+(?:\.\d+)?$/.test(trimmed)) {
      rhs = trimmed;
    } else if (kind === 'boolean' && (trimmed === 'true' || trimmed === 'false')) {
      rhs = trimmed;
    }
    return `${fieldExpr} ${op} ${rhs}`;
  }

  function syncOpsAndHints() {
    const fieldSel = document.getElementById('celField');
    const opSel = document.getElementById('celOp');
    const hints = document.getElementById('celValHints');
    const valInput = document.getElementById('celVal');
    if (!fieldSel || !opSel || !hints) return;
    const meta = fieldMeta.get(fieldSel.value) || { type: 'string', samples: new Set() };
    const ops = opsForType(meta.type);
    const prevOp = opSel.value;
    opSel.innerHTML = ops.map(([v, lbl]) => `<option value="${esc(v)}">${esc(lbl)}</option>`).join('');
    if (ops.some(([v]) => v === prevOp)) opSel.value = prevOp;
    const samples = Array.from(meta.samples).sort();
    hints.innerHTML = samples.map((s) => `<option value="${esc(s)}"></option>`).join('');
    if (valInput) {
      valInput.placeholder = samples.length ? `e.g. ${samples[0]}` : 'value...';
    }
  }

  function renderFieldControls() {
    const fieldSel = document.getElementById('celField');
    const chipsEl = document.getElementById('celChips');
    if (!fieldSel) return;
    const paths = Array.from(fieldMeta.keys()).sort();
    const prev = fieldSel.value;
    if (!paths.length) {
      fieldSel.innerHTML = '<option value="">no fields yet</option>';
      if (chipsEl) chipsEl.innerHTML = '';
      syncOpsAndHints();
      return;
    }
    fieldSel.innerHTML = paths
      .map((p) => `<option value="${esc(p)}">doc.${esc(p)} (${esc(fieldMeta.get(p).type)})</option>`)
      .join('');
    if (paths.includes(prev)) fieldSel.value = prev;
    syncOpsAndHints();

    if (chipsEl) {
      // Build up to 4 helpful one-click quick-filter suggestions from real scanned data.
      const suggestions = [];
      for (const p of paths) {
        if (suggestions.length >= 4) break;
        const meta = fieldMeta.get(p);
        const first = Array.from(meta.samples)[0];
        if (first === undefined) continue;
        if (meta.type === 'boolean') {
          suggestions.push({ label: `${p} == true`, expr: `doc.${p} == true` });
        } else if (meta.type === 'number') {
          const nums = Array.from(meta.samples).map(Number).filter(Number.isFinite).sort((a, b) => a - b);
          const mid = nums[Math.floor(nums.length / 2)];
          if (Number.isFinite(mid)) suggestions.push({ label: `${p} >= ${mid}`, expr: `doc.${p} >= ${mid}` });
        } else if (meta.type === 'string' && meta.samples.size <= 6 && first.length <= 20) {
          suggestions.push({ label: `${p} == '${first}'`, expr: `doc.${p} == ${quoteCelStr(first)}` });
        } else if (meta.type === 'array' && first.length <= 16) {
          suggestions.push({ label: `'${first}' in ${p}`, expr: `${quoteCelStr(first)} in doc.${p}` });
        }
      }
      chipsEl.innerHTML = suggestions
        .map((s) => `<button class="cel-chip" type="button" data-expr="${esc(s.expr)}">${esc(s.label)}</button>`)
        .join('');
      for (const btn of chipsEl.querySelectorAll('.cel-chip')) {
        btn.addEventListener('click', () => appendClause(btn.dataset.expr));
      }
    }
  }

  function appendClause(clause) {
    const celInput = document.getElementById('expCel');
    if (!celInput || !clause) return;
    const cur = celInput.value.trim();
    if (!cur) {
      celInput.value = clause;
    } else if (!cur.includes(clause)) {
      celInput.value = `${cur} && ${clause}`;
    }
    syncClearVisibility();
    if (onApplyCb) onApplyCb();
  }

  function syncClearVisibility() {
    const celInput = document.getElementById('expCel');
    const clearBtn = document.getElementById('celClearBtn');
    if (celInput && clearBtn) {
      clearBtn.style.display = celInput.value.trim() ? 'inline-flex' : 'none';
    }
  }

  function addFromBuilder() {
    const fieldSel = document.getElementById('celField');
    const opSel = document.getElementById('celOp');
    const valInput = document.getElementById('celVal');
    if (!fieldSel || !opSel || !valInput || !fieldSel.value) return;
    const meta = fieldMeta.get(fieldSel.value) || { type: 'string' };
    const clause = formatClause(fieldSel.value, opSel.value, valInput.value, meta.type);
    if (!clause) return;
    valInput.value = '';
    appendClause(clause);
  }

  document.getElementById('celField')?.addEventListener('change', syncOpsAndHints);
  document.getElementById('celAddBtn')?.addEventListener('click', addFromBuilder);
  document.getElementById('celVal')?.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') addFromBuilder();
  });
  document.getElementById('expCel')?.addEventListener('input', syncClearVisibility);
  document.getElementById('celClearBtn')?.addEventListener('click', () => {
    const celInput = document.getElementById('expCel');
    if (celInput) celInput.value = '';
    syncClearVisibility();
    if (onApplyCb) onApplyCb();
  });

  window.StrataCelBuilder = {
    highlightJson,
    init(onApply) {
      onApplyCb = onApply;
      syncClearVisibility();
    },
    resetFields() {
      fieldMeta = new Map();
      renderFieldControls();
    },
    observeDocs(docs) {
      if (!Array.isArray(docs) || !docs.length) return;
      for (const d of docs.slice(0, 50)) {
        collectFields(d.json, '', 0);
      }
      renderFieldControls();
    },
  };
})();
