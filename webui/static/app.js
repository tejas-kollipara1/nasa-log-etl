/* NASA Log ETL — web front end (vanilla JS, no external dependencies). */
'use strict';

/* ======================================================================= helpers */
const $ = (s, r = document) => r.querySelector(s);
const $$ = (s, r = document) => [...r.querySelectorAll(s)];
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const fmtInt = (n) => (n == null ? '–' : Number(n).toLocaleString('en-US'));
const fmt2 = (n) => (n == null ? '–' : Number(n).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 }));
const fmtSec = (s) => (s == null ? '–' : `${Number(s).toFixed(s < 100 ? 2 : 1)} s`);
const compactFmt = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 });
const fmtCompact = (n) => compactFmt.format(n);
const fmtPct = (v, d = 2) => `${(v * 100).toFixed(d)}%`;
function fmtBytes(b) {
  if (b == null) return '–';
  const u = ['B', 'KB', 'MB', 'GB', 'TB']; let i = 0; let v = Number(b);
  while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
  return `${v.toFixed(i ? (v < 10 ? 2 : 1) : 0)} ${u[i]}`;
}
function fmtClock(sec) {
  sec = Math.max(0, sec); const m = Math.floor(sec / 60); const s = sec - m * 60;
  return `${String(m).padStart(2, '0')}:${s.toFixed(1).padStart(4, '0')}`;
}
const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
function fmtDay(iso) { const [y, m, d] = iso.split('-').map(Number); return `${MONTHS[m - 1]} ${d}`; }
function fmtDayLong(iso) { const [y, m, d] = iso.split('-').map(Number); return `${d} ${MONTHS[m - 1]} ${y}`; }
function dateRange(a, b) {
  const out = []; const [ya, ma, da] = a.split('-').map(Number); const [yb, mb, db] = b.split('-').map(Number);
  for (let t = Date.UTC(ya, ma - 1, da); t <= Date.UTC(yb, mb - 1, db); t += 864e5) out.push(new Date(t).toISOString().slice(0, 10));
  return out;
}
function store(k, v) { try { if (v === undefined) return JSON.parse(localStorage.getItem(k)); localStorage.setItem(k, JSON.stringify(v)); } catch { return null; } return v; }
const ICON_CHECK = '<svg viewBox="0 0 24 24"><path d="M5 12.5l4.5 4.5L19 7.5"/></svg>';
const ICON_X = '<svg viewBox="0 0 24 24"><path d="M6 6l12 12M18 6L6 18"/></svg>';
const ICON_DASH = '<svg viewBox="0 0 24 24"><path d="M6 12h12"/></svg>';

async function api(path, opts) {
  const res = await fetch(path, opts);
  let data; try { data = await res.json(); } catch { data = {}; }
  if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
  return data;
}
const post = (path, body) => api(path, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body || {}) });

/* ======================================================================= domain */
const PIPES = {
  mongodb: { name: 'MongoDB', icon: 'Mo', tag: 'Aggregation pipelines: $regexFind parse, $merge per batch, two-level $group for distinct counts.' },
  pig: { name: 'Apache Pig', icon: 'Pig', tag: 'Pig Latin: -tagFile batch IDs, REGEX_EXTRACT_ALL, SPLIT valid/malformed, nested DISTINCT.' },
  hive: { name: 'Apache Hive', icon: 'Hv', tag: 'HiveQL: external raw-line table, one ORC CTAS parse, GROUP BY + COUNT(DISTINCT).' },
  mapreduce: { name: 'MapReduce', icon: 'MR', tag: 'Java Hadoop jobs: tagged composite keys + combiner, then an in-mapper top-20 job.' },
};
const PIPE_ORDER = ['mongodb', 'pig', 'hive', 'mapreduce'];
const pcVar = (p) => `--pc: var(--p-${p})`;
const pBadge = (p) => `<span class="pbadge" style="${pcVar(p)}">${esc(PIPES[p]?.name || p)}</span>`;
function statusPill(s) {
  const ic = s === 'success' ? ICON_CHECK : s === 'running' ? '' : s === 'failed' || s === 'cancelled' ? ICON_X : '';
  return `<span class="pill ${esc(s)}">${ic}${esc(s)}</span>`;
}
function datasetOf(inputFiles) {
  if (inputFiles === 'NASA_access_log_Jul95,NASA_access_log_Aug95') return { key: 'full', label: 'Full logs' };
  if (inputFiles === 'sample.log') return { key: 'sample', label: 'Sample' };
  if (inputFiles === 'edge_cases.log') return { key: 'edge', label: 'Edge cases' };
  return { key: 'other', label: inputFiles };
}
const DATASET_ORDER = ['full', 'sample', 'edge'];
const DATASET_SHORT = { full: 'Full NASA logs', sample: 'Sample', edge: 'Edge cases' };

/* ======================================================================= state */
const S = {
  status: null,
  runtimes: null,
  form: Object.assign({ pipeline: null, dataset: 'full', batch: 100000 }, store('form') || {}),
  job: null, jobAt: 0, jobSince: 0, engineSince: 0, jobKey: null, jobDetail: null,
  pollTimer: null, tickTimer: null, logTab: 'controller',
};
let resizers = [];
const isDark = () => {
  const t = document.documentElement.dataset.theme;
  return t ? t === 'dark' : matchMedia('(prefers-color-scheme: dark)').matches;
};

/* ======================================================================= tooltip */
const TT = $('#tooltip');
function showTip(html, e) {
  TT.innerHTML = html; TT.classList.add('show');
  const pad = 14; const r = TT.getBoundingClientRect();
  let x = e.clientX + pad; let y = e.clientY + pad;
  if (x + r.width > innerWidth - 8) x = e.clientX - r.width - pad;
  if (y + r.height > innerHeight - 8) y = e.clientY - r.height - pad;
  TT.style.left = `${Math.max(8, x)}px`; TT.style.top = `${Math.max(8, y)}px`;
}
function hideTip() { TT.classList.remove('show'); }
const ttRow = (k, v, color) => `<div class="tt-row"><span>${color ? `<i style="background:${color}"></i>` : ''}${esc(k)}</span><b>${esc(v)}</b></div>`;
const ttTitle = (t) => `<div class="tt-title">${esc(t)}</div>`;

/* ======================================================================= charts (SVG) */
function niceStep(raw) { const p = 10 ** Math.floor(Math.log10(raw)); const f = raw / p; return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 2.5 ? 2.5 : f <= 5 ? 5 : 10) * p; }
function ticksFor(max, n = 4) {
  if (!(max > 0)) return [0, 1];
  const s = niceStep(max / n); const top = Math.ceil(max / s - 1e-9) * s; const t = [];
  for (let v = 0; v <= top + s / 2; v += s) t.push(+v.toPrecision(12));
  return t;
}
const topRounded = (x, y, w, h, r) => {
  r = Math.min(r, w / 2, h); if (h <= 0) return '';
  return `M${x},${y + h}V${y + r}Q${x},${y} ${x + r},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + h}Z`;
};
const rightRounded = (x, y, w, h, r) => {
  r = Math.min(r, h / 2, w); if (w <= 0) return '';
  return `M${x},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + h - r}Q${x + w},${y + h} ${x + w - r},${y + h}H${x}Z`;
};
function truncate(s, n) { s = String(s); return s.length > n ? `${s.slice(0, n - 1)}…` : s; }

/** mount a chart: draw(width) -> {svg, tips, onHover?}; re-rendered on resize / theme change */
function mountChart(el, draw) {
  const render = () => {
    const w = Math.max(280, el.clientWidth || 600);
    const { svg, tips, onHover } = draw(w);
    el.innerHTML = svg;
    const root = el.querySelector('svg');
    if (!root || !tips) return;
    root.addEventListener('mousemove', (e) => {
      const t = e.target.closest('[data-i]');
      if (!t) { hideTip(); root.classList.remove('dim'); $$('.hl', root).forEach((m) => m.classList.remove('hl')); onHover && onHover(null, root); return; }
      const i = t.dataset.i;
      showTip(tips[+i], e);
      if (onHover) { onHover(+i, root); return; }
      root.classList.add('dim');
      $$('.mark.hl', root).forEach((m) => m.classList.remove('hl'));
      $$(`.mark[data-m="${i}"]`, root).forEach((m) => m.classList.add('hl'));
    });
    root.addEventListener('mouseleave', () => { hideTip(); root.classList.remove('dim'); onHover && onHover(null, root); });
  };
  render();
  resizers.push(render);
}

function yAxis(ticks, y, x0, x1, fmt) {
  return ticks.map((t) => `<line class="${t === 0 ? 'baseline' : 'grid'}" x1="${x0}" x2="${x1}" y1="${y(t)}" y2="${y(t)}"/>`
    + `<text x="${x0 - 8}" y="${y(t) + 4}" text-anchor="end">${esc(fmt(t))}</text>`).join('');
}

/** vertical single-series bars. items: [{label, value, tip}] */
function vbar(el, { items, color = 'var(--p-mongodb)', yfmt = fmtCompact, height = 240, yTitle = '', xfmt = (s) => s }) {
  mountChart(el, (W) => {
    const m = { l: 58, r: 12, t: 14, b: 30 }; const iw = W - m.l - m.r; const ih = height - m.t - m.b;
    const max = Math.max(1, ...items.map((d) => d.value || 0)); const ticks = ticksFor(max); const top = ticks[ticks.length - 1];
    const y = (v) => m.t + ih - (v / top) * ih;
    const band = iw / Math.max(1, items.length);
    const gap = band >= 10 ? Math.max(2, band * 0.22) : band >= 3 ? 1 : 0;
    const bw = Math.max(0.6, band - gap);
    const every = Math.max(1, Math.ceil(items.length / Math.max(1, iw / 58)));
    let s = `<svg width="${W}" height="${height}" viewBox="0 0 ${W} ${height}" role="img">`;
    s += yAxis(ticks, y, m.l, W - m.r, yfmt);
    if (yTitle) s += `<text class="axis-title" x="${m.l}" y="${m.t - 4}" text-anchor="start">${esc(yTitle)}</text>`;
    items.forEach((d, i) => {
      const x = m.l + i * band + gap / 2; const h = (d.value / top) * ih;
      if (d.value > 0) s += `<path class="mark" data-m="${i}" style="fill:${d.color || color}" d="${topRounded(x, m.t + ih - h, bw, h, bw >= 8 ? 4 : bw / 3)}"/>`;
      s += `<rect class="hit" data-i="${i}" x="${m.l + i * band}" y="${m.t}" width="${band}" height="${ih}"/>`;
      if (i % every === 0) s += `<text x="${m.l + i * band + band / 2}" y="${height - 10}" text-anchor="middle">${esc(xfmt(d.label))}</text>`;
    });
    s += '</svg>';
    return { svg: s, tips: items.map((d) => d.tip) };
  });
}

/** horizontal bars, one row per item; value labelled at the bar end. */
function hbar(el, { items, labelW = 220, rowH = 26, vfmt = fmtInt, mono = false, color = 'var(--p-mongodb)' }) {
  mountChart(el, (W) => {
    const lw = Math.min(labelW, W * 0.42); const m = { l: lw + 12, r: 70, t: 4, b: 4 };
    const iw = W - m.l - m.r; const H = items.length * rowH + m.t + m.b;
    const max = Math.max(1, ...items.map((d) => d.value || 0));
    const chars = Math.floor(lw / (mono ? 7 : 6.4));
    let s = `<svg width="${W}" height="${H}" viewBox="0 0 ${W} ${H}" role="img">`;
    items.forEach((d, i) => {
      const y = m.t + i * rowH; const bh = Math.min(16, rowH - 8); const w = (d.value / max) * iw;
      s += `<text x="${lw}" y="${y + rowH / 2 + 4}" text-anchor="end" ${mono ? 'style="font-family:var(--mono);font-size:11px"' : ''}>${esc(truncate(d.label, chars))}</text>`;
      s += `<path class="mark" data-m="${i}" style="fill:${d.color || color}" d="${rightRounded(m.l, y + (rowH - bh) / 2, Math.max(1, w), bh, 4)}"/>`;
      s += `<text class="val" x="${m.l + w + 6}" y="${y + rowH / 2 + 4}">${esc(d.valueLabel ?? vfmt(d.value))}</text>`;
      s += `<rect class="hit" data-i="${i}" x="0" y="${y}" width="${W}" height="${rowH}"/>`;
    });
    s += '</svg>';
    return { svg: s, tips: items.map((d) => d.tip) };
  });
}

/** grouped bars with min–max whiskers. groups: [{label, items:[{key, value, lo, hi, tip}]}] */
function grouped(el, { groups, keys, colorOf, yfmt = (v) => `${v}`, height = 300, yTitle = '' }) {
  mountChart(el, (W) => {
    const m = { l: 52, r: 12, t: 18, b: 34 }; const iw = W - m.l - m.r; const ih = height - m.t - m.b;
    const max = Math.max(1, ...groups.flatMap((g) => g.items.map((d) => d.hi ?? d.value)));
    const ticks = ticksFor(max); const top = ticks[ticks.length - 1]; const y = (v) => m.t + ih - (v / top) * ih;
    const gband = iw / groups.length; const inner = gband * 0.72; const bw = Math.min(46, (inner - (keys.length - 1) * 2) / keys.length);
    const tips = []; let s = `<svg width="${W}" height="${height}" viewBox="0 0 ${W} ${height}" role="img">`;
    s += yAxis(ticks, y, m.l, W - m.r, yfmt);
    if (yTitle) s += `<text class="axis-title" x="${m.l}" y="${m.t - 6}">${esc(yTitle)}</text>`;
    groups.forEach((g, gi) => {
      const span = keys.length * bw + (keys.length - 1) * 2; const gx = m.l + gi * gband + (gband - span) / 2;
      keys.forEach((k, ki) => {
        const d = g.items.find((it) => it.key === k); const x = gx + ki * (bw + 2);
        if (!d) return;
        const i = tips.length; tips.push(d.tip);
        const h = (d.value / top) * ih;
        s += `<path class="mark" data-m="${i}" style="fill:${colorOf(k)}" d="${topRounded(x, m.t + ih - h, bw, h, 4)}"/>`;
        if (d.lo != null && d.hi != null && d.hi > d.lo) {
          const cx = x + bw / 2;
          s += `<g class="mark" data-m="${i}"><line class="whisker" x1="${cx}" x2="${cx}" y1="${y(d.hi)}" y2="${y(d.lo)}"/><line class="whisker" x1="${cx - 4}" x2="${cx + 4}" y1="${y(d.hi)}" y2="${y(d.hi)}"/><line class="whisker" x1="${cx - 4}" x2="${cx + 4}" y1="${y(d.lo)}" y2="${y(d.lo)}"/></g>`;
        }
        s += `<rect class="hit" data-i="${i}" x="${x - 1}" y="${m.t}" width="${bw + 2}" height="${ih}"/>`;
      });
      s += `<text x="${m.l + gi * gband + gband / 2}" y="${height - 12}" text-anchor="middle" style="font-weight:600;fill:var(--text)">${esc(g.label)}</text>`;
    });
    s += '</svg>';
    return { svg: s, tips };
  });
}

const RAMP_LIGHT = ['#e3effd', '#b6d5f8', '#84b9f3', '#519ced', '#257de0', '#1b64be', '#0f4a96', '#0e3d7e'];
const RAMP_DARK = ['#16263a', '#0f4a96', '#1b64be', '#2370cd', '#338ced', '#6aabf1', '#9dc8f7', '#cce3fd'];
/** heatmap: columns = xs, rows = ys; get(x,y) -> {v, tip} | null; bins = upper edges */
function heatmap(el, { xs, ys, get, edges, xfmt, yfmt, cellH = 13 }) {
  mountChart(el, (W) => {
    const ramp = isDark() ? RAMP_DARK : RAMP_LIGHT;
    const m = { l: 44, r: 8, t: 6, b: 26 }; const iw = W - m.l - m.r; const cw = iw / xs.length;
    const H = m.t + ys.length * cellH + m.b; const tips = [];
    let s = `<svg width="${W}" height="${H}" viewBox="0 0 ${W} ${H}" role="img">`;
    ys.forEach((yv, yi) => {
      if (yi % 3 === 0) s += `<text x="${m.l - 8}" y="${m.t + yi * cellH + cellH - 3}" text-anchor="end">${esc(yfmt(yv))}</text>`;
      xs.forEach((xv, xi) => {
        const c = get(xv, yv); const x = m.l + xi * cw; const yy = m.t + yi * cellH;
        if (!c) { s += `<rect class="cell-empty" x="${x + 0.5}" y="${yy + 0.5}" width="${Math.max(0.5, cw - 1)}" height="${cellH - 1}"/>`; return; }
        let b = edges.findIndex((e) => c.v <= e); if (b < 0) b = edges.length - 1;
        const i = tips.length; tips.push(c.tip);
        s += `<rect data-i="${i}" data-x="${xi}" data-y="${yi}" x="${x + 0.5}" y="${yy + 0.5}" width="${Math.max(0.5, cw - 1)}" height="${cellH - 1}" rx="1.5" style="fill:${ramp[b]}"/>`;
      });
    });
    const every = Math.max(1, Math.ceil(xs.length / (iw / 52)));
    xs.forEach((xv, xi) => { if (xi % every === 0) s += `<text x="${m.l + xi * cw + cw / 2}" y="${H - 8}" text-anchor="middle">${esc(xfmt(xv))}</text>`; });
    s += `<rect id="hm-hl" x="0" y="0" width="0" height="0" fill="none" style="stroke:var(--text);stroke-width:2;pointer-events:none" rx="2" visibility="hidden"/>`;
    s += '</svg>';
    const onHover = (i, root) => {
      const hl = root.querySelector('#hm-hl');
      if (i == null) { hl.setAttribute('visibility', 'hidden'); return; }
      const r = root.querySelector(`rect[data-i="${i}"]`);
      ['x', 'y', 'width', 'height'].forEach((a) => hl.setAttribute(a, r.getAttribute(a)));
      hl.setAttribute('visibility', 'visible');
    };
    return { svg: s, tips, onHover };
  });
}
function rampLegend(edges, fmt) {
  const ramp = isDark() ? RAMP_DARK : RAMP_LIGHT;
  return `<div class="ramp"><span>${esc(fmt(0))}</span><span class="bins">${edges.map((_, i) => `<i style="background:${ramp[i]}"></i>`).join('')}</span><span>≥ ${esc(fmt(edges[edges.length - 2]))}</span><span class="faint">· grey = no records that hour (incl. the 28 Jul–1 Aug outage gap)</span></div>`;
}
const legend = (keys) => `<div class="legend">${keys.map((k) => `<span><i style="background:var(--p-${k})"></i>${esc(PIPES[k]?.name || k)}</span>`).join('')}</div>`;

/* ======================================================================= table */
function dataTable(el, { columns, rows, pageSize = 25, search = true, filename, onRow, sort }) {
  let q = ''; let sortKey = sort?.key; let sortDir = sort?.dir || 1; let page = 0; let view = rows;
  el.innerHTML = `<div class="tbl-tools">${search ? '<input class="input" type="search" placeholder="Filter rows…" aria-label="Filter rows">' : ''}<span class="spacer"></span><span class="faint small cnt"></span>${filename ? '<button class="btn sm csv" type="button">Export CSV</button>' : ''}</div>
    <div class="tbl-scroll"><table class="dt"><thead></thead><tbody></tbody></table></div><div class="pager"></div>`;
  const cmp = (a, b) => (a == null ? -1 : b == null ? 1 : typeof a === 'number' && typeof b === 'number' ? a - b : String(a).localeCompare(String(b), undefined, { numeric: true }));
  function compute() {
    let r = rows;
    if (q) { const ql = q.toLowerCase(); r = r.filter((row) => columns.some((c) => String(row[c.key] ?? '').toLowerCase().includes(ql))); }
    if (sortKey) r = [...r].sort((a, b) => cmp(a[sortKey], b[sortKey]) * sortDir);
    view = r;
  }
  function draw() {
    const pages = Math.max(1, Math.ceil(view.length / pageSize)); page = Math.min(page, pages - 1);
    $('thead', el).innerHTML = `<tr>${columns.map((c) => `<th data-k="${esc(c.key)}" class="${c.num ? 'num' : ''} ${sortKey === c.key ? 'sorted' : ''}">${esc(c.label)}<span class="arr">${sortKey === c.key ? (sortDir > 0 ? '▲' : '▼') : '↕'}</span></th>`).join('')}</tr>`;
    const slice = view.slice(page * pageSize, (page + 1) * pageSize);
    $('tbody', el).innerHTML = slice.length ? slice.map((row, i) => `<tr class="${onRow ? 'clickable' : ''}" data-r="${page * pageSize + i}">${columns.map((c) => `<td class="${c.num ? 'num' : ''} ${c.cls || ''}" ${c.title ? `title="${esc(row[c.key])}"` : ''}>${c.render ? c.render(row[c.key], row) : esc(c.fmt ? c.fmt(row[c.key], row) : row[c.key])}</td>`).join('')}</tr>`).join('')
      : `<tr><td colspan="${columns.length}" class="empty">No rows match.</td></tr>`;
    $('.cnt', el).textContent = `${fmtInt(view.length)} of ${fmtInt(rows.length)} rows`;
    $('.pager', el).innerHTML = pages > 1 ? `<button class="btn sm" data-p="prev" ${page === 0 ? 'disabled' : ''}>‹ Prev</button><span>Page ${page + 1} of ${pages}</span><button class="btn sm" data-p="next" ${page >= pages - 1 ? 'disabled' : ''}>Next ›</button>` : '';
  }
  $('thead', el).addEventListener('click', (e) => {
    const th = e.target.closest('th'); if (!th) return;
    const k = th.dataset.k; if (sortKey === k) sortDir = -sortDir; else { sortKey = k; sortDir = columns.find((c) => c.key === k).num ? -1 : 1; }
    compute(); draw();
  });
  $('.pager', el).addEventListener('click', (e) => { const b = e.target.closest('[data-p]'); if (!b) return; page += b.dataset.p === 'next' ? 1 : -1; draw(); });
  if (onRow) $('tbody', el).addEventListener('click', (e) => { const tr = e.target.closest('tr[data-r]'); if (tr) onRow(view[+tr.dataset.r]); });
  const inp = $('input[type=search]', el);
  if (inp) inp.addEventListener('input', () => { q = inp.value.trim(); page = 0; compute(); draw(); });
  const csv = $('.csv', el);
  if (csv) csv.addEventListener('click', () => {
    const quote = (v) => { const s = String(v ?? ''); return /[",\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s; };
    const text = [columns.map((c) => c.key).join(','), ...view.map((r) => columns.map((c) => quote(r[c.key])).join(','))].join('\n');
    const a = document.createElement('a'); a.href = URL.createObjectURL(new Blob([text], { type: 'text/csv' })); a.download = filename; a.click();
    setTimeout(() => URL.revokeObjectURL(a.href), 1000);
  });
  compute(); draw();
}

/* ======================================================================= system status */
async function refreshStatus() {
  try {
    S.status = await api('/api/status');
  } catch (e) { S.status = null; }
  // input record counts are computed in the background at server start: re-check soon until they are ready
  if (S.status && Object.values(S.status.datasets).some((d) => d.records == null)) setTimeout(refreshStatus, 2500);
  if ($('#preview') && S.status) drawForm();
  const st = S.status; const list = $('#sys-list');
  if (!st) { list.innerHTML = '<div class="sys-row"><span class="dot no"></span><span class="label">UI server unreachable</span></div>'; return; }
  const rows = [['PostgreSQL', st.postgres, 'results DB'], ['MongoDB', st.engines.mongodb.ok, 'mongod'], ['Pig 0.17', st.engines.pig.ok, 'local'], ['Hive 3.1.3', st.engines.hive.ok, 'local'], ['Hadoop MR', st.engines.mapreduce.ok, '3.4.3']];
  list.innerHTML = rows.map(([n, ok, d]) => `<div class="sys-row"><span class="dot ${ok ? 'ok' : 'no'}"></span><span class="label">${n}</span><span class="state">${ok ? esc(d) : 'offline'}</span></div>`).join('');
}

/* ======================================================================= router */
const main = $('#main');
function route() {
  resizers = []; hideTip();
  const parts = (location.hash.slice(1) || '/run').split('?')[0].split('/').filter(Boolean).map(decodeURIComponent);
  const sec = parts[0] || 'run';
  $$('.nav a').forEach((a) => a.classList.toggle('active', a.dataset.nav === sec));
  main.scrollTop = 0; window.scrollTo(0, 0);
  if (sec === 'runs' && parts[1]) return viewRunDetail(parts[1]);
  ({ run: viewRun, runs: viewRuns, db: viewDb, compare: viewCompare, experiments: viewExperiments, arch: viewArch }[sec] || viewRun)();
}
window.addEventListener('hashchange', route);
let rzT; window.addEventListener('resize', () => { clearTimeout(rzT); rzT = setTimeout(() => resizers.forEach((f) => f()), 120); });

/* ======================================================================= view: run */
async function viewRun() {
  main.innerHTML = `
  <div class="page-head"><div>
    <h1>Run a pipeline</h1>
    <p>Choose <b>one</b> execution engine, the input logs and a batch size. The run goes through
    <code>controller/run.py</code> (the same tool as the command line): raw lines are cut into batches, the chosen engine
    parses, cleans and runs Q1–Q3, and the results are loaded into PostgreSQL in one transaction.</p>
  </div></div>
  <div class="stack">
    <section class="card card-pad">
      <div class="step-label"><span class="step-num">1</span><h2>Execution pipeline</h2></div>
      <div class="pipes" id="pipes"></div>
    </section>
    <section class="card card-pad">
      <div class="grid-2">
        <div><div class="step-label"><span class="step-num">2</span><h2>Input logs</h2></div><div class="seg" id="ds"></div></div>
        <div><div class="step-label"><span class="step-num">3</span><h2>Batch size</h2><span class="faint small">input records per batch</span></div>
          <div class="field"><input class="input num" id="bs" type="number" min="1" step="1" inputmode="numeric" aria-label="Batch size"><div class="chips" id="bs-chips"></div></div></div>
      </div>
      <div class="preview" id="preview"></div>
    </section>
    <section class="card card-pad">
      <div class="launch-bar"><div class="cmd" id="cmd"></div><button class="btn primary big" id="go" type="button"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M7 4l12 8-12 8z"/></svg>Run pipeline</button></div>
      <div id="form-err" style="margin-top:12px" hidden></div>
    </section>
    <section class="card" id="live" hidden></section>
  </div>`;
  if (!S.status) await refreshStatus();
  if (!S.runtimes) { try { S.runtimes = await api('/api/runtimes'); } catch { /* DB down: cards just lack timings */ } }
  drawForm();
  if (S.job && S.job.state !== 'idle') { S.jobKey = null; renderLive(); }
}

function typicalRuntime(p) {
  const g = S.runtimes?.groups?.filter((x) => x.pipeline === p) || [];
  const at = g.find((x) => x.batch_size === 100000) || g[g.length - 1];
  return at ? `≈ ${Math.round(at.mean)} s on full data @ ${fmtCompact(at.batch_size)}` : 'no full-data run yet';
}

function drawForm() {
  const st = S.status; const f = S.form;
  const eng = st?.engines || {};
  if (f.pipeline && eng[f.pipeline] && !eng[f.pipeline].ok) f.pipeline = null;
  $('#pipes').innerHTML = PIPE_ORDER.map((p) => {
    const ok = eng[p]?.ok;
    return `<button type="button" class="pipe ${f.pipeline === p ? 'selected' : ''}" data-p="${p}" style="${pcVar(p)}" ${ok ? '' : 'disabled'} aria-pressed="${f.pipeline === p}">
      <span class="pipe-check">${ICON_CHECK}</span>
      <span class="pipe-top"><span class="pipe-icon">${PIPES[p].icon}</span><span class="pipe-name">${PIPES[p].name}</span></span>
      <span class="pipe-tag">${esc(PIPES[p].tag)}</span>
      <span class="pipe-foot"><span>${ok ? esc(typicalRuntime(p)) : `<span style="color:var(--bad)">● ${esc(eng[p]?.detail || 'unavailable')}</span>`}</span></span>
    </button>`;
  }).join('');
  const ds = st?.datasets || {};
  $('#ds').innerHTML = DATASET_ORDER.map((k) => `<button type="button" class="${f.dataset === k ? 'on' : ''}" data-d="${k}">${DATASET_SHORT[k]}<small>${ds[k]?.records != null ? `${fmtInt(ds[k].records)} records` : '…'}</small></button>`).join('');
  const presets = f.dataset === 'full' ? [25000, 50000, 100000, 500000] : f.dataset === 'sample' ? [1000, 5000, 10000, 20000] : [5, 10, 29];
  $('#bs-chips').innerHTML = presets.map((n) => `<button type="button" class="chip ${+f.batch === n ? 'on' : ''}" data-b="${n}">${fmtCompact(n)}</button>`).join('');
  const bs = $('#bs'); if (document.activeElement !== bs) bs.value = f.batch;
  drawPreview();

  $('#pipes').onclick = (e) => { const b = e.target.closest('.pipe'); if (!b || b.disabled) return; f.pipeline = b.dataset.p; store('form', f); drawForm(); };
  $('#ds').onclick = (e) => {
    const b = e.target.closest('[data-d]'); if (!b) return; f.dataset = b.dataset.d;
    f.batch = { full: 100000, sample: 5000, edge: 10 }[f.dataset]; store('form', f); drawForm();
  };
  $('#bs-chips').onclick = (e) => { const b = e.target.closest('[data-b]'); if (!b) return; f.batch = +b.dataset.b; store('form', f); drawForm(); };
  bs.oninput = () => { f.batch = bs.value; store('form', f); $$('#bs-chips .chip').forEach((c) => c.classList.toggle('on', +c.dataset.b === +f.batch)); drawPreview(); };
  $('#go').onclick = startRun;
}

function drawPreview() {
  const f = S.form; const N = S.status?.datasets?.[f.dataset]?.records; const B = Math.floor(+f.batch);
  const valid = Number.isFinite(B) && B > 0 && String(f.batch).trim() !== '';
  const busy = S.job?.state === 'running';
  if (N != null && valid) {
    const nb = Math.ceil(N / B); const last = N - (nb - 1) * B;
    $('#preview').innerHTML = `<div><b>${fmtInt(N)}</b><span>records</span></div><div><b>${fmtInt(nb)}</b><span>batches · IDs 1–${fmtInt(nb)}</span></div>
      <div><b>${fmtInt(Math.min(B, N))}</b><span>records per full batch</span></div><div><b>${fmtInt(last)}</b><span>final batch${last < B ? ' (smaller, still counted)' : ''}</span></div>
      <div><b>${fmt2(N / nb)}</b><span>average batch size</span></div>`;
  } else {
    $('#preview').innerHTML = `<div><span>${valid ? 'counting input records…' : 'enter a positive whole number'}</span></div>`;
  }
  const files = { full: 'data/NASA_access_log_Jul95 data/NASA_access_log_Aug95', sample: 'data/sample.log', edge: 'spec/edge_cases.log' }[f.dataset];
  $('#cmd').innerHTML = `<span class="prompt">$</span><span>python controller/run.py --pipeline ${f.pipeline ? esc(f.pipeline) : '&lt;choose&gt;'} --batch-size ${esc(valid ? B : '?')}${f.dataset === 'full' ? '' : ` --input ${files}`}</span>`;
  $('#go').disabled = !f.pipeline || !valid || busy;
  $('#go').title = busy ? 'A run is already in progress' : !f.pipeline ? 'Choose a pipeline first' : '';
}

async function startRun() {
  const f = S.form; const err = $('#form-err'); err.hidden = true;
  try {
    await post('/api/run', { pipeline: f.pipeline, dataset: f.dataset, batch_size: Math.floor(+f.batch) });
    S.job = null; S.jobSince = 0; S.engineSince = 0; S.jobKey = null; S.jobDetail = null;
    S.logTab = f.pipeline === 'mongodb' ? 'controller' : 'engine';
    await pollJob(true);
    $('#live')?.scrollIntoView({ behavior: 'smooth', block: 'start' });
  } catch (e) {
    err.hidden = false; err.innerHTML = `<div class="error-box">${esc(e.message)}</div>`;
  }
}

/* ---------- live job polling ---------- */
async function pollJob(force) {
  clearTimeout(S.pollTimer);
  const seq = S.pollSeq = (S.pollSeq || 0) + 1; S.pollAt = performance.now();
  let snap;
  // a poll that hangs (busy machine, dropped connection) must not stop updates: time it out and retry
  try { snap = await api(`/api/job?since=${S.jobSince}&engine_since=${S.engineSince}`, { signal: AbortSignal.timeout(6000) }); }
  catch { if (seq === S.pollSeq) S.pollTimer = setTimeout(pollJob, 1500); return; }
  if (seq !== S.pollSeq) return;   // a newer poll superseded this one
  if (snap.state === 'idle') { S.job = null; updateNavLive(); return; }
  const key = `${snap.pipeline}|${snap.command}|${snap.run_id || ''}`;
  const prevState = force ? undefined : S.job?.state;
  if (!S.job || force) S.job = { ...snap, lines: [], engine_lines: [] };
  Object.assign(S.job, { ...snap, lines: S.job.lines.concat(snap.lines), engine_lines: S.job.engine_lines.concat(snap.engine_lines) });
  if (S.job.engine_lines.length > 3000) S.job.engine_lines.splice(0, S.job.engine_lines.length - 3000);
  S.job._newLines = snap.lines; S.job._newEngine = snap.engine_lines;
  S.jobSince = snap.next; S.engineSince = snap.engine_next; S.jobAt = performance.now();
  if (snap.state === 'running') S.pollTimer = setTimeout(pollJob, 700);   // schedule first so a render error can't stop polling
  updateNavLive();
  if ($('#live')) renderLive(key);
  if (snap.state !== 'running' && prevState !== snap.state) {
    S.runtimes = null; refreshStatus();
    if (snap.state === 'success' && snap.run_id) {
      try { S.jobDetail = await api(`/api/runs/${encodeURIComponent(snap.run_id)}`); } catch { S.jobDetail = null; }
      if ($('#live')) renderLive(key, true);
    }
    if ($('#go')) drawPreview();
  }
}
function updateNavLive() {
  const a = $('.nav a[data-nav="run"]'); const running = S.job?.state === 'running';
  const dot = a.querySelector('.live-dot');
  if (running && !dot) a.insertAdjacentHTML('beforeend', '<span class="live-dot" title="run in progress"></span>');
  if (!running && dot) dot.remove();
}

const PHASES = [
  ['batching', 'Batching', 'raw lines → batch files'],
  ['engine', 'Engine', 'parse · clean · Q1–Q3'],
  ['loading', 'PostgreSQL load', 'one transaction'],
  ['done', 'Done', 'runtime recorded'],
];
function lineClass(l) {
  if (/FAILED|ERROR|Exception|Traceback|error:/i.test(l) && !/ERROR_?RATE/i.test(l)) return 'l-err';
  if (/completed successfully|Success!|script completed|IDENTICAL/.test(l)) return 'l-ok';
  if (/^(Run |Batching:|Running |\[mongodb\]|\[pig\]|\[hive\]|\[mapreduce\]|\s+(records processed|batches|runtime|view results))/.test(l)) return 'l-info';
  if (/ INFO |^\d{4}-\d\d-\d\d .* (INFO|WARN)/.test(l)) return 'l-dim';
  return '';
}

function renderLive(key, final) {
  const j = S.job; const box = $('#live'); if (!j || !box) return;
  box.hidden = false;
  if (S.jobKey !== key || final) {
    S.jobKey = key;
    const hadoop = j.pipeline !== 'mongodb';
    box.innerHTML = `
      <div class="live-head">${pBadge(j.pipeline)}<span class="rid">${esc(j.run_id || 'starting…')}</span><span id="live-pill"></span>
        <span class="faint small">${esc(DATASET_SHORT[j.dataset])} · batch size ${fmtInt(j.batch_size)}</span>
        <span class="timer" id="timer">00:00.0</span>
        <button class="btn sm danger" id="cancel" type="button" ${j.state === 'running' ? '' : 'hidden'}>Cancel</button></div>
      <div class="stepper" id="stepper"></div>
      <div id="banner"></div>
      <div class="console-wrap">
        <div class="tabs" role="tablist">
          <button class="tab" data-t="controller" type="button">Controller output <span class="count" id="c-count">0</span></button>
          ${hadoop ? `<button class="tab" data-t="engine" type="button">${esc(PIPES[j.pipeline].name)} engine log <span class="count" id="e-count">0</span></button>` : ''}
        </div>
        <div class="console" id="con-controller"></div>
        ${hadoop ? '<div class="console" id="con-engine"></div>' : ''}
      </div>`;
    if (!hadoop) S.logTab = 'controller';
    appendLines($('#con-controller'), j.lines, true);
    if (hadoop) appendLines($('#con-engine'), j.engine_lines, true);
    $('.tabs', box).onclick = (e) => { const t = e.target.closest('[data-t]'); if (!t) return; S.logTab = t.dataset.t; syncTabs(); };
    $('#cancel').onclick = async () => { if (confirm('Cancel this run? The engine process will be stopped and nothing is written to PostgreSQL.')) { await post('/api/job/cancel'); pollJob(); } };
    syncTabs();
  } else {
    appendLines($('#con-controller'), j._newLines || []);
    if ($('#con-engine')) appendLines($('#con-engine'), j._newEngine || []);
  }
  j._newLines = []; j._newEngine = [];
  $('#c-count').textContent = fmtInt(j.lines.length);
  if ($('#e-count')) $('#e-count').textContent = fmtInt(j.engine_lines.length);
  $('#live-pill').innerHTML = statusPill(j.state);
  $('.rid', box).textContent = j.run_id || 'starting…';
  $('#cancel').hidden = j.state !== 'running';

  const pi = PHASES.findIndex((p) => p[0] === j.phase);
  $('#stepper').innerHTML = PHASES.map(([k, t, sub], i) => {
    let cls = '';
    if (j.state === 'success' || i < pi) cls = 'done';
    else if (i === Math.max(0, pi)) cls = j.state === 'running' ? 'active' : (j.state === 'failed' || j.state === 'cancelled') ? 'fail' : '';
    const ic = cls === 'done' ? '✓' : cls === 'fail' ? '✕' : `<span>${i + 1}</span>`;
    return `<div class="st ${cls}"><span class="ic">${ic}</span><span class="tx"><b>${t}</b><small>${sub}</small></span></div>`;
  }).join('');

  const banner = $('#banner');
  if (j.state === 'success') {
    const r = S.jobDetail?.run;
    banner.innerHTML = `<div class="result-banner ok"><span class="big-ic">${ICON_CHECK}</span><div class="msg"><b>Run completed and stored in PostgreSQL</b>
      <span class="muted">${r ? `${fmtInt(r.total_records)} records (${fmtInt(r.malformed_records)} malformed) · ${fmtInt(r.num_batches)} batches, avg ${fmt2(r.avg_batch_size)} · runtime ${fmtSec(r.runtime_sec)}` : 'loading summary…'}</span></div>
      <a class="btn primary" href="#/runs/${encodeURIComponent(j.run_id)}">View results →</a><a class="btn" href="#/db?run=${encodeURIComponent(j.run_id)}">Rows in PostgreSQL</a><a class="btn" href="#/compare">Compare pipelines</a></div>`;
  } else if (j.state === 'failed' || j.state === 'cancelled') {
    banner.innerHTML = `<div class="result-banner bad"><span class="big-ic">${ICON_X}</span><div class="msg"><b>Run ${j.state === 'cancelled' ? 'cancelled' : 'failed'}</b>
      <span class="muted">${j.state === 'cancelled' ? 'The engine was stopped; nothing was written to PostgreSQL.' : 'The failure is recorded in the runs table. See the output below for the cause.'}</span></div></div>`;
  } else banner.innerHTML = '';
  startTick();
}
function syncTabs() {
  $$('#live .tab').forEach((t) => t.classList.toggle('on', t.dataset.t === S.logTab));
  const c = $('#con-controller'); const e = $('#con-engine');
  if (c) c.hidden = S.logTab !== 'controller';
  if (e) e.hidden = S.logTab !== 'engine';
  const vis = S.logTab === 'engine' ? e : c; if (vis) vis.scrollTop = vis.scrollHeight;
}
function appendLines(con, lines, reset) {
  if (!con) return;
  const stick = reset || con.scrollHeight - con.scrollTop - con.clientHeight < 40;
  if (reset) con.textContent = '';
  const frag = document.createDocumentFragment();
  for (const l of lines) { const d = document.createElement('div'); d.textContent = l || ' '; const c = lineClass(l); if (c) d.className = c; frag.appendChild(d); }
  con.appendChild(frag);
  while (con.childElementCount > 3000) con.firstElementChild.remove();
  if (stick) con.scrollTop = con.scrollHeight;
}
function startTick() {
  if (S.tickTimer) return;
  const tick = () => {
    const t = $('#timer'); const j = S.job;
    if (!t || !j) { S.tickTimer = null; return; }
    const live = j.state === 'running' ? (performance.now() - S.jobAt) / 1000 : 0;
    if (j.state === 'running' && performance.now() - (S.pollAt || 0) > 8000) pollJob();   // watchdog
    t.textContent = fmtClock(j.elapsed + live);
    S.tickTimer = j.state === 'running' ? setTimeout(tick, 100) : null;
  };
  tick();
}

/* ======================================================================= view: runs list */
async function viewRuns() {
  main.innerHTML = `<div class="page-head"><div><h1>Runs &amp; results</h1>
    <p>Every execution stored in the PostgreSQL <code>runs</code> table, newest first. Open a run to see its batches and the Q1–Q3 results read back from the database.</p></div></div>
    <div class="card card-pad"><div class="filters" id="filters"></div><div style="margin-top:14px" id="runs-tbl"><div class="skeleton"></div></div></div>`;
  let runs;
  try { runs = await api('/api/runs'); } catch (e) { $('#runs-tbl').innerHTML = `<div class="error-box">${esc(e.message)}</div>`; return; }
  const f = Object.assign({ pipeline: 'all', dataset: 'all', status: 'all' }, store('runsFilter') || {});
  const draw = () => {
    store('runsFilter', f);
    const counts = (k, v) => runs.filter((r) => (k === 'pipeline' ? r.pipeline : k === 'status' ? r.status : datasetOf(r.input_files).key) === v).length;
    $('#filters').innerHTML = `
      <div class="chips">${['all', ...PIPE_ORDER].map((p) => `<button type="button" class="chip ${f.pipeline === p ? 'on' : ''}" data-f="pipeline" data-v="${p}">${p === 'all' ? `All pipelines · ${runs.length}` : `<span class="sw" style="background:var(--p-${p})"></span>${PIPES[p].name} · ${counts('pipeline', p)}`}</button>`).join('')}</div>
      <label>Input <select class="input" data-f="dataset"><option value="all">All inputs</option>${DATASET_ORDER.map((d) => `<option value="${d}" ${f.dataset === d ? 'selected' : ''}>${DATASET_SHORT[d]} (${counts('dataset', d)})</option>`).join('')}</select></label>
      <label>Status <select class="input" data-f="status"><option value="all">Any</option>${['success', 'failed'].map((s) => `<option value="${s}" ${f.status === s ? 'selected' : ''}>${s} (${counts('status', s)})</option>`).join('')}</select></label>`;
    const rows = runs.filter((r) => (f.pipeline === 'all' || r.pipeline === f.pipeline) && (f.status === 'all' || r.status === f.status) && (f.dataset === 'all' || datasetOf(r.input_files).key === f.dataset))
      .map((r) => ({ ...r, input: datasetOf(r.input_files).label }));
    dataTable($('#runs-tbl'), {
      rows, pageSize: 20, filename: 'runs.csv', onRow: (r) => { location.hash = `#/runs/${encodeURIComponent(r.run_id)}`; },
      columns: [
        { key: 'status', label: 'Status', render: (v) => statusPill(v) },
        { key: 'run_id', label: 'Run ID', cls: 'mono' },
        { key: 'pipeline', label: 'Pipeline', render: (v) => pBadge(v) },
        { key: 'input', label: 'Input' },
        { key: 'batch_size', label: 'Batch size', num: true, fmt: fmtInt },
        { key: 'num_batches', label: 'Batches', num: true, fmt: fmtInt },
        { key: 'avg_batch_size', label: 'Avg batch', num: true, fmt: fmt2 },
        { key: 'total_records', label: 'Records', num: true, fmt: fmtInt },
        { key: 'malformed_records', label: 'Malformed', num: true, fmt: fmtInt },
        { key: 'runtime_sec', label: 'Runtime', num: true, fmt: fmtSec },
        { key: 'executed_at', label: 'Executed at', fmt: (v) => (v || '').slice(5, 16) },
      ],
    });
  };
  $('#filters').addEventListener('click', (e) => { const b = e.target.closest('[data-f]'); if (b && b.tagName === 'BUTTON') { f[b.dataset.f] = b.dataset.v; draw(); } });
  $('#filters').addEventListener('change', (e) => { const s = e.target.closest('select[data-f]'); if (s) { f[s.dataset.f] = s.value; draw(); } });
  draw();
}

/* ======================================================================= view: run detail */
async function viewRunDetail(id) {
  main.innerHTML = `<div class="crumb"><a href="#/runs">Runs</a> / <span class="mono">${esc(id)}</span></div><div class="skeleton" style="height:90px"></div>`;
  let d;
  try { d = await api(`/api/runs/${encodeURIComponent(id)}`); } catch (e) { main.innerHTML = `<div class="crumb"><a href="#/runs">Runs</a></div><div class="error-box">${esc(e.message)}</div>`; return; }
  const r = d.run; const b = d.batches; const lastB = b.length ? b[b.length - 1].batch_id : null; const ds = datasetOf(r.input_files);
  main.innerHTML = `
    <div class="crumb"><a href="#/runs">Runs</a> / <span class="mono">${esc(r.run_id)}</span></div>
    <div class="page-head"><div>
      <h1 style="display:flex;align-items:center;gap:12px;flex-wrap:wrap"><span class="mono" style="font-size:22px">${esc(r.run_id)}</span>${pBadge(r.pipeline)}${statusPill(r.status)}</h1>
      <div class="meta-strip" style="margin-top:10px"><span>Input <b>${esc(r.input_files)}</b></span><span>Started <b>${esc((r.started_at || '').slice(0, 19))}</b></span><span>Results written <b>${esc((r.executed_at || '').slice(0, 19))}</b></span></div>
    </div>
    <div style="display:flex;gap:8px;flex-wrap:wrap"><a class="btn" href="#/db?run=${encodeURIComponent(r.run_id)}">Open in PostgreSQL</a><a class="btn" href="#/compare?dataset=${ds.key}&batch=${r.batch_size}">Compare with other pipelines</a></div></div>
    <div class="stack">
      <div class="kpis">
        ${kpi('Runtime', r.runtime_sec != null ? Number(r.runtime_sec).toFixed(2) : '–', 's', 'read input → DB commit')}
        ${kpi('Records processed', fmtInt(r.total_records), '', `${fmtInt(r.valid_records)} valid`)}
        ${kpi('Malformed', fmtInt(r.malformed_records), '', 'counted, not dropped')}
        ${kpi('Batches', fmtInt(r.num_batches), '', lastB ? `batch IDs 1–${lastB}` : '—')}
        ${kpi('Batch size', fmtInt(r.batch_size), '', 'records per batch')}
        ${kpi('Avg batch size', fmt2(r.avg_batch_size), '', 'records ÷ batches')}
      </div>
      ${r.status !== 'success' ? `<div class="error-box">This run did not complete, so it has no stored results. It is kept in the runs table as a record of the failure.</div>` : `
      <section class="card"><div class="card-head"><div><h2>Batches</h2><p>Records per batch as stored in <code>batches</code>. The final batch may be smaller and is still counted.</p></div></div>
        <div class="card-body"><div class="chart" id="batch-chart"></div></div></section>
      <section class="card"><div class="card-head"><div><h2>Query results</h2><p>Read back from PostgreSQL. Every stored row carries <code>pipeline=${esc(r.pipeline)}</code>, <code>run_id</code>, <code>batch_id=${esc(lastB)}</code> (results cover batches 1–${esc(lastB)}) and <code>executed_at</code>.</p></div></div>
        <div class="card-body"><div class="tabs" id="qtabs"></div><div id="qbody" style="padding-top:16px"></div></div></section>`}
    </div>`;
  if (r.status !== 'success') return;

  vbar($('#batch-chart'), {
    items: b.map((x) => ({ label: x.batch_id, value: x.record_count, tip: ttTitle(`Batch ${x.batch_id}`) + ttRow('Records', fmtInt(x.record_count)) + ttRow('Malformed', fmtInt(x.malformed_count)) })),
    color: `var(--p-${r.pipeline})`, height: 200, yTitle: 'records', xfmt: (v) => `#${v}`,
  });

  const tabs = [['q1', 'Q1 · Daily Traffic Summary', d.q1_daily_traffic.length], ['q2', 'Q2 · Top Requested Resources', d.q2_top_resources.length], ['q3', 'Q3 · Hourly Error Analysis', d.q3_hourly_errors.length]];
  let cur = ['q1', 'q2', 'q3'].includes(hashParams().tab) ? hashParams().tab : store('qtab') || 'q1';
  const showTab = () => {
    resizers = resizers.slice(0, 1); // keep the batch chart
    $('#qtabs').innerHTML = tabs.map(([k, t, n]) => `<button type="button" class="tab ${cur === k ? 'on' : ''}" data-q="${k}">${t}<span class="count">${fmtInt(n)} rows</span></button>`).join('');
    ({ q1: renderQ1, q2: renderQ2, q3: renderQ3 })[cur]($('#qbody'), d, r);
  };
  $('#qtabs').onclick = (e) => { const t = e.target.closest('[data-q]'); if (!t) return; cur = t.dataset.q; store('qtab', cur); showTab(); };
  showTab();
}
const kpi = (k, v, unit, sub) => `<div class="card kpi"><div class="k">${esc(k)}</div><div class="v">${esc(v)}${unit ? `<small>${esc(unit)}</small>` : ''}</div><div class="s">${esc(sub)}</div></div>`;

function renderQ1(el, d, r) {
  const rows = d.q1_daily_traffic;
  el.innerHTML = `<p class="muted" style="margin:0 0 12px">For each <b>log date</b> and <b>HTTP status code</b>: total requests and total bytes transferred.</p>
    <div style="display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;margin-bottom:6px"><h3>Daily totals (all status codes)</h3><div class="seg compact" id="q1m"><button type="button" class="on" data-m="req">Requests</button><button type="button" data-m="bytes">Bytes</button></div></div>
    <div class="chart" id="q1c"></div><div style="margin-top:18px" id="q1t"></div>`;
  if (!rows.length) { $('#q1c').innerHTML = '<div class="empty">No rows.</div>'; return; }
  const byDay = new Map();
  rows.forEach((x) => { const e = byDay.get(x.log_date) || { req: 0, bytes: 0, codes: [] }; e.req += x.request_count; e.bytes += x.total_bytes; e.codes.push(x); byDay.set(x.log_date, e); });
  const days = dateRange(rows[0].log_date, rows.reduce((a, x) => (x.log_date > a ? x.log_date : a), rows[0].log_date));
  const draw = (metric) => {
    resizers = resizers.slice(0, 1);
    vbar($('#q1c'), {
      items: days.map((day) => {
        const e = byDay.get(day);
        if (!e) return { label: day, value: 0, tip: ttTitle(fmtDayLong(day)) + '<div class="muted">No log records (server outage gap)</div>' };
        const top = [...e.codes].sort((a, b) => b.request_count - a.request_count).slice(0, 5);
        return { label: day, value: e[metric], tip: ttTitle(fmtDayLong(day)) + ttRow('Requests', fmtInt(e.req)) + ttRow('Bytes', `${fmtBytes(e.bytes)}`) + '<div style="margin-top:6px" class="muted small">Top status codes</div>' + top.map((c) => ttRow(`HTTP ${c.status_code}`, fmtInt(c.request_count))).join('') };
      }),
      color: `var(--p-${r.pipeline})`, height: 240, yTitle: metric === 'req' ? 'requests per day' : 'bytes per day', yfmt: metric === 'req' ? fmtCompact : fmtBytes, xfmt: fmtDay,
    });
  };
  draw('req');
  $('#q1m').onclick = (e) => { const b = e.target.closest('[data-m]'); if (!b) return; $$('#q1m button').forEach((x) => x.classList.toggle('on', x === b)); draw(b.dataset.m); };
  dataTable($('#q1t'), {
    rows, filename: `${r.run_id}_q1.csv`,
    columns: [{ key: 'log_date', label: 'log_date' }, { key: 'status_code', label: 'status_code', num: true }, { key: 'request_count', label: 'request_count', num: true, fmt: fmtInt }, { key: 'total_bytes', label: 'total_bytes', num: true, fmt: fmtInt }],
  });
}

function renderQ2(el, d, r) {
  const rows = d.q2_top_resources;
  el.innerHTML = `<p class="muted" style="margin:0 0 12px">The 20 most requested <b>resource paths</b>, with total bytes and the number of <b>distinct hosts</b> (counted across all batches, never summed per batch).</p>
    <div class="chart" id="q2c"></div><div style="margin-top:18px" id="q2t"></div>`;
  hbar($('#q2c'), {
    items: rows.map((x) => ({ label: x.resource_path, value: x.request_count, tip: ttTitle(`#${x.rank_no}  ${x.resource_path}`) + ttRow('Requests', fmtInt(x.request_count)) + ttRow('Total bytes', `${fmtInt(x.total_bytes)} (${fmtBytes(x.total_bytes)})`) + ttRow('Distinct hosts', fmtInt(x.distinct_host_count)) })),
    labelW: 300, mono: true, color: `var(--p-${r.pipeline})`,
  });
  dataTable($('#q2t'), {
    rows, search: false, filename: `${r.run_id}_q2.csv`,
    columns: [{ key: 'rank_no', label: 'rank', num: true }, { key: 'resource_path', label: 'resource_path', cls: 'path', title: true }, { key: 'request_count', label: 'request_count', num: true, fmt: fmtInt }, { key: 'total_bytes', label: 'total_bytes', num: true, fmt: fmtInt }, { key: 'distinct_host_count', label: 'distinct_host_count', num: true, fmt: fmtInt }],
  });
}

function renderQ3(el, d, r) {
  const rows = d.q3_hourly_errors;
  el.innerHTML = `<p class="muted" style="margin:0 0 12px">For each <b>date and hour</b>: requests with status 400–599, all requests, the error rate (errors ÷ all) and distinct hosts that produced errors.</p>
    <div style="display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;margin-bottom:6px"><h3>Hour of day × date</h3><div class="seg compact" id="q3m"><button type="button" class="on" data-m="error_rate">Error rate</button><button type="button" data-m="error_request_count">Error requests</button><button type="button" data-m="distinct_error_hosts">Distinct error hosts</button></div></div>
    <div class="chart" id="q3c"></div><div id="q3l"></div><div style="margin-top:18px" id="q3t"></div>`;
  if (!rows.length) { $('#q3c').innerHTML = '<div class="empty">No rows.</div>'; return; }
  const idx = new Map(rows.map((x) => [`${x.log_date}|${x.log_hour}`, x]));
  const dates = dateRange(rows[0].log_date, rows.reduce((a, x) => (x.log_date > a ? x.log_date : a), rows[0].log_date));
  const draw = (metric) => {
    resizers = resizers.slice(0, 1);
    const vals = rows.map((x) => x[metric]).sort((a, b) => a - b);
    const cap = vals[Math.floor(vals.length * 0.98)] || vals[vals.length - 1] || 1;
    const nb = 8; const edges = Array.from({ length: nb }, (_, i) => (i === nb - 1 ? Infinity : (cap * (i + 1)) / (nb - 1)));
    const vf = metric === 'error_rate' ? (v) => fmtPct(v, v < 0.1 ? 1 : 0) : (v) => fmtInt(Math.round(v));
    heatmap($('#q3c'), {
      xs: dates, ys: Array.from({ length: 24 }, (_, i) => i), xfmt: fmtDay, yfmt: (h) => `${String(h).padStart(2, '0')}:00`,
      edges,
      get: (dt, h) => {
        const x = idx.get(`${dt}|${h}`); if (!x) return null;
        return { v: x[metric], tip: ttTitle(`${fmtDayLong(dt)}, ${String(h).padStart(2, '0')}:00–${String(h).padStart(2, '0')}:59`) + ttRow('Error rate', fmtPct(x.error_rate, 3)) + ttRow('Error requests', fmtInt(x.error_request_count)) + ttRow('All requests', fmtInt(x.total_request_count)) + ttRow('Distinct error hosts', fmtInt(x.distinct_error_hosts)) };
      },
    });
    $('#q3l').innerHTML = rampLegend(edges, vf);
  };
  let metric = 'error_rate'; draw(metric);
  $('#q3m').onclick = (e) => { const b = e.target.closest('[data-m]'); if (!b) return; $$('#q3m button').forEach((x) => x.classList.toggle('on', x === b)); metric = b.dataset.m; draw(metric); };
  dataTable($('#q3t'), {
    rows, filename: `${r.run_id}_q3.csv`,
    columns: [{ key: 'log_date', label: 'log_date' }, { key: 'log_hour', label: 'log_hour', num: true }, { key: 'error_request_count', label: 'error_request_count', num: true, fmt: fmtInt }, { key: 'total_request_count', label: 'total_request_count', num: true, fmt: fmtInt }, { key: 'error_rate', label: 'error_rate', num: true, fmt: (v) => v.toFixed(4) }, { key: 'distinct_error_hosts', label: 'distinct_error_hosts', num: true, fmt: fmtInt }],
  });
}

/* ======================================================================= view: PostgreSQL */
const DB_TABLE_NOTE = {
  runs: 'one row per run', batches: 'one row per batch', q1_daily_traffic: 'Query 1 results',
  q2_top_resources: 'Query 2 results', q3_hourly_errors: 'Query 3 results',
};
async function viewDb() {
  const hp = hashParams();
  main.innerHTML = `<div class="page-head"><div><h1>Stored in PostgreSQL</h1>
    <p>What the loader wrote to the reporting database <code>nasa_logs</code>, read straight from the tables with the SQL shown on each card. The browser only picks the run; it never sends SQL.</p></div></div>
    <div class="card card-pad" style="margin-bottom:18px"><div class="db-bar"><label>Run <select class="input" id="dbrun"></select></label><span class="grow"></span><a class="btn" id="dbreport" href="#/runs">Open the report for this run</a></div></div>
    <div id="db"><div class="skeleton" style="height:300px"></div></div>`;
  let d;
  try { d = await api(`/api/db${hp.run ? `?run_id=${encodeURIComponent(hp.run)}` : ''}`); } catch (e) { $('#db').innerHTML = `<div class="error-box">${esc(e.message)}</div>`; return; }
  if (!d.run_id) { $('#db').innerHTML = '<div class="card empty">No runs stored yet. Start one from <a href="#/run">Run pipeline</a>.</div>'; return; }
  $('#dbrun').innerHTML = d.runs.map((r) => `<option value="${esc(r.run_id)}" ${r.run_id === d.run_id ? 'selected' : ''}>${esc(r.run_id)} · ${esc(datasetOf(r.input_files).label)} · batch ${fmtInt(r.batch_size)} · ${esc(r.status)}</option>`).join('');
  $('#dbrun').onchange = (e) => { location.hash = `#/db?run=${encodeURIComponent(e.target.value)}`; };
  $('#dbreport').href = `#/runs/${encodeURIComponent(d.run_id)}`;
  const req = new Set(d.required);
  const schemaCards = Object.entries(d.schema).map(([t, cols]) => `<div class="db-table"><div class="db-tname"><b class="mono">${esc(t)}</b><span class="muted small">${esc(DB_TABLE_NOTE[t] || '')}</span></div>
      ${cols.map((c) => `<div class="db-col ${req.has(c.column) && t.startsWith('q') ? 'req' : ''}"><span class="mono">${esc(c.column)}</span><span class="faint small">${esc(c.type)}</span></div>`).join('')}</div>`).join('');
  $('#db').innerHTML = `<div class="stack">
    <section class="card"><div class="card-head"><div><h2>Schema</h2><p>One table per query. The highlighted columns, <code>pipeline</code>, <code>run_id</code>, <code>batch_id</code> and <code>executed_at</code>, are on every result row, as the statement requires. Created by <code>sql/schema.sql</code>.</p></div></div>
      <div class="card-body"><div class="db-schema">${schemaCards}</div></div></section>
    ${d.panels.map((p) => `<section class="card"><div class="card-head"><div><h2>${esc(p.title)}</h2><p>${esc(p.what)} ${p.rows.length < p.total ? `Showing the first ${fmtInt(p.rows.length)} of <b>${fmtInt(p.total)}</b> rows.` : `<b>${fmtInt(p.total)}</b> row${p.total === 1 ? '' : 's'}.`}</p></div></div>
      <div class="card-body"><code class="db-sql">${esc(p.sql)}</code><div id="dbp-${esc(p.key)}" style="margin-top:12px"></div></div></section>`).join('')}
  </div>`;
  const isNum = (v) => typeof v === 'number';
  d.panels.forEach((p) => {
    if (p.key === 'runs' && p.rows.length === 1) {   // one wide row: show it as column | value
      const row = p.rows[0];
      dataTable($('#dbp-runs'), {
        rows: p.columns.map((c) => ({ column: c, value: row[c] == null ? 'NULL' : typeof row[c] === 'string' && /^\d{4}-\d\d-\d\d \d\d:/.test(row[c]) ? row[c].slice(0, 19) : row[c] })),
        search: false, pageSize: 20,
        columns: [{ key: 'column', label: 'column', cls: 'mono' }, { key: 'value', label: 'value', cls: 'mono' }],
      });
      return;
    }
    dataTable($(`#dbp-${p.key}`), {
      rows: p.rows, search: false, pageSize: p.key === 'batches' ? 12 : 25,
      columns: p.columns.map((c) => ({
        key: c, label: c, num: p.rows.length > 0 && isNum(p.rows[0][c]), cls: req.has(c) && /^q[123]$/.test(p.key) ? 'req mono' : (c === 'run_id' ? 'mono' : ''),
        fmt: (v) => (v == null ? 'NULL' : typeof v === 'string' && /^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d/.test(v) ? v.slice(0, 19) : v),
      })),
    });
  });
}

/* ======================================================================= view: compare */
function hashParams() { const q = location.hash.split('?')[1] || ''; return Object.fromEntries(new URLSearchParams(q)); }
async function viewCompare() {
  const hp = hashParams();
  const st = { dataset: hp.dataset || 'full', batch: hp.batch || '' };
  main.innerHTML = `<div class="page-head"><div><h1>Compare pipelines</h1>
    <p>The latest successful run of each pipeline on the same input, and a row-by-row check <b>inside PostgreSQL</b> that their Q1, Q2 and Q3 results are identical (<code>EXCEPT</code> both ways; Q3's float error rate compared within 1e-9).</p></div></div>
    <div class="card card-pad" style="margin-bottom:18px"><div class="filters"><div class="seg compact" id="cds"></div><label>Batch size <select class="input" id="cbs"></select></label></div></div>
    <div id="cmp"><div class="skeleton"></div></div>`;
  const load = async () => {
    history.replaceState(null, '', `#/compare?dataset=${st.dataset}${st.batch ? `&batch=${st.batch}` : ''}`);
    $('#cds').innerHTML = DATASET_ORDER.map((k) => `<button type="button" data-d="${k}" class="${st.dataset === k ? 'on' : ''}">${DATASET_SHORT[k]}</button>`).join('');
    $('#cmp').innerHTML = '<div class="skeleton"></div>';
    let c;
    try { c = await api(`/api/compare?dataset=${st.dataset}${st.batch ? `&batch_size=${st.batch}` : ''}`); } catch (e) { $('#cmp').innerHTML = `<div class="error-box">${esc(e.message)}</div>`; return; }
    if (st.batch && !c.batch_sizes.includes(+st.batch)) { st.batch = ''; return load(); }
    $('#cbs').innerHTML = `<option value="">Latest run, any batch size</option>${c.batch_sizes.map((b) => `<option value="${b}" ${+st.batch === b ? 'selected' : ''}>${fmtInt(b)}</option>`).join('')}`;
    renderCompare(c);
    renderAnswerKey(st);
  };
  $('#cds').onclick = (e) => { const b = e.target.closest('[data-d]'); if (!b) return; st.dataset = b.dataset.d; st.batch = ''; load(); };
  $('#cbs').onchange = (e) => { st.batch = e.target.value; load(); };
  load();
}

function renderCompare(c) {
  const el = $('#cmp'); const runs = c.runs;
  if (!runs.length) { el.innerHTML = '<div class="card empty">No successful runs on this input yet. Start one from <a href="#/run">Run pipeline</a>.</div>'; return; }
  const base = runs[0]; const others = runs.slice(1);
  const allIdentical = c.checks.length > 0 && c.checks.every((x) => x.result === 'IDENTICAL');
  const same = (k) => runs.every((r) => r[k] === base[k]);
  const missing = PIPE_ORDER.filter((p) => !runs.some((r) => r.pipeline === p));
  let verdict;
  if (runs.length < 2) verdict = `<div class="verdict neutral"><span class="big-ic">${ICON_DASH}</span><div><b>Only one pipeline has run on this input</b><span class="muted">Run another pipeline with the same input to compare results.</span></div></div>`;
  else if (allIdentical) verdict = `<div class="verdict ok"><span class="big-ic">${ICON_CHECK}</span><div><b>All ${runs.length} pipelines produce identical results</b><span class="muted">${c.checks.length} checks (${others.length} runs × Q1, Q2, Q3) against <span class="mono">${esc(base.run_id)}</span>: 0 differing rows.${missing.length ? ` Not yet run: ${missing.map((p) => PIPES[p].name).join(', ')}.` : ''}</span></div></div>`;
  else verdict = `<div class="verdict bad"><span class="big-ic">${ICON_X}</span><div><b>Results differ</b><span class="muted">${c.checks.filter((x) => x.result !== 'IDENTICAL').length} of ${c.checks.length} checks found differing rows. See the matrix below.</span></div></div>`;

  const byRun = new Map(c.checks.map((x) => [`${x.compared_run}|${x.query}`, x]));
  el.innerHTML = `<div class="stack">${verdict}
    <div class="grid-2">
      <section class="card"><div class="card-head"><div><h2>Result equivalence</h2><p>Differing rows vs the baseline run (${esc(PIPES[base.pipeline]?.name)}).</p></div></div>
        <div class="card-body matrix-wrap"><table class="matrix"><thead><tr><th></th><th>Q1 daily traffic</th><th>Q2 top 20</th><th>Q3 hourly errors</th></tr></thead><tbody>
          <tr><th>${pBadge(base.pipeline)}</th>${['Q1', 'Q2', 'Q3'].map(() => '<td class="cell base">baseline</td>').join('')}</tr>
          ${others.map((o) => `<tr><th>${pBadge(o.pipeline)}</th>${['Q1', 'Q2', 'Q3'].map((q) => { const x = byRun.get(`${o.run_id}|${q}`); const ok = x?.result === 'IDENTICAL'; return `<td class="cell ${ok ? 'ok' : 'bad'}">${ok ? '✓ IDENTICAL' : '✕ DIFFERENT'}<small>${fmtInt(x?.differing_rows)} differing rows</small></td>`; }).join('')}</tr>`).join('')}
        </tbody></table></div></section>
      <section class="card"><div class="card-head"><div><h2>Runtime</h2><p>Read input → PostgreSQL commit, seconds.</p></div></div>
        <div class="card-body"><div class="chart" id="cmp-rt"></div></div></section>
    </div>
    <section class="card" id="ak"><div class="card-head"><div><h2>Answer key</h2><p>Checking the stored rows against the expected output…</p></div></div><div class="card-body"><div class="skeleton" style="height:80px"></div></div></section>
    <section class="card"><div class="card-head"><div><h2>Runs compared</h2><p>Same input${same('batch_size') ? ` and batch size (${fmtInt(base.batch_size)})` : ''}. Record, malformed and batch counts ${same('total_records') && same('malformed_records') ? 'agree across all pipelines ✓' : 'do not all agree'}.</p></div></div>
      <div class="card-body" id="cmp-tbl"></div></section>
  </div>`;
  hbar($('#cmp-rt'), {
    items: runs.map((r) => ({ label: PIPES[r.pipeline]?.name || r.pipeline, value: Number(r.runtime_sec) || 0, valueLabel: fmtSec(r.runtime_sec), color: `var(--p-${r.pipeline})`, tip: ttTitle(r.run_id) + ttRow('Runtime', fmtSec(r.runtime_sec)) + ttRow('Batch size', fmtInt(r.batch_size)) + ttRow('Batches', fmtInt(r.num_batches)) })),
    labelW: 120, rowH: 40,
  });
  dataTable($('#cmp-tbl'), {
    rows: runs, search: false, onRow: (r) => { location.hash = `#/runs/${encodeURIComponent(r.run_id)}`; },
    columns: [
      { key: 'pipeline', label: 'Pipeline', render: (v) => pBadge(v) }, { key: 'run_id', label: 'Run ID', cls: 'mono' },
      { key: 'batch_size', label: 'Batch size', num: true, fmt: fmtInt }, { key: 'num_batches', label: 'Batches', num: true, fmt: fmtInt },
      { key: 'avg_batch_size', label: 'Avg batch', num: true, fmt: fmt2 }, { key: 'total_records', label: 'Records', num: true, fmt: fmtInt },
      { key: 'malformed_records', label: 'Malformed', num: true, fmt: fmtInt }, { key: 'runtime_sec', label: 'Runtime', num: true, fmt: fmtSec },
    ],
  });
}

async function renderAnswerKey(st) {
  const box = $('#ak'); if (!box) return;
  let a;
  try { a = await api(`/api/answerkey?dataset=${st.dataset}${st.batch ? `&batch_size=${st.batch}` : ''}`); } catch (e) { box.querySelector('.card-body').innerHTML = `<div class="error-box">${esc(e.message)}</div>`; return; }
  if (!$('#ak') || !a.results.length) { box.remove(); return; }
  const outs = ['q1', 'q2', 'q3', 'batch_stats'];
  const label = { q1: 'Q1', q2: 'Q2', q3: 'Q3', batch_stats: 'Batch counts' };
  const all = a.results.every((r) => r.checks.length && r.checks.every((c) => c.ok));
  box.innerHTML = `<div class="card-head"><div><h2>Answer key ${all ? '<span class="pill success">' + ICON_CHECK + 'all match</span>' : '<span class="pill failed">' + ICON_X + 'mismatch</span>'}</h2>
    <p>An independent check: the rows each pipeline stored in PostgreSQL against <code>${esc(a.reference)}</code>, the output of <code>spec/reference.py</code> (the parsing rules written in plain Python, separate from every engine). Same rules as <code>spec/compare.py</code>: Q2 in rank order, Q3's error rate within 1e-6. Batch counts are checked at batch size ${fmtInt(a.reference_batch_size)}, the batch size the answer key was written for.</p></div></div>
    <div class="card-body matrix-wrap"><table class="matrix"><thead><tr><th></th>${outs.map((o) => `<th>${label[o]}</th>`).join('')}</tr></thead><tbody>
    ${a.results.map((r) => `<tr><th>${pBadge(r.pipeline)}<div class="faint small mono">${esc(r.run_id)}</div></th>${outs.map((o) => { const c = r.checks.find((x) => x.output === o); if (!c) return '<td class="cell base">n/a<small>other batch size</small></td>'; return `<td class="cell ${c.ok ? 'ok' : 'bad'}">${c.ok ? '✓ MATCH' : '✕ MISMATCH'}<small>${fmtInt(c.got_rows)} / ${fmtInt(c.ref_rows)} rows${c.ok ? '' : `, ${fmtInt(c.differing)} differ`}</small></td>`; }).join('')}</tr>`).join('')}
    </tbody></table></div>`;
}

/* ======================================================================= view: experiments */
async function viewExperiments() {
  main.innerHTML = `<div class="page-head"><div><h1>Runtime experiments</h1>
    <p>All successful full-data runs (3,461,613 records), grouped by batch size. Bars show the mean runtime; whiskers show the fastest and slowest of repeated runs. Runs were executed one at a time on the same laptop.</p></div></div>
    <div id="exp"><div class="skeleton" style="height:300px"></div></div>`;
  let d;
  try { d = S.runtimes = await api('/api/runtimes'); } catch (e) { $('#exp').innerHTML = `<div class="error-box">${esc(e.message)}</div>`; return; }
  if (!d.groups.length) { $('#exp').innerHTML = '<div class="card empty">No full-data runs yet.</div>'; return; }
  const sizes = [...new Set(d.groups.map((g) => g.batch_size))].sort((a, b) => a - b);
  const keys = PIPE_ORDER.filter((p) => d.groups.some((g) => g.pipeline === p));
  const get = (b, p) => d.groups.find((g) => g.batch_size === b && g.pipeline === p);
  const complete = sizes.filter((b) => keys.every((p) => get(b, p)));
  const fastest = complete.map((b) => keys.reduce((a, p) => (get(b, p).mean < get(b, a).mean ? p : a), keys[0]));
  const oneWinner = fastest.length && fastest.every((p) => p === fastest[0]);
  const slowest = complete.map((b) => keys.reduce((a, p) => (get(b, p).mean > get(b, a).mean ? p : a), keys[0]));
  const oneLoser = slowest.length && slowest.every((p) => p === slowest[0]);
  const nRuns = d.runs.length;
  $('#exp').innerHTML = `<div class="stack">
    <div class="kpis k4">
      ${kpi('Full-data runs', fmtInt(nRuns), '', `${keys.length} pipelines, ${sizes.length} batch sizes`)}
      ${kpi('Fastest overall', oneWinner ? PIPES[fastest[0]].name : 'varies', '', oneWinner ? `at every batch size tested by all 4` : 'depends on batch size')}
      ${kpi('Slowest overall', oneLoser ? PIPES[slowest[0]].name : 'varies', '', oneLoser ? 'at every batch size tested by all 4' : 'depends on batch size')}
      ${kpi('Best single run', fmtSec(Math.min(...d.runs.map((r) => r.runtime_sec))), '', (() => { const r = d.runs.reduce((a, x) => (x.runtime_sec < a.runtime_sec ? x : a)); return `${PIPES[r.pipeline].name} @ ${fmtInt(r.batch_size)}`; })())}
    </div>
    <section class="card"><div class="card-head"><div><h2>Runtime by batch size</h2><p>Mean seconds, read input → PostgreSQL commit. Hover a bar for min / max / number of runs.</p></div></div>
      <div class="card-body">${legend(keys)}<div class="chart" id="exp-chart"></div></div></section>
    <section class="card"><div class="card-head"><div><h2>Table</h2><p>Mean of n runs, with [min – max] when a configuration was repeated.</p></div></div>
      <div class="card-body" id="exp-tbl"></div></section>
    <div class="note">Why the ranking looks like this: MapReduce reads the input once for all three queries and pre-aggregates with a combiner; Pig and Hive compile each script into several MapReduce jobs and pay planner / metastore start-up; MongoDB writes every record twice (raw and parsed documents) before aggregating.</div>
  </div>`;
  grouped($('#exp-chart'), {
    keys, colorOf: (k) => `var(--p-${k})`, yTitle: 'seconds', height: 320,
    groups: sizes.map((b) => ({
      label: `${fmtCompact(b)} / batch`,
      items: keys.map((p) => { const g = get(b, p); return g && { key: p, value: g.mean, lo: g.n > 1 ? g.min : null, hi: g.n > 1 ? g.max : null, tip: ttTitle(`${PIPES[p].name} · batch size ${fmtInt(b)}`) + ttRow('Mean runtime', fmtSec(g.mean), `var(--p-${p})`) + (g.n > 1 ? ttRow('Fastest', fmtSec(g.min)) + ttRow('Slowest', fmtSec(g.max)) : '') + ttRow('Runs', g.n) + ttRow('Batches', fmtInt(g.num_batches)) }; }).filter(Boolean),
    })),
  });
  const rows = sizes.map((b) => { const any = d.groups.find((g) => g.batch_size === b); const row = { batch_size: b, num_batches: any.num_batches, avg_batch_size: any.avg_batch_size }; keys.forEach((p) => { const g = get(b, p); row[p] = g ? g.mean : null; row[`${p}_t`] = g ? (g.n > 1 ? `${g.mean.toFixed(1)} [${g.min.toFixed(0)}–${g.max.toFixed(0)}] n=${g.n}` : g.mean.toFixed(1)) : '–'; }); return row; });
  dataTable($('#exp-tbl'), {
    rows, search: false, filename: 'runtimes.csv',
    columns: [{ key: 'batch_size', label: 'Batch size', num: true, fmt: fmtInt }, { key: 'num_batches', label: 'Batches', num: true }, { key: 'avg_batch_size', label: 'Avg batch', num: true, fmt: fmt2 },
      ...keys.map((p) => ({ key: p, label: `${PIPES[p].name} (s)`, num: true, fmt: (v, row) => row[`${p}_t`] }))],
  });
}

/* ======================================================================= theme + boot */
(function initTheme() {
  const t = store('theme'); if (t === 'light' || t === 'dark') document.documentElement.dataset.theme = t;
  $('#theme-toggle').addEventListener('click', () => {
    const next = isDark() ? 'light' : 'dark';
    document.documentElement.dataset.theme = next; store('theme', next);
    resizers.forEach((f) => f());
    const rl = $('#q3l'); if (rl && $('#q3m .on')) $('#q3m .on').click();
  });
})();

refreshStatus();
setInterval(refreshStatus, 20000);
document.addEventListener('visibilitychange', () => { if (!document.hidden && S.job?.state === 'running') pollJob(); });
route();
pollJob();
