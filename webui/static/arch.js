/* NASA Log ETL — "How it works" page: architecture, preprocessing, malformed records, engines + code, decisions.
   Loaded before app.js; only declarations here (helpers like $, esc, api, PIPES come from app.js at run time). */
'use strict';

const ARCH_TABS = [
  ['flow', 'Data flow'], ['prep', 'Preprocessing & batching'], ['malformed', 'Malformed records'],
  ['engines', 'Engines & code'], ['decisions', 'Design decisions'],
];

const FLOW = [
  { key: 'raw', title: 'Raw logs', sub: 'Jul95 + Aug95', code: 'rules', anchor: 'R0. Reading input',
    what: 'The two official NASA-HTTP trace files, gunzipped and nothing else. One line is one record: 3,461,613 records in total.',
    how: ['Files are read in order: NASA_access_log_Jul95, then NASA_access_log_Aug95.',
      'Bytes are decoded as UTF-8 with replacement: about 17 lines contain binary junk, and MongoDB rejects invalid UTF-8.',
      'No cleaning, filtering, CSV or JSON conversion happens before the engine.'] },
  { key: 'ctrl', title: 'Controller', sub: 'menu · batching · timer', code: 'controller', anchor: 'def write_batches',
    what: 'controller/run.py is the single entry point (the web UI starts it too). The user picks exactly one pipeline and a batch size.',
    how: ['Creates run_id = <pipeline>_<YYYYMMDD>_<HHMMSS> and starts the runtime timer before the input is opened.',
      'Copies every N raw lines, byte for byte, into work/<run_id>/batches/batch_000001.log, batch_000002.log, …',
      'Starts the chosen engine with the same three arguments for all four: batches dir, output dir, run id.'] },
  { key: 'engine', title: 'One engine', sub: 'parse · clean · Q1–Q3', code: 'pig', anchor: 'REGEX_EXTRACT_ALL', hot: true,
    what: 'MongoDB, Pig, Hive or MapReduce does all of the ETL: parsing (R1–R4), the malformed check (R5), the three queries and per-batch statistics.',
    how: ['Each record is tagged with its batch_id, taken from its batch file name.',
      'Q1–Q3 are computed over all valid records of all batches together (distinct counts cannot be added across batches).',
      'Malformed records are flagged, counted per batch and left out of Q1–Q3. They are never silently dropped.'] },
  { key: 'tsv', title: 'Output contract', sub: '4 TSV outputs', code: 'rules', anchor: 'Query rules',
    what: 'Every engine writes the same files to out/<run_id>/: q1, q2, q3 and batch_stats, tab-separated, with no header.',
    how: ['TSV, not CSV: resource paths contain commas, e.g. /cgi-bin/imagemap/countdown?99,176.',
      'Each item may be one file or a folder of part-* files (the Hadoop engines write folders).',
      'Because the contract is identical, the loader and the report never change when the engine is switched.'] },
  { key: 'load', title: 'Loader', sub: 'one transaction', code: 'loader', anchor: 'def load',
    what: 'report/loader.py reads the four outputs and writes the whole run to PostgreSQL in one transaction.',
    how: ['INSERT runs → INSERT batches → INSERT q1/q2/q3 rows (each with pipeline, run_id, batch_id, executed_at) → UPDATE runs totals.',
      'COMMIT, then the timer stops: runtime = input opened → COMMIT.',
      'If anything fails, the transaction rolls back and the run is marked failed, so there are no partial results.'] },
  { key: 'pg', title: 'PostgreSQL', sub: 'nasa_logs', code: 'schema', anchor: 'CREATE TABLE runs',
    what: 'Tables runs and batches hold the metadata; one table per query holds the results.',
    how: ['Every result row stores pipeline, run_id, batch_id (the last batch the result covers) and executed_at.',
      'runs stores batch_size, num_batches, avg_batch_size, total/valid/malformed records and runtime_sec.',
      'View v_run_summary gives one row per run and query for the report.'] },
  { key: 'report', title: 'Report', sub: 'CLI + web UI', code: 'schema', anchor: 'CREATE VIEW v_run_summary',
    what: 'report/report.py and this web UI read only from PostgreSQL. Rendering the report is not timed.',
    how: ['Shows the pipeline, query names, runtime, batch IDs, batch size and average batch size, then Q1–Q3.',
      '--compare diffs every row of Q1–Q3 between engines inside PostgreSQL (EXCEPT both ways).',
      '--runtimes gives the batch-size experiment.'] },
];

const ENGINE_DOCS = {
  mongodb: { file: 'mongodb', steps: [
    ['Ingest', 'Each batch\'s raw lines go into raw_logs unchanged as {batch_id, line} with insert_many.', 'insert_many'],
    ['Parse per batch', '$match batch → $regexFind for R1/R2/R3 → month lookup → malformed flag → $merge into parsed_logs.', '$regexFind'],
    ['Merge', 'Each parsed batch is merged into parsed_logs as soon as it is loaded.', '$merge'],
    ['Malformed', 'Every document keeps a malformed flag; the queries $match malformed:false, batch_stats counts all.', 'malformed'],
    ['Q2 distinct hosts', 'Two-level $group: first by (path, host), then by path, so no big in-memory sets.', '"$group"'],
  ], why: 'All parsing runs inside MongoDB\'s aggregation framework; Python only moves raw lines. Slowest because every record is written twice (raw and parsed).' },
  pig: { file: 'pig', steps: [
    ['Load + batch_id', 'PigStorage(\'\\u001f\', \'-tagFile\'): the whole raw line is one field and the file name gives the batch_id.', 'tagFile'],
    ['Parse', 'REGEX_EXTRACT_ALL with the shared regexes; it must match the whole line, otherwise the result is null.', 'REGEX_EXTRACT_ALL'],
    ['Malformed', 'SPLIT parsed INTO good / bad on the malformed flag; batch_stats is grouped from all records before the split.', 'SPLIT'],
    ['Q1', 'GROUP BY (log_date, status_code) with COUNT_STAR and SUM. COUNT would skip nulls.', 'COUNT_STAR'],
    ['Q2', 'Nested FOREACH { DISTINCT host }, ORDER count DESC, path ASC, LIMIT 20.', 'DISTINCT'],
  ], why: 'A dataflow language that maps one to one onto the spec: the shortest and most readable pipeline (95 lines).' },
  hive: { file: 'hive', steps: [
    ['Load', 'External table over the batch folder, one STRING column per raw line; nothing is copied.', 'EXTERNAL'],
    ['batch_id', 'The virtual column INPUT__FILE__NAME gives the batch file; regexp_extract takes the number.', 'INPUT__FILE__NAME'],
    ['Parse once', 'One CREATE TEMPORARY TABLE parsed STORED AS ORC AS SELECT … applies R1–R5 with RLIKE + regexp_extract.', 'TEMPORARY TABLE'],
    ['Malformed', 'A malformed 0/1 column on every row; queries filter malformed = 0, batch_stats groups all rows.', 'malformed'],
    ['Q2', 'GROUP BY resource_path with COUNT(DISTINCT host), ORDER BY … LIMIT 20.', 'COUNT(DISTINCT'],
    ['Output', 'INSERT OVERWRITE LOCAL DIRECTORY … FIELDS TERMINATED BY \'\\t\'.', 'LOCAL DIRECTORY'],
  ], why: 'SQL over raw files (schema-on-read). The parsed table is ORC because a text table\'s default Ctrl-A separator corrupted 2 lines that contain that byte.' },
  mapreduce: { file: 'mapreduce', steps: [
    ['Regex', 'The same regexes as every other engine, with Matcher.matches() (whole line).', 'Pattern.compile'],
    ['Map', 'One pass emits tagged keys: B⇥batch for every record, plus Q1⇥date⇥status, Q2⇥path, Q3⇥date⇥hour for valid ones.', 'class ParseMapper'],
    ['Combine', 'Sums the additive B and Q1 values on the map side; Q2/Q3 hosts pass through (distinct is not additive).', 'class SumCombiner'],
    ['Reduce', 'Counts and sums per key; distinct hosts = size of a HashSet for that one key.', 'HashSet'],
    ['Malformed', 'Every record emits a B key with its malformed flag, plus a Hadoop counter nasa:malformed.', 'malformed'],
    ['Top 20', 'Second job: each mapper keeps its local top 20 in a TreeSet, one reducer merges them.', 'TreeSet'],
  ], why: 'Fastest: one read of the input for all three queries, a combiner and no planner, but the most code (296 lines of Java).' },
  controller: { file: 'controller', steps: [
    ['Menu', 'Lists the four pipelines; the user picks exactly one.', 'def choose_pipeline'],
    ['Batching', 'Copies N raw lines per batch file, byte for byte.', 'def write_batches'],
    ['Timer', 'Starts before the input is opened, stops after COMMIT.', 't_start = time.time()'],
    ['Engine call', 'The same contract for every engine.', 'def pipeline_command'],
  ], why: 'The only Python on the data path; it never parses a line.' },
  loader: { file: 'loader', steps: [['Load', 'One transaction per run.', 'def load']], why: 'Loads the four outputs into PostgreSQL; identical for every engine.' },
  schema: { file: 'schema', steps: [['runs', 'Run metadata.', 'CREATE TABLE runs'], ['batches', 'Per-batch counts.', 'CREATE TABLE batches'], ['q2', 'Top resources.', 'CREATE TABLE q2_top_resources'], ['view', 'Report view.', 'CREATE VIEW']], why: 'One table per query, all keyed by run_id.' },
  rules: { file: 'rules', steps: [['R0', 'Reading input.', 'R0.'], ['R1', 'Line regex.', 'R1.'], ['R5', 'Malformed records.', 'R5.'], ['Queries', 'Q1–Q3 definitions.', 'Query rules']], why: 'The single specification all four engines implement.' },
};
const ENGINE_TABS = [['mongodb', 'MongoDB'], ['pig', 'Pig'], ['hive', 'Hive'], ['mapreduce', 'MapReduce'], ['controller', 'Controller'], ['loader', 'Loader'], ['schema', 'Schema'], ['rules', 'Parsing rules']];

const DECISIONS = [
  ['One written spec + answer key', 'spec/parsing_rules.md fixes every regex and rule; spec/reference.py writes expected outputs; compare.py checks each engine on edge (29 lines), sample (20k) and full data.', 'Equivalence is designed in, not hoped for.'],
  ['Engine boundary = file contract', 'Every engine reads batch files and writes the same four TSV outputs.', 'Loader, schema and report are shared, so switching engines changes nothing else.'],
  ['Batches are byte-for-byte copies', 'The controller only cuts the input into files of N unchanged lines.', 'No parsing or cleaning happens outside the engine, as the statement requires.'],
  ['Queries over all batches together', 'Records are tagged with batch_id; Q1–Q3 run once over every batch.', 'Distinct hosts are not additive: {A,B} + {A,C} = 4, but the true answer is 3.'],
  ['Malformed = flagged, counted, excluded', 'Four R5 rules; counted per batch in batch_stats, stored in batches and runs, left out of Q1–Q3.', 'Never silently dropped; all four engines find the same 12 lines.'],
  ['No date functions', 'Date and hour are cut out of the timestamp string.', 'ToDate / $dateFromString / from_unixtime can shift -0400 times into UTC hours and days.'],
  ['UTF-8 with replacement, ASCII regex classes', 'Same decoding and \\s/\\S semantics in Java, PCRE and Python.', 'About 17 binary-junk lines would otherwise be read differently by each engine.'],
  ['TSV everywhere', 'Tab-separated intermediate files; COPY with a quote byte that never occurs.', 'Paths contain commas and backslashes.'],
  ['One transaction, timer at COMMIT', 'The loader commits the whole run at once; the timer runs from opening the input to COMMIT.', 'No partial results; runtime matches the statement\'s definition.'],
  ['Local mode on one laptop', 'Hadoop LocalJobRunner, Pig -x local, Hive with an embedded Derby metastore, mongod on localhost.', 'Same machine and same batch size for every engine, so the runtime comparison is fair.'],
];

let ARCH = { tab: 'flow', flow: 'engine', engine: 'mongodb', bs: 100000, raw: null, mal: null, src: {} };

async function viewArch() {
  const hp = hashParams();
  if (hp.tab && ARCH_TABS.some(([k]) => k === hp.tab)) ARCH.tab = hp.tab;
  if (hp.engine && ENGINE_DOCS[hp.engine]) ARCH.engine = hp.engine;
  main.innerHTML = `<div class="page-head"><div><h1>How it works</h1>
    <p>The architecture behind every run: what happens to a log line from the raw file to PostgreSQL, what counts as preprocessing, how malformed records are handled, and how each engine implements the same specification.</p></div></div>
    <div class="tabs ar-tabs" id="ar-tabs">${ARCH_TABS.map(([k, l]) => `<button class="tab${k === ARCH.tab ? ' on' : ''}" data-k="${k}">${esc(l)}</button>`).join('')}</div>
    <div id="ar-body" class="ar-body"></div>`;
  $$('#ar-tabs .tab').forEach((b) => b.addEventListener('click', () => { ARCH.tab = b.dataset.k; history.replaceState(null, '', `#/arch?tab=${ARCH.tab}`); $$('#ar-tabs .tab').forEach((x) => x.classList.toggle('on', x === b)); drawArch(); }));
  drawArch();
}

function drawArch() {
  ({ flow: archFlow, prep: archPrep, malformed: archMalformed, engines: archEngines, decisions: archDecisions }[ARCH.tab])($('#ar-body'));
}

/* ------------------------------------------------------------------ data flow */
function archFlow(el) {
  el.innerHTML = `<section class="card"><div class="card-head"><div><h2>From raw line to report</h2><p>Click a step. The orange box is the only part that changes when you switch engines.</p></div></div>
    <div class="card-body">
      <div class="ar-flow" id="ar-flow">${FLOW.map((s, i) => `${i ? '<div class="ar-arrow" aria-hidden="true">→</div>' : ''}<button class="ar-step${s.hot ? ' hot' : ''}${s.key === ARCH.flow ? ' on' : ''}" data-k="${s.key}"><b>${esc(s.title)}</b><small>${esc(s.sub)}</small></button>`).join('')}</div>
      <div class="ar-timer"><span></span><em>runtime timer: input opened → PostgreSQL COMMIT</em><span></span></div>
      <div id="ar-flow-detail"></div>
    </div></section>`;
  $$('#ar-flow .ar-step').forEach((b) => b.addEventListener('click', () => { ARCH.flow = b.dataset.k; $$('#ar-flow .ar-step').forEach((x) => x.classList.toggle('on', x === b)); flowDetail(); }));
  flowDetail();
}
function flowDetail() {
  const s = FLOW.find((x) => x.key === ARCH.flow);
  const engines = s.key === 'engine' ? `<div class="ar-engine-row">${PIPE_ORDER.map((p) => `<button class="chip" data-e="${p}"><span class="sw" style="background:var(--p-${p})"></span>${esc(PIPES[p].name)} code</button>`).join('')}</div>` : '';
  $('#ar-flow-detail').innerHTML = `<div class="ar-detail"><h3>${esc(s.title)}</h3><p>${esc(s.what)}</p>
    <ul>${s.how.map((h) => `<li>${esc(h)}</li>`).join('')}</ul>${engines}
    <button class="btn sm" id="ar-see-code">Show the code →</button></div>`;
  $('#ar-see-code').addEventListener('click', () => openCode(s.code, s.anchor));
  $$('#ar-flow-detail [data-e]').forEach((b) => b.addEventListener('click', () => openCode(b.dataset.e)));
}
function openCode(key, anchor) {
  ARCH.engine = key; ARCH.tab = 'engines'; ARCH.pendingAnchor = anchor || null;
  history.replaceState(null, '', `#/arch?tab=engines&engine=${key}`);
  $$('#ar-tabs .tab').forEach((x) => x.classList.toggle('on', x.dataset.k === 'engines'));
  drawArch();
}

/* ------------------------------------------------------------------ preprocessing & batching */
async function archPrep(el) {
  const total = S.status?.datasets?.full?.records || 3461613;
  el.innerHTML = `<div class="stack">
    <div class="grid-2">
      <section class="card card-pad"><h2>What happens outside the engine</h2>
        <ol class="ar-list">
          <li><b>gunzip</b> of the two official .gz files. The statement allows decompression and nothing else.</li>
          <li><b>Cutting into batches.</b> The controller copies every N lines, <i>unchanged</i>, into batch files. This is not parsing or cleaning: it never looks inside a line.</li>
          <li><b>One added byte.</b> Jul95's last line has no trailing newline, so one <code>\\n</code> is added after it; otherwise it would merge with Aug95's first line.</li>
        </ol>
        <p class="muted">Everything else (regexes, the date split, "-" → 0, the malformed check, grouping) happens inside the selected engine.</p>
      </section>
      <section class="card card-pad"><h2>Why queries run over all batches</h2>
        <p class="muted">Every record carries its batch_id, but Q1–Q3 are computed once over all batches. Distinct counts are not additive:</p>
        <div class="ar-hosts"><div><span class="ar-tag">batch 1</span> hosts A, B → <b>2</b></div><div><span class="ar-tag">batch 2</span> hosts A, C → <b>2</b></div>
          <div class="bad">adding per-batch answers → <b>4</b></div><div class="good">true distinct hosts {A, B, C} → <b>3</b></div></div>
      </section>
    </div>
    <section class="card"><div class="card-head"><div><h2>The real bytes the controller copies</h2><p>Read straight from the raw files on disk.</p></div></div><div class="card-body" id="ar-raw"><div class="skeleton" style="height:140px"></div></div></section>
    <section class="card"><div class="card-head"><div><h2>Batch calculator</h2><p>Batch IDs start at 1; the last batch may be smaller and still counts. Average = total records ÷ non-empty batches.</p></div>
      <div class="seg compact" id="ar-bs">${[25000, 50000, 100000, 500000].map((b) => `<button data-b="${b}" class="${b === ARCH.bs ? 'on' : ''}">${fmtCompact(b)}</button>`).join('')}</div></div>
      <div class="card-body" id="ar-calc"></div></section>
  </div>`;
  const calc = () => {
    const b = ARCH.bs; const n = Math.ceil(total / b); const last = total - (n - 1) * b;
    const show = Math.min(n, 140);
    $('#ar-calc').innerHTML = `<div class="kpis k4">${kpi('Batches', fmtInt(n), '', `IDs 1 – ${n}`)}${kpi('Full batches', fmtInt(n - 1), '', `${fmtInt(b)} records each`)}${kpi('Last batch', fmtInt(last), '', 'smaller, still counted')}${kpi('Average batch size', fmt2(total / n), '', `${fmtInt(total)} ÷ ${n}`)}</div>
      <div class="ar-blocks" title="one block per batch">${Array.from({ length: show }, (_, i) => `<i class="${i === n - 1 ? 'last' : ''}" style="flex:${i === n - 1 ? last / b : 1}"></i>`).join('')}${n > show ? `<span class="muted small">+${n - show} more</span>` : ''}</div>`;
  };
  $$('#ar-bs button').forEach((x) => x.addEventListener('click', () => { ARCH.bs = +x.dataset.b; $$('#ar-bs button').forEach((y) => y.classList.toggle('on', y === x)); calc(); }));
  calc();
  try { ARCH.raw = ARCH.raw || await api('/api/arch/raw'); } catch (e) { $('#ar-raw').innerHTML = `<div class="error-box">${esc(e.message)}</div>`; return; }
  const [jul, aug] = ARCH.raw.files;
  $('#ar-raw').innerHTML = `<div class="ar-bytes">
      <div class="ar-bytes-h">${esc(jul.name)} · first 3 lines → batch_000001.log, line 1–3</div>
      ${jul.head.map((l) => `<code>${esc(l)}</code>`).join('')}
      <div class="ar-bytes-h">${esc(jul.name)} · last line ${jul.ends_with_newline ? '' : '<span class="pill neutral">no newline at end of file → controller adds one \\n</span>'}</div>
      <code class="warn">${esc(jul.last)}</code>
      <div class="ar-bytes-h">${esc(aug.name)} · first line (continues the same batch: batches cross the file boundary)</div>
      <code>${esc(aug.head[0])}</code>
    </div>
    <p class="muted small">Jul95's last line is also one of the 12 malformed records (truncated): it is copied unchanged and the engine decides it is malformed.</p>`;
}

/* ------------------------------------------------------------------ malformed records */
async function archMalformed(el) {
  el.innerHTML = `<div class="stack">
    <section class="card card-pad"><h2>What counts as malformed (rule R5)</h2>
      <div class="ar-rules">
        <div><b>R1</b> the line does not match <code>^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "(.*)" (\\d{3}) (\\S+)$</code></div>
        <div><b>R2</b> the timestamp is not <code>dd/Mon/yyyy:hh:mm:ss ±zone</code> or the month is not Jan–Dec</div>
        <div><b>R3</b> the request has fewer than 2 tokens (method and path)</div>
        <div><b>R4</b> bytes is neither <code>-</code> nor all digits</div>
      </div>
      <p class="muted">Malformed records are <b>counted per batch and reported, never silently dropped</b>, and they are left out of Q1–Q3. Every engine writes a malformed count per batch into batch_stats; the loader stores it in <code>batches.malformed_count</code> and <code>runs.malformed_records</code>; the report shows it.</p>
      <div class="ar-how">${[
        ['mongodb', 'malformed flag on each parsed_logs document; queries $match malformed:false'],
        ['pig', 'SPLIT parsed INTO good, bad; batch_stats grouped before the split'],
        ['hive', 'malformed 0/1 column in the ORC parsed table; queries filter on it'],
        ['mapreduce', 'every record emits a B⇥batch key with its flag, plus a Hadoop counter'],
      ].map(([p, t]) => `<div class="ar-how-c" style="${pcVar(p)}"><b>${esc(PIPES[p].name)}</b><span>${esc(t)}</span></div>`).join('')}</div>
    </section>
    <div id="ar-mal"><div class="skeleton" style="height:240px"></div></div>
  </div>`;
  await loadMalformed();
}
async function loadMalformed() {
  let d;
  try { d = ARCH.mal = await api(`/api/arch/malformed?batch_size=${ARCH.bs}`); } catch (e) { $('#ar-mal').innerHTML = `<div class="error-box">${esc(e.message)}</div>`; return; }
  if (d.state === 'pending') { $('#ar-mal').innerHTML = '<div class="card card-pad muted">Scanning 3.46 million lines for malformed records (about 20 s after the server starts)…</div>'; setTimeout(() => { if (ARCH.tab === 'malformed') loadMalformed(); }, 2500); return; }
  if (d.state === 'error') { $('#ar-mal').innerHTML = `<div class="error-box">${esc(d.error)}</div>`; return; }
  if (d.batch_sizes.length && !d.batch_sizes.includes(ARCH.bs)) { ARCH.bs = d.batch_sizes.includes(100000) ? 100000 : d.batch_sizes[0]; return loadMalformed(); }
  const b = ARCH.bs;
  const lines = d.lines.map((l, i) => ({ ...l, n: i + 1, batch: Math.floor((l.global_line - 1) / b) + 1 }));
  const expect = {}; lines.forEach((l) => { expect[l.batch] = (expect[l.batch] || 0) + 1; });
  const expStr = Object.entries(expect).map(([k, v]) => `${k}:${v}`).join(' ');
  const byFile = (f) => lines.filter((l) => l.file === f).length;
  const files = [...new Set(lines.map((l) => l.file))];
  $('#ar-mal').innerHTML = `<div class="stack">
    <div class="kpis k4">${kpi('Malformed', fmtInt(lines.length), '', `of ${fmtInt(d.total)} records`)}${files.map((f) => kpi(f.replace('NASA_access_log_', ''), fmtInt(byFile(f)), '', 'malformed lines')).join('')}${kpi('Valid', fmtInt(d.total - lines.length), '', 'used by Q1–Q3')}</div>
    <section class="card"><div class="card-head"><div><h2>All ${lines.length} malformed lines in the full data</h2><p>Exact raw bytes (non-printable bytes shown as \\xNN), the rule each one breaks, and the batch it lands in.</p></div>
      <div class="seg compact" id="ar-mbs">${d.batch_sizes.map((x) => `<button data-b="${x}" class="${x === b ? 'on' : ''}">batch ${fmtCompact(x)}</button>`).join('')}</div></div>
      <div class="card-body"><div class="ar-mtable">${lines.map((l) => `<div class="ar-mrow"><div class="ar-mmeta"><b>#${l.n}</b><span>${esc(l.file.replace('NASA_access_log_', ''))} line ${fmtInt(l.file_line)}</span><span class="pill neutral">batch ${l.batch}</span><span class="pill failed">${esc(l.rule)}</span></div><code>${esc(l.text)}${l.no_newline ? '<span class="pill neutral">no newline at EOF</span>' : ''}</code><div class="muted small">${esc(l.why)}</div></div>`).join('')}</div></div></section>
    <section class="card"><div class="card-head"><div><h2>Did every engine count the same ones?</h2><p>Read from PostgreSQL: the latest successful full-data run of each engine at batch size ${fmtInt(b)}, batches whose malformed_count &gt; 0. Expected from the line numbers above: <code>${esc(expStr)}</code></p></div></div>
      <div class="card-body"><table class="dt"><thead><tr><th>Pipeline</th><th>Run</th><th class="num">Malformed</th><th>Batches with malformed (batch:count)</th><th>Matches</th></tr></thead><tbody>
      ${PIPE_ORDER.map((p) => { const r = d.runs.find((x) => x.pipeline === p); if (!r) return `<tr><td>${pBadge(p)}</td><td colspan="4" class="muted">no full-data run at this batch size</td></tr>`; const got = r.batches.map((x) => `${x.batch_id}:${x.malformed_count}`).join(' '); const ok = got === expStr && r.malformed_records === lines.length; return `<tr><td>${pBadge(p)}</td><td class="mono">${esc(r.run_id)}</td><td class="num">${fmtInt(r.malformed_records)}</td><td class="mono">${esc(got)}</td><td>${ok ? `<span class="pill success">${ICON_CHECK}identical</span>` : '<span class="pill failed">differs</span>'}</td></tr>`; }).join('')}
      </tbody></table></div></section>
  </div>`;
  $$('#ar-mbs button').forEach((x) => x.addEventListener('click', () => { ARCH.bs = +x.dataset.b; loadMalformed(); }));
}

/* ------------------------------------------------------------------ engines & code */
async function archEngines(el) {
  const k = ARCH.engine; const doc = ENGINE_DOCS[k];
  el.innerHTML = `<div class="stack">
    <div class="seg compact" id="ar-eng">${ENGINE_TABS.map(([key, l]) => `<button data-k="${key}" class="${key === k ? 'on' : ''}">${PIPES[key] ? `<span class="sw" style="background:var(--p-${key})"></span>` : ''}${esc(l)}</button>`).join('')}</div>
    <div class="ar-code-grid">
      <section class="card card-pad ar-steps"><h2>${esc(PIPES[k]?.name || ENGINE_TABS.find((t) => t[0] === k)[1])}</h2><p class="muted">${esc(doc.why)}</p>
        <div id="ar-steplist">${doc.steps.map(([t, d, a], i) => `<button class="ar-stepbtn" data-i="${i}"><b>${esc(t)}</b><span>${esc(d)}</span></button>`).join('')}</div>
        <p class="muted small">Click a step to jump to it in the source.</p></section>
      <section class="card ar-src"><div class="card-head"><div><h2 class="mono" id="ar-path">…</h2></div></div><div class="card-body"><div class="ar-code" id="ar-code"><div class="skeleton" style="height:300px"></div></div></div></section>
    </div></div>`;
  $$('#ar-eng button').forEach((b) => b.addEventListener('click', () => openCode(b.dataset.k)));
  let src;
  try { src = ARCH.src[k] = ARCH.src[k] || await api(`/api/arch/source?key=${k}`); } catch (e) { $('#ar-code').innerHTML = `<div class="error-box">${esc(e.message)}</div>`; return; }
  $('#ar-path').textContent = src.path;
  const lines = src.text.split('\n');
  $('#ar-code').innerHTML = `<pre>${lines.map((l, i) => `<span class="ln" id="L${i + 1}"><em>${i + 1}</em>${esc(l) || ' '}</span>`).join('')}</pre>`;
  const jump = (needle) => {
    if (!needle) return;
    const i = lines.findIndex((l) => l.includes(needle));
    if (i < 0) return;
    $$('#ar-code .ln.hl').forEach((x) => x.classList.remove('hl'));
    for (let j = i; j < Math.min(lines.length, i + 6); j++) $(`#L${j + 1}`).classList.add('hl');
    const box = $('#ar-code'); const row = $(`#L${i + 1}`);
    box.scrollTop = row.offsetTop - box.offsetTop - 60;
  };
  $$('#ar-steplist .ar-stepbtn').forEach((b) => b.addEventListener('click', () => { $$('#ar-steplist .ar-stepbtn').forEach((x) => x.classList.toggle('on', x === b)); jump(doc.steps[+b.dataset.i][2]); }));
  if (ARCH.pendingAnchor) { jump(ARCH.pendingAnchor); ARCH.pendingAnchor = null; }
}

/* ------------------------------------------------------------------ design decisions */
function archDecisions(el) {
  el.innerHTML = `<div class="ar-decisions">${DECISIONS.map(([t, d, w], i) => `<section class="card card-pad"><div class="ar-dn">${i + 1}</div><h3>${esc(t)}</h3><p>${esc(d)}</p><p class="ar-why"><b>Why:</b> ${esc(w)}</p></section>`).join('')}</div>`;
}
