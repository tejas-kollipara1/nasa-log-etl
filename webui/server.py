#!/usr/bin/env python3
"""Web front end for the multi-pipeline ETL tool.

    bash webui/start.sh                  # sets up the engines' PATH, then serves http://127.0.0.1:8839
    python webui/server.py --port 8839   # if demo_env.sh is already sourced

The browser UI is a front end over the existing tool. It does not re-implement any part of the ETL:
  * "Run" starts controller/run.py as a subprocess, exactly as on the command line, and streams its output
    plus the engine's own log file (out/<run_id>/<pipeline>.log);
  * every result shown is read back from PostgreSQL (the same tables report/report.py reads), and the
    cross-pipeline equivalence check is report.compare_data().
Standard library + psycopg/pymongo only (already in requirements.txt). Binds to 127.0.0.1 only.
"""
import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from datetime import date, datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import psycopg

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STATIC = os.path.join(ROOT, "webui", "static")
sys.path.insert(0, os.path.join(ROOT, "report"))
import report  # noqa: E402  (reuses compare_data / runtimes_data / PIPELINES / FULL_INPUT)

PG_DSN = report.PG_DSN
PIPELINES = report.PIPELINES

# The only inputs the UI can run on (no arbitrary paths from the browser).
DATASETS = {
    "full": {"label": "Full NASA logs (Jul95 + Aug95)",
             "files": [os.path.join(ROOT, "data", "NASA_access_log_Jul95"),
                       os.path.join(ROOT, "data", "NASA_access_log_Aug95")]},
    "sample": {"label": "Sample (first 20,000 lines)", "files": [os.path.join(ROOT, "data", "sample.log")]},
    "edge": {"label": "Edge cases (spec/edge_cases.log)", "files": [os.path.join(ROOT, "spec", "edge_cases.log")]},
}
_line_counts = {}


def dataset_lines(key, wait=False):
    """Number of input records in a dataset, or None while the startup count is still running."""
    if key not in _line_counts and wait:
        n = 0
        for f in DATASETS[key]["files"]:
            if not os.path.isfile(f):
                return None
            with open(f, "rb") as fh:
                for chunk in iter(lambda: fh.read(1 << 22), b""):
                    n += chunk.count(b"\n")
                fh.seek(max(0, os.path.getsize(f) - 1))
                if os.path.getsize(f) and fh.read(1) != b"\n":
                    n += 1      # last line without a newline still counts (controller does the same)
        _line_counts[key] = n
    return _line_counts.get(key)


def count_datasets():
    """Count every dataset once at startup (the full logs take a while on a cold disk cache)."""
    for k in ("edge", "sample", "full"):
        dataset_lines(k, wait=True)


def engine_status():
    """Is each engine runnable on this machine? (Checked on every status request.)"""
    mongo_ok = False
    try:
        from pymongo import MongoClient
        MongoClient(serverSelectionTimeoutMS=600).admin.command("ping")
        mongo_ok = True
    except Exception:            # noqa: BLE001
        pass
    return {
        "mongodb": {"ok": mongo_ok, "detail": "mongod reachable on localhost" if mongo_ok else "mongod not running"},
        "pig": {"ok": shutil.which("pig") is not None, "detail": shutil.which("pig") or "pig not on PATH"},
        "hive": {"ok": shutil.which("hive") is not None, "detail": shutil.which("hive") or "hive not on PATH"},
        "mapreduce": {"ok": shutil.which("hadoop") is not None,
                      "detail": shutil.which("hadoop") or "hadoop not on PATH"},
    }


def pg_ok():
    try:
        with psycopg.connect(PG_DSN, connect_timeout=2) as c:
            c.execute("SELECT 1")
        return True
    except Exception:            # noqa: BLE001
        return False


# --------------------------------------------------------------------------- live job (one at a time)
class Job:
    def __init__(self, pipeline, batch_size, dataset):
        self.pipeline, self.batch_size, self.dataset = pipeline, batch_size, dataset
        self.lines, self.engine_lines = [], []
        self.state = "running"          # running | success | failed | cancelled
        self.phase = "starting"         # starting | batching | engine | loading | done
        self.run_id, self.returncode = None, None
        self.started = time.time()
        self.finished = None
        self._engine_pos = 0
        self.lock = threading.Lock()
        cmd = [sys.executable, "-u", os.path.join(ROOT, "controller", "run.py"),
               "--pipeline", pipeline, "--batch-size", str(batch_size),
               "--input", *DATASETS[dataset]["files"]]
        self.cmd = cmd
        self.proc = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                     text=True, errors="replace", bufsize=1, start_new_session=True)
        threading.Thread(target=self._pump, daemon=True).start()

    def _pump(self):
        for raw in self.proc.stdout:
            line = raw.rstrip("\n")
            with self.lock:
                self.lines.append(line)
                if line.startswith("Run ") and ": pipeline=" in line:
                    self.run_id = line.split()[1].rstrip(":")
                    self.phase = "batching"
                elif line.startswith("Batching:"):
                    self.phase = "engine"
                elif (line.startswith(f"[{self.pipeline}]") and ("full log" in line or "queries done" in line)):
                    self.phase = "loading"
                elif "completed successfully" in line:
                    self.phase = "done"
        rc = self.proc.wait()
        self._tail_engine_log()
        with self.lock:
            self.returncode = rc
            self.finished = time.time()
            if self.state != "cancelled":
                self.state = "success" if rc == 0 else "failed"

    def _tail_engine_log(self):
        """Pig/Hive/MapReduce write their INFO output to out/<run_id>/<pipeline>.log; stream that too."""
        if not self.run_id or self.pipeline == "mongodb":
            return
        path = os.path.join(ROOT, "out", self.run_id, f"{self.pipeline}.log")
        try:
            with open(path, errors="replace") as fh:
                fh.seek(self._engine_pos)
                chunk = fh.read()
                self._engine_pos = fh.tell()
        except OSError:
            return
        if chunk:
            new = chunk.splitlines()
            with self.lock:
                self.engine_lines.extend(new)
                if len(self.engine_lines) > 4000:
                    del self.engine_lines[:-4000]

    def cancel(self):
        if self.proc.poll() is None:
            with self.lock:
                self.state = "cancelled"
            try:
                os.killpg(self.proc.pid, signal.SIGTERM)   # kills the controller and the engine's JVM
            except ProcessLookupError:
                pass
            if self.run_id:
                shutil.rmtree(os.path.join(ROOT, "work", self.run_id), ignore_errors=True)

    def snapshot(self, since=0, engine_since=0):
        self._tail_engine_log()
        with self.lock:
            # engine_lines is trimmed to the last 4000 lines; never send an index past it
            eng_since = min(engine_since, len(self.engine_lines))
            return {
                "pipeline": self.pipeline, "batch_size": self.batch_size, "dataset": self.dataset,
                "command": " ".join(os.path.relpath(c, ROOT) if c.startswith(ROOT) else c
                                    for c in self.cmd[2:]).replace(sys.executable, "python"),
                "state": self.state, "phase": self.phase, "run_id": self.run_id,
                "returncode": self.returncode,
                "elapsed": (self.finished or time.time()) - self.started,
                "lines": self.lines[since:], "next": len(self.lines),
                "engine_lines": self.engine_lines[eng_since:], "engine_next": len(self.engine_lines),
            }


JOB = None
JOB_LOCK = threading.Lock()


# --------------------------------------------------------------------------- queries
def rows_as_dicts(cur):
    cols = [d.name for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def api_runs(cur):
    cur.execute("""SELECT run_id, pipeline, status, input_files, batch_size, num_batches, avg_batch_size,
                          total_records, valid_records, malformed_records, runtime_sec, started_at, executed_at
                   FROM runs ORDER BY started_at DESC""")
    return rows_as_dicts(cur)


def api_run(cur, run_id):
    cur.execute("""SELECT run_id, pipeline, status, input_files, batch_size, num_batches, avg_batch_size,
                          total_records, valid_records, malformed_records, runtime_sec, started_at, executed_at
                   FROM runs WHERE run_id = %s""", (run_id,))
    meta = rows_as_dicts(cur)
    if not meta:
        return None
    out = {"run": meta[0]}
    cur.execute("SELECT batch_id, record_count, malformed_count FROM batches WHERE run_id=%s ORDER BY batch_id",
                (run_id,))
    out["batches"] = rows_as_dicts(cur)
    for name, tbl, cols, order in report.QUERIES:
        cur.execute(f"SELECT {', '.join(cols)} FROM {tbl} WHERE run_id = %s ORDER BY {order}", (run_id,))
        out[tbl] = rows_as_dicts(cur)
    out["queries"] = [{"name": n, "table": t, "columns": c} for n, t, c, _ in report.QUERIES]
    return out


def api_compare(cur, batch_size, dataset):
    files = ",".join(os.path.basename(f) for f in DATASETS[dataset]["files"])
    runs, checks = report.compare_data(cur, batch_size, files)
    cols = ["run_id", "pipeline", "batch_size", "num_batches", "avg_batch_size", "total_records",
            "malformed_records", "runtime_sec"]
    cur.execute("SELECT DISTINCT batch_size FROM runs WHERE status='success' AND input_files=%s ORDER BY 1",
                (files,))
    sizes = [r[0] for r in cur.fetchall()]
    return {"input_files": files, "batch_sizes": sizes, "runs": [dict(zip(cols, r)) for r in runs],
            "checks": [dict(zip(["compared_run", "query", "differing_rows", "result"], c)) for c in checks]}


RESULT_TABLES = ["runs", "batches", "q1_daily_traffic", "q2_top_resources", "q3_hourly_errors"]
# Fixed, read-only SQL for the "PostgreSQL" page. The browser can only choose the run_id, which is passed as a
# bound parameter; it never sends SQL. Each entry: (key, title, what it shows, SQL, rows to show or None = all).
DB_PANELS = [
    ("runs", "runs: one row per execution",
     "Run metadata: selected pipeline, batch size, number of batches, average batch size, records, malformed "
     "records, runtime (read input to COMMIT), start time and time of execution.",
     "SELECT * FROM runs WHERE run_id = %s", None),
    ("batches", "batches: one row per batch",
     "Batch IDs start at 1 and increase by one; the last batch may be smaller and still counts.",
     "SELECT * FROM batches WHERE run_id = %s ORDER BY batch_id", None),
    ("q1", "q1_daily_traffic: Query 1 results",
     "Every result row carries pipeline, run_id, batch_id and executed_at, followed by the query's own columns.",
     "SELECT * FROM q1_daily_traffic WHERE run_id = %s ORDER BY log_date, status_code", 10),
    ("q2", "q2_top_resources: Query 2 results",
     "The top 20 resource paths, ranked by request count.",
     "SELECT * FROM q2_top_resources WHERE run_id = %s ORDER BY rank_no", None),
    ("q3", "q3_hourly_errors: Query 3 results",
     "One row per log date and hour.",
     "SELECT * FROM q3_hourly_errors WHERE run_id = %s ORDER BY log_date, log_hour", 10),
    ("counts", "Rows stored for this run",
     "From the view v_run_summary: one line per query with the number of result rows stored.",
     "SELECT query_name, row_count, pipeline, batch_size, num_batches, avg_batch_size, runtime_sec "
     "FROM v_run_summary WHERE run_id = %s ORDER BY query_name", None),
]


def api_db(cur, run_id):
    """What is physically stored in PostgreSQL for one run (default: the latest successful run)."""
    cur.execute("""SELECT run_id, pipeline, status, input_files, batch_size, started_at FROM runs
                   ORDER BY started_at DESC LIMIT 60""")
    runs = rows_as_dicts(cur)
    if not run_id:
        run_id = next((r["run_id"] for r in runs if r["status"] == "success"), runs[0]["run_id"] if runs else None)
    cur.execute("""SELECT table_name, column_name, data_type FROM information_schema.columns
                   WHERE table_schema = 'public' AND table_name = ANY(%s)
                   ORDER BY array_position(%s, table_name::text), ordinal_position""",
                (RESULT_TABLES, RESULT_TABLES))
    schema = {}
    for t, c, typ in cur.fetchall():
        schema.setdefault(t, []).append({"column": c, "type": typ})
    shown = "'" + str(run_id).replace("'", "''") + "'"
    panels = []
    for key, title, what, sql, limit in DB_PANELS:
        cur.execute(f"SELECT count(*) FROM ({sql}) t", (run_id,))
        total = cur.fetchone()[0]
        cur.execute(sql + (f" LIMIT {limit}" if limit else ""), (run_id,))
        panels.append({"key": key, "title": title, "what": what, "total": total,
                       "sql": sql.replace("%s", shown) + (f" LIMIT {limit};" if limit else ";"),
                       "columns": [d.name for d in cur.description], "rows": rows_as_dicts(cur)})
    return {"run_id": run_id, "runs": runs, "schema": schema, "panels": panels,
            "required": ["pipeline", "run_id", "batch_id", "executed_at"]}


# The answer key: spec/reference.py's expected outputs (plain Python, written from the spec) per input.
sys.path.insert(0, os.path.join(ROOT, "spec"))
import compare as answer_key  # noqa: E402  (spec/compare.py)

EXPECTED = {"full": "spec/expected/full", "sample": "spec/expected/sample", "edge": "spec/expected/edge"}
# (answer-key file, stored rows in the expected column order, sort key columns, float columns, order matters)
AK_CHECKS = [
    ("q1", "SELECT log_date, status_code, request_count, total_bytes FROM q1_daily_traffic WHERE run_id = %s",
     (0, 1), (), False),
    ("q2", "SELECT resource_path, request_count, total_bytes, distinct_host_count FROM q2_top_resources "
           "WHERE run_id = %s ORDER BY rank_no", (), (), True),
    ("q3", "SELECT log_date, log_hour, error_request_count, total_request_count, error_rate, distinct_error_hosts "
           "FROM q3_hourly_errors WHERE run_id = %s", (0, 1), (4,), False),
    ("batch_stats", "SELECT batch_id, record_count, malformed_count FROM batches WHERE run_id = %s",
     (0,), (), False),
]


def _as_text(v):
    if isinstance(v, (date, datetime)):
        return v.isoformat()
    return repr(v) if isinstance(v, float) else str(v)


def answer_key_check(cur, ref, run_id, check_batches):
    """spec/compare.py's checks (same tolerance and ordering rules), applied to the rows stored in PostgreSQL."""
    out = []
    for name, sql, key_cols, float_cols, ordered in AK_CHECKS:
        if name == "batch_stats" and not check_batches:
            continue
        r = answer_key.load_rows(ref, name)
        cur.execute(sql, (run_id,))
        g = [[_as_text(v) for v in row] for row in cur.fetchall()]
        if not ordered:
            num = lambda s: (0, int(s)) if s.lstrip("-").isdigit() else (1, s)   # noqa: E731
            r = sorted(r, key=lambda row: tuple(num(row[i]) for i in key_cols))
            g = sorted(g, key=lambda row: tuple(num(row[i]) for i in key_cols))
        bad = sum(1 for a, b in zip(r, g) if not answer_key.same(a, b, float_cols))
        out.append({"output": name, "ok": len(r) == len(g) and bad == 0, "ref_rows": len(r), "got_rows": len(g),
                    "differing": bad + abs(len(r) - len(g))})
    return out


def api_answerkey(cur, batch_size, dataset):
    """Compare the latest successful run of each pipeline with the answer key (spec/reference.py's output)."""
    ref = os.path.join(ROOT, EXPECTED[dataset])
    with open(os.path.join(ref, "stats.json")) as fh:
        ref_bs = json.load(fh)["batch_size"]
    files = ",".join(os.path.basename(f) for f in DATASETS[dataset]["files"])
    cur.execute("""SELECT DISTINCT ON (pipeline) run_id, pipeline, batch_size FROM runs
                   WHERE status = 'success' AND input_files = %s AND pipeline <> 'reference'
                     AND (%s::int IS NULL OR batch_size = %s::int)
                   ORDER BY pipeline, started_at DESC""", (files, batch_size, batch_size))
    results = []
    for run_id, pipeline, bs in cur.fetchall():
        # batch_stats depends on the batch size, and the answer key was written at one batch size
        results.append({"run_id": run_id, "pipeline": pipeline, "batch_size": bs,
                        "checks": answer_key_check(cur, ref, run_id, bs == ref_bs)})
    return {"reference": EXPECTED[dataset], "reference_batch_size": ref_bs, "results": results}


def api_runtimes(cur):
    cols = ["batch_size", "pipeline", "n", "mean", "min", "max", "num_batches", "avg_batch_size"]
    data = [dict(zip(cols, r)) for r in report.runtimes_data(cur)]
    cur.execute("""SELECT run_id, pipeline, batch_size, runtime_sec, started_at FROM runs
                   WHERE status='success' AND input_files=%s AND runtime_sec IS NOT NULL ORDER BY started_at""",
                (report.FULL_INPUT,))
    return {"input_files": report.FULL_INPUT, "groups": data, "runs": rows_as_dicts(cur)}


# --------------------------------------------------------------------------- architecture page
# Read-only explainers for the "How it works" page. Nothing here is on the ETL path: the engines do all real
# parsing. The malformed-line finder only *explains* which rule a line breaks, using the shared spec's regexes
# (spec/reference.py, the answer-key implementation).
sys.path.insert(0, os.path.join(ROOT, "spec"))
import reference  # noqa: E402

SOURCES = {   # the only files the source viewer can show (no paths from the browser)
    "mongodb": "mongo/pipeline.py", "pig": "pig/etl.pig", "hive": "hive/etl.hql", "hive_run": "hive/run_hive.sh",
    "mapreduce": "mapreduce/src/nasa/NasaLogETL.java", "controller": "controller/run.py",
    "loader": "report/loader.py", "schema": "sql/schema.sql", "rules": "spec/parsing_rules.md",
}
_malformed = {"state": "pending", "lines": []}


def why_malformed(line):
    """Which R5 rule a raw line breaks (None if it is valid)."""
    m = reference.LINE_RE.match(line)
    if not m:
        if '"' in line and line.count('"') < 2:
            return "R1", "line regex fails: the request has no closing quote (truncated line)"
        if not re.search(r" \d{3} \S+$", line):
            return "R1", "line regex fails: no 'status bytes' at the end of the line (truncated line)"
        return "R1", "line regex fails"
    host, ts, request, status, nbytes = m.groups()
    t = reference.TS_RE.match(ts)
    if not t or t.group(2) not in reference.MONTHS:
        return "R2", "timestamp is not dd/Mon/yyyy:hh:mm:ss zone"
    if not reference.REQ_RE.match(request):
        junk = any(not (c.isprintable() and ord(c) < 128) for c in request)
        return "R3", ("request is binary junk, not 'METHOD path [protocol]'" if junk else
                      f"request has only one token (\"{request}\"), no method + path")
    if not (nbytes == "-" or nbytes.isdigit()):
        return "R4", f"bytes is neither '-' nor digits: {nbytes!r}"
    return None


def show_bytes(raw):
    """A raw line as printable text: control and non-UTF-8 bytes become \\xNN."""
    txt = raw.decode("utf-8", errors="backslashreplace")
    return "".join(c if c.isprintable() or c == " " else f"\\x{ord(c):02x}" for c in txt)


def scan_malformed():
    """Find every malformed line of the full data once (about 10-20 s in the background at startup)."""
    found, n = [], 0
    try:
        for f in DATASETS["full"]["files"]:
            with open(f, "rb") as fh:
                for i, raw in enumerate(fh, 1):
                    n += 1
                    no_newline = not raw.endswith(b"\n")
                    raw = raw.rstrip(b"\n")
                    line = raw.decode("utf-8", errors="replace")
                    if reference.parse(line) is None:
                        rule, why = why_malformed(line) or ("?", "")
                        found.append({"file": os.path.basename(f), "file_line": i, "global_line": n,
                                      "text": show_bytes(raw)[:400], "rule": rule, "why": why,
                                      "no_newline": no_newline})
        _malformed.update(state="ready", lines=found, total=n)
    except OSError as e:
        _malformed.update(state="error", error=str(e))


def api_malformed(cur, batch_size):
    """The malformed lines plus, from PostgreSQL, the batches each engine counted them in."""
    cur.execute("""SELECT DISTINCT ON (pipeline) run_id, pipeline, batch_size, malformed_records, total_records
                   FROM runs WHERE status='success' AND input_files=%s AND batch_size=%s
                   ORDER BY pipeline, started_at DESC""", (report.FULL_INPUT, batch_size))
    runs = rows_as_dicts(cur)
    for r in runs:
        cur.execute("""SELECT batch_id, record_count, malformed_count FROM batches
                       WHERE run_id=%s AND malformed_count > 0 ORDER BY batch_id""", (r["run_id"],))
        r["batches"] = rows_as_dicts(cur)
    cur.execute("""SELECT DISTINCT batch_size FROM runs WHERE status='success' AND input_files=%s
                   ORDER BY batch_size""", (report.FULL_INPUT,))
    sizes = [x[0] for x in cur.fetchall()]
    return dict(_malformed, runs=runs, batch_size=batch_size, batch_sizes=sizes)


def api_raw():
    """What the controller copies: the real first lines and the Jul95/Aug95 boundary, byte for byte."""
    jul, aug = DATASETS["full"]["files"]
    out = {"files": []}
    for f in (jul, aug):
        size = os.path.getsize(f)
        with open(f, "rb") as fh:
            head = [show_bytes(fh.readline().rstrip(b"\n")) for _ in range(3)]
            fh.seek(max(0, size - 400))
            tail = fh.read()
        last = tail.rsplit(b"\n", 1)[-1] if not tail.endswith(b"\n") else tail.rstrip(b"\n").rsplit(b"\n", 1)[-1]
        out["files"].append({"name": os.path.basename(f), "bytes": size, "head": head,
                             "last": show_bytes(last), "ends_with_newline": tail.endswith(b"\n")})
    return out


def api_source(key):
    rel = SOURCES.get(key)
    if not rel:
        return None
    with open(os.path.join(ROOT, rel), encoding="utf-8", errors="replace") as fh:
        return {"key": key, "path": rel, "text": fh.read()}


# --------------------------------------------------------------------------- HTTP
def to_json(o):
    if isinstance(o, Decimal):
        return float(o)
    if isinstance(o, (datetime, date)):
        return o.isoformat(sep=" ") if isinstance(o, datetime) else o.isoformat()
    raise TypeError(type(o))


MIME = {".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8",
        ".css": "text/css; charset=utf-8", ".svg": "image/svg+xml"}


class Handler(BaseHTTPRequestHandler):
    server_version = "NasaETL-UI/1.0"

    def log_message(self, fmt, *args):       # keep the terminal quiet (polling is every 700 ms)
        if not self.path.startswith("/api/job"):
            sys.stderr.write("%s %s\n" % (self.log_date_time_string(), fmt % args))

    def send_json(self, obj, code=200):
        body = json.dumps(obj, default=to_json).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        path = url.path
        try:
            if path == "/api/status":
                with JOB_LOCK:
                    busy = JOB is not None and JOB.state == "running"
                return self.send_json({
                    "engines": engine_status(), "postgres": pg_ok(), "busy": busy,
                    "pipelines": PIPELINES,
                    "datasets": {k: {"label": v["label"], "records": dataset_lines(k),
                                     "files": [os.path.basename(f) for f in v["files"]]}
                                 for k, v in DATASETS.items()},
                })
            if path == "/api/job":
                with JOB_LOCK:
                    job = JOB
                if job is None:
                    return self.send_json({"state": "idle"})
                return self.send_json(job.snapshot(int(q.get("since", 0)), int(q.get("engine_since", 0))))
            if path == "/api/arch/raw":
                return self.send_json(api_raw())
            if path == "/api/arch/source":
                src = api_source(q.get("key", ""))
                return self.send_json(src) if src else self.send_json({"error": "unknown source"}, 404)
            if path.startswith("/api/"):
                with psycopg.connect(PG_DSN) as conn, conn.cursor() as cur:
                    if path == "/api/arch/malformed":
                        return self.send_json(api_malformed(cur, int(q.get("batch_size") or 100000)))
                    if path == "/api/runs":
                        return self.send_json(api_runs(cur))
                    if path.startswith("/api/runs/"):
                        data = api_run(cur, path[len("/api/runs/"):])
                        return self.send_json(data) if data else self.send_json({"error": "run not found"}, 404)
                    if path == "/api/compare":
                        bs = int(q["batch_size"]) if q.get("batch_size") else None
                        ds = q.get("dataset", "full")
                        if ds not in DATASETS:
                            return self.send_json({"error": "unknown dataset"}, 400)
                        return self.send_json(api_compare(cur, bs, ds))
                    if path == "/api/runtimes":
                        return self.send_json(api_runtimes(cur))
                    if path == "/api/db":
                        return self.send_json(api_db(cur, q.get("run_id")))
                    if path == "/api/answerkey":
                        bs = int(q["batch_size"]) if q.get("batch_size") else None
                        ds = q.get("dataset", "full")
                        if ds not in DATASETS:
                            return self.send_json({"error": "unknown dataset"}, 400)
                        return self.send_json(api_answerkey(cur, bs, ds))
                return self.send_json({"error": "not found"}, 404)
            return self.serve_static(path)
        except psycopg.OperationalError as e:
            return self.send_json({"error": f"PostgreSQL unavailable: {e}"}, 503)
        except Exception as e:                # noqa: BLE001
            return self.send_json({"error": str(e)}, 500)

    def do_POST(self):
        global JOB
        path = urlparse(self.path).path
        length = int(self.headers.get("Content-Length") or 0)
        try:
            body = json.loads(self.rfile.read(length) or b"{}")
        except json.JSONDecodeError:
            return self.send_json({"error": "bad JSON"}, 400)
        if path == "/api/run":
            pipeline, dataset = body.get("pipeline"), body.get("dataset", "full")
            try:
                batch_size = int(body.get("batch_size"))
            except (TypeError, ValueError):
                return self.send_json({"error": "batch size must be a whole number"}, 400)
            if pipeline not in PIPELINES:
                return self.send_json({"error": "unknown pipeline"}, 400)
            if dataset not in DATASETS:
                return self.send_json({"error": "unknown dataset"}, 400)
            if batch_size <= 0:
                return self.send_json({"error": "batch size must be positive"}, 400)
            if not engine_status()[pipeline]["ok"]:
                return self.send_json({"error": f"{pipeline} engine is not available on this machine"}, 409)
            with JOB_LOCK:
                if JOB is not None and JOB.state == "running":
                    return self.send_json({"error": "a run is already in progress"}, 409)
                JOB = Job(pipeline, batch_size, dataset)
            return self.send_json({"ok": True})
        if path == "/api/job/cancel":
            with JOB_LOCK:
                if JOB is not None:
                    JOB.cancel()
            return self.send_json({"ok": True})
        return self.send_json({"error": "not found"}, 404)

    def serve_static(self, path):
        rel = "index.html" if path in ("/", "") else path.lstrip("/")
        full = os.path.realpath(os.path.join(STATIC, rel))
        if not full.startswith(os.path.realpath(STATIC) + os.sep) or not os.path.isfile(full):
            full = os.path.join(STATIC, "index.html")   # client-side routes
        with open(full, "rb") as fh:
            body = fh.read()
        self.send_response(200)
        self.send_header("Content-Type", MIME.get(os.path.splitext(full)[1], "application/octet-stream"))
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def main():
    ap = argparse.ArgumentParser(description="Web front end for the multi-pipeline ETL tool")
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", 8839)))
    args = ap.parse_args()
    srv = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    srv.daemon_threads = True
    threading.Thread(target=count_datasets, daemon=True).start()
    threading.Thread(target=scan_malformed, daemon=True).start()
    print(f"NASA log ETL UI on http://127.0.0.1:{args.port}   (Ctrl-C to stop)")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        if JOB is not None:
            JOB.cancel()


if __name__ == "__main__":
    main()
