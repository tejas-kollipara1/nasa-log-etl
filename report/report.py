#!/usr/bin/env python3
"""Reporting module: reads results + run metadata from PostgreSQL and prints them.

    python report/report.py --latest                 # latest successful run
    python report/report.py --run-id mongodb_20261117_143005
    python report/report.py --latest --pipeline pig
    python report/report.py --list                   # all runs
    python report/report.py --compare                # latest full-data run of each pipeline + equivalence check
    python report/report.py --compare --batch-size 100000
    python report/report.py --runtimes               # runtime experiments: pipeline x batch size
    python report/report.py --latest --all           # print every row (default: first 25 of Q1/Q3)
"""
import argparse
import os
import sys
from decimal import Decimal

import psycopg

PG_DSN = os.environ.get("PG_DSN", "dbname=nasa_logs")
PIPELINES = ["mongodb", "pig", "hive", "mapreduce"]
FULL_INPUT = "NASA_access_log_Jul95,NASA_access_log_Aug95"

QUERIES = [
    ("Q1 Daily Traffic Summary", "q1_daily_traffic",
     ["log_date", "status_code", "request_count", "total_bytes"], "log_date, status_code"),
    ("Q2 Top Requested Resources", "q2_top_resources",
     ["rank_no", "resource_path", "request_count", "total_bytes", "distinct_host_count"], "rank_no"),
    ("Q3 Hourly Error Analysis", "q3_hourly_errors",
     ["log_date", "log_hour", "error_request_count", "total_request_count", "error_rate",
      "distinct_error_hosts"], "log_date, log_hour"),
]


def fmt(v, col=""):
    if v is None:
        return "-"
    if col == "error_rate":
        return f"{v:.4f}"
    if isinstance(v, int) and not col.endswith(("hour", "code", "rank_no", "batch_id")):
        return f"{v:,}"
    return str(v)


def table(headers, rows):
    cells = [[fmt(v, h) for v, h in zip(r, headers)] for r in rows]
    widths = [max([len(h)] + [len(c[i]) for c in cells]) for i, h in enumerate(headers)]
    num = [all(isinstance(r[i], (int, float, Decimal)) for r in rows if r[i] is not None)
           for i in range(len(headers))]
    line = "+" + "+".join("-" * (w + 2) for w in widths) + "+"
    out = [line, "| " + " | ".join(h.ljust(w) for h, w in zip(headers, widths)) + " |", line]
    for c in cells:
        out.append("| " + " | ".join(v.rjust(w) if n else v.ljust(w)
                                     for v, w, n in zip(c, widths, num)) + " |")
    out.append(line)
    return "\n".join(out)


def show_run(cur, run_id, show_all, limit):
    cur.execute("""SELECT run_id, pipeline, status, input_files, batch_size, num_batches, avg_batch_size,
                          total_records, valid_records, malformed_records, runtime_sec, started_at, executed_at
                   FROM runs WHERE run_id = %s""", (run_id,))
    r = cur.fetchone()
    if not r:
        sys.exit(f"run {run_id} not found")
    (rid, pipe, status, files, bsize, nb, avg, total, valid, bad, rt, started, executed) = r
    cur.execute("SELECT batch_id, record_count, malformed_count FROM batches WHERE run_id=%s ORDER BY batch_id",
                (rid,))
    batches = cur.fetchall()

    print("=" * 78)
    print(f" ETL RUN REPORT  -  {rid}")
    print("=" * 78)
    meta = [
        ("Pipeline", pipe), ("Status", status), ("Input files", files),
        ("Runtime (read -> DB commit)", f"{rt} s" if rt is not None else "-"),
        ("Batch size", f"{bsize:,} records"),
        ("Batches", f"{nb} (batch IDs {batches[0][0]}..{batches[-1][0]})" if batches else nb),
        ("Average batch size", f"{avg:,} records"),
        ("Records processed", f"{total:,}"), ("Valid records", f"{valid:,}"),
        ("Malformed records", f"{bad:,}"),
        ("Started at", started), ("Executed at (results written)", executed),
    ]
    for k, v in meta:
        print(f"  {k:<30}: {v}")

    if batches:
        print("\n  Batch details")
        rows = batches if show_all or len(batches) <= 12 else batches[:5] + [("...", None, None)] + batches[-5:]
        print(table(["batch_id", "record_count", "malformed_count"], rows))

    for name, tbl, cols, order in QUERIES:
        cur.execute(f"SELECT COUNT(*) FROM {tbl} WHERE run_id = %s", (rid,))
        n = cur.fetchone()[0]
        lim = "" if show_all else f" LIMIT {int(limit)}"
        cur.execute(f"SELECT {', '.join(cols)} FROM {tbl} WHERE run_id = %s ORDER BY {order}{lim}", (rid,))
        rows = cur.fetchall()
        print(f"\n{name}   [pipeline={pipe}, run={rid}, batch_id=1..{batches[-1][0] if batches else '-'}, "
              f"runtime={rt}s]")
        print(table(cols, rows))
        if len(rows) < n:
            print(f"  ... showing {len(rows)} of {n} rows (use --all for everything)")
        else:
            print(f"  {n} rows")


def list_runs(cur):
    cur.execute("""SELECT run_id, pipeline, status, batch_size, num_batches, avg_batch_size, total_records,
                          malformed_records, runtime_sec, executed_at
                   FROM runs ORDER BY started_at DESC""")
    print(table(["run_id", "pipeline", "status", "batch_size", "num_batches", "avg_batch_size",
                 "total_records", "malformed", "runtime_sec", "executed_at"], cur.fetchall()))


def compare_data(cur, batch_size=None, input_files=FULL_INPUT):
    """Latest successful run per pipeline on one input, and the SQL equivalence check of their results.

    Returns (runs, checks): runs = rows of (run_id, pipeline, batch_size, num_batches, avg_batch_size,
    total_records, malformed_records, runtime_sec) in PIPELINES order; checks = rows of
    (compared_run, query, differing_rows, "IDENTICAL"/"DIFFERENT"), each against runs[0].
    """
    sql = """SELECT DISTINCT ON (pipeline) run_id, pipeline, batch_size, num_batches, avg_batch_size,
                    total_records, malformed_records, runtime_sec
             FROM runs WHERE status = 'success' AND input_files = %s"""
    params = [input_files]
    if batch_size:
        sql += " AND batch_size = %s"
        params.append(batch_size)
    cur.execute(sql + " ORDER BY pipeline, started_at DESC", params)
    runs = sorted(cur.fetchall(), key=lambda r: PIPELINES.index(r[1]) if r[1] in PIPELINES else 99)
    if len(runs) < 2:
        return runs, []
    base = runs[0][0]
    queries = [
        ("Q1", "SELECT log_date, status_code, request_count, total_bytes FROM q1_daily_traffic WHERE run_id=%s"),
        ("Q2", "SELECT rank_no, resource_path, request_count, total_bytes, distinct_host_count "
               "FROM q2_top_resources WHERE run_id=%s"),
    ]
    # Q3: error_rate is a float, so compare it with a tolerance instead of exact equality
    q3_diff = """SELECT COUNT(*) FROM
                   (SELECT * FROM q3_hourly_errors WHERE run_id=%s) a
                   FULL OUTER JOIN (SELECT * FROM q3_hourly_errors WHERE run_id=%s) b
                   USING (log_date, log_hour)
                 WHERE a.run_id IS NULL OR b.run_id IS NULL
                    OR a.error_request_count <> b.error_request_count
                    OR a.total_request_count <> b.total_request_count
                    OR a.distinct_error_hosts <> b.distinct_error_hosts
                    OR ABS(a.error_rate - b.error_rate) > 1e-9"""
    checks = []
    for other in runs[1:]:
        for q, qsql in queries:
            cur.execute(f"SELECT COUNT(*) FROM (({qsql}) EXCEPT ({qsql})) a", (base, other[0]))
            d1 = cur.fetchone()[0]
            cur.execute(f"SELECT COUNT(*) FROM (({qsql}) EXCEPT ({qsql})) a", (other[0], base))
            d2 = cur.fetchone()[0]
            checks.append((other[0], q, d1 + d2, "IDENTICAL" if d1 + d2 == 0 else "DIFFERENT"))
        cur.execute(q3_diff, (base, other[0]))
        d = cur.fetchone()[0]
        checks.append((other[0], "Q3", d, "IDENTICAL" if d == 0 else "DIFFERENT"))
    return runs, checks


def compare(cur, batch_size=None, input_files=FULL_INPUT):
    """Print the latest successful run per pipeline on the same input + whether their results are identical."""
    runs, checks = compare_data(cur, batch_size, input_files)
    if not runs:
        sys.exit("no successful runs on this input yet")
    print(f"Latest successful run per pipeline  (input={input_files}"
          f"{', batch_size=' + str(batch_size) if batch_size else ''})")
    print(table(["run_id", "pipeline", "batch_size", "num_batches", "avg_batch_size", "total_records",
                 "malformed", "runtime_sec"], runs))
    if checks:
        print(f"\nResult equivalence vs {runs[0][0]} (rows that differ between the two runs)")
        print(table(["compared_run", "query", "differing_rows", "result"], checks))


def runtimes_data(cur, input_files=FULL_INPUT):
    """Successful runs grouped by (batch_size, pipeline): n, mean, min, max runtime, num_batches, avg_batch_size."""
    cur.execute("""SELECT batch_size, pipeline, COUNT(*), AVG(runtime_sec), MIN(runtime_sec), MAX(runtime_sec),
                          MAX(num_batches), MAX(avg_batch_size)
                   FROM runs WHERE status = 'success' AND input_files = %s AND runtime_sec IS NOT NULL
                   GROUP BY batch_size, pipeline ORDER BY batch_size, pipeline""", (input_files,))
    return cur.fetchall()


def runtimes(cur, input_files=FULL_INPUT):
    """Runtime experiments: mean (min-max, n) runtime per pipeline and batch size, successful runs only."""
    data = {(b, p): (n, avg, lo, hi, nb, ab) for b, p, n, avg, lo, hi, nb, ab in runtimes_data(cur, input_files)}
    if not data:
        sys.exit("no successful runs on this input yet")
    sizes = sorted({b for b, _ in data})
    print(f"Runtime in seconds, read input -> PostgreSQL COMMIT  (input={input_files})")
    print("cell = mean of n runs [min-max]\n")
    rows = []
    for b in sizes:
        nb, ab = next((v[4], v[5]) for (bb, _), v in data.items() if bb == b)
        row = [b, nb, ab]
        for p in PIPELINES:
            v = data.get((b, p))
            row.append("-" if not v else
                       f"{v[1]:.1f} [{v[2]:.0f}-{v[3]:.0f}] n={v[0]}" if v[0] > 1 else f"{v[1]:.1f}")
        rows.append(row)
    print(table(["batch_size", "num_batches", "avg_batch_size"] + PIPELINES, rows))


def main():
    ap = argparse.ArgumentParser(description="Report results of ETL runs stored in PostgreSQL")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--run-id")
    g.add_argument("--latest", action="store_true")
    g.add_argument("--list", action="store_true")
    g.add_argument("--compare", action="store_true")
    g.add_argument("--runtimes", action="store_true")
    ap.add_argument("--pipeline", help="with --latest: latest run of this pipeline")
    ap.add_argument("--batch-size", type=int, help="with --compare: only runs with this batch size")
    ap.add_argument("--input", default=FULL_INPUT, help="with --compare/--runtimes: input_files value")
    ap.add_argument("--all", action="store_true", help="print all rows")
    ap.add_argument("--limit", type=int, default=25, help="rows per query when not using --all")
    args = ap.parse_args()

    with psycopg.connect(PG_DSN) as conn, conn.cursor() as cur:
        if args.list:
            return list_runs(cur)
        if args.compare:
            return compare(cur, args.batch_size, args.input)
        if args.runtimes:
            return runtimes(cur, args.input)
        run_id = args.run_id
        if not run_id:
            sql = "SELECT run_id FROM runs WHERE status='success'"
            params = ()
            if args.pipeline:
                sql += " AND pipeline=%s"
                params = (args.pipeline,)
            cur.execute(sql + " ORDER BY started_at DESC LIMIT 1", params)
            row = cur.fetchone()
            if not row:
                sys.exit("no successful runs found")
            run_id = row[0]
        show_run(cur, run_id, args.all, args.limit)


if __name__ == "__main__":
    main()
