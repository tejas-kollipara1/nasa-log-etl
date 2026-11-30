"""Load one pipeline run's output (out/<run_id>/) into PostgreSQL in a single transaction.

Used by controller/run.py. The output format is defined in spec/output_contract.md, section 3.
"""
import glob
import os
from datetime import datetime

import psycopg

PG_DSN = os.environ.get("PG_DSN", "dbname=nasa_logs")


def read_rows(out_dir, name):
    """Rows of q1/q2/q3/batch_stats; accepts name.tsv or a name/ directory of part-* files."""
    single = os.path.join(out_dir, name + ".tsv")
    if os.path.isfile(single):
        files = [single]
    else:
        files = sorted(f for f in glob.glob(os.path.join(out_dir, name, "*"))
                       if os.path.basename(f).startswith("part-"))
    if not files:
        raise FileNotFoundError(f"pipeline produced no '{name}' output in {out_dir}")
    rows = []
    for f in files:
        with open(f, encoding="utf-8", errors="replace") as fh:
            rows += [line.rstrip("\n").split("\t") for line in fh if line.strip()]
    return rows


def load_run(run_id, pipeline, out_dir, input_files, batch_size, started_at):
    """Insert run metadata, batches and results. Returns run stats. Commits on success."""
    batches = sorted((int(b), int(n), int(m)) for b, n, m in read_rows(out_dir, "batch_stats"))
    q1 = read_rows(out_dir, "q1")
    q2 = read_rows(out_dir, "q2")
    q3 = read_rows(out_dir, "q3")
    # rank by spec order (count desc, path asc), whatever order the part files came in
    q2.sort(key=lambda r: (-int(r[1]), r[0]))

    total = sum(n for _, n, _ in batches)
    malformed = sum(m for _, _, m in batches)
    num_batches = len(batches)
    last_batch = batches[-1][0] if batches else 0
    executed_at = datetime.now()
    stats = {
        "total_records": total,
        "valid_records": total - malformed,
        "malformed_records": malformed,
        "num_batches": num_batches,
        "avg_batch_size": round(total / num_batches, 2) if num_batches else 0,
        "last_batch_id": last_batch,
        "executed_at": executed_at,
        "batch_record_counts": [n for _, n, _ in batches],
    }
    tag = (pipeline, run_id, last_batch, executed_at)

    with psycopg.connect(PG_DSN) as conn:          # one transaction, commit on exit
        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO runs (run_id, pipeline, input_files, batch_size, total_records,
                       valid_records, malformed_records, num_batches, avg_batch_size,
                       started_at, executed_at, status)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'running')""",
                (run_id, pipeline, ",".join(os.path.basename(f) for f in input_files), batch_size,
                 total, total - malformed, malformed, num_batches, stats["avg_batch_size"],
                 started_at, executed_at))
            cur.executemany(
                "INSERT INTO batches (run_id, batch_id, record_count, malformed_count) VALUES (%s,%s,%s,%s)",
                [(run_id, b, n, m) for b, n, m in batches])
            cur.executemany(
                """INSERT INTO q1_daily_traffic (pipeline, run_id, batch_id, executed_at,
                       log_date, status_code, request_count, total_bytes)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                [tag + (d, int(s), int(n), int(b)) for d, s, n, b in q1])
            cur.executemany(
                """INSERT INTO q2_top_resources (pipeline, run_id, batch_id, executed_at, rank_no,
                       resource_path, request_count, total_bytes, distinct_host_count)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                [tag + (i + 1, p, int(n), int(b), int(h)) for i, (p, n, b, h) in enumerate(q2)])
            cur.executemany(
                """INSERT INTO q3_hourly_errors (pipeline, run_id, batch_id, executed_at, log_date,
                       log_hour, error_request_count, total_request_count, error_rate,
                       distinct_error_hosts)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                [tag + (d, int(h), int(e), int(t), float(r), int(dh)) for d, h, e, t, r, dh in q3])
            cur.execute("UPDATE runs SET status = 'success' WHERE run_id = %s", (run_id,))
    return stats


def set_runtime(run_id, runtime_sec):
    with psycopg.connect(PG_DSN) as conn:
        conn.execute("UPDATE runs SET runtime_sec = %s WHERE run_id = %s", (round(runtime_sec, 3), run_id))


def record_failure(run_id, pipeline, input_files, batch_size, started_at, runtime_sec):
    """Keep a 'failed' row so failed attempts are visible in the report."""
    with psycopg.connect(PG_DSN) as conn:
        conn.execute(
            """INSERT INTO runs (run_id, pipeline, input_files, batch_size, total_records, valid_records,
                   malformed_records, num_batches, avg_batch_size, runtime_sec, started_at, status)
               VALUES (%s,%s,%s,%s,0,0,0,0,0,%s,%s,'failed')
               ON CONFLICT (run_id) DO UPDATE SET status = 'failed'""",
            (run_id, pipeline, ",".join(os.path.basename(f) for f in input_files), batch_size,
             round(runtime_sec, 3), started_at))
