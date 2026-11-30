#!/usr/bin/env python3
"""Reference implementation of the shared ETL spec (spec/parsing_rules.md).

NOT one of the four graded pipelines. It exists only to produce the
"golden" expected output that MongoDB / Pig / Hive / MapReduce results are
checked against with spec/compare.py.

Usage:
    python3 -I spec/reference.py --batch-size 100000 --out out/reference_sample data/sample.log
    python3 -I spec/reference.py --batch-size 100000 --out out/reference_full \
        data/NASA_access_log_Jul95 data/NASA_access_log_Aug95
"""
import argparse
import json
import os
import re
import time
from collections import defaultdict

# --- Rules R1-R3 from spec/parsing_rules.md (re.ASCII == Java / PCRE behaviour) ---
LINE_RE = re.compile(r'^(\S+) \S+ \S+ \[([^\]]+)\] "(.*)" (\d{3}) (\S+)$', re.ASCII)
REQ_RE = re.compile(r'^\s*(\S+)\s+(\S+)(?:\s+(\S+))?.*$', re.ASCII)
TS_RE = re.compile(r'^(\d{2})/([A-Za-z]{3})/(\d{4}):(\d{2}):(\d{2}):(\d{2}) ([+-]\d{4})$', re.ASCII)
MONTHS = {m: i + 1 for i, m in enumerate(
    ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"])}


def parse(line):
    """Return a dict of structured fields, or None if the record is malformed."""
    m = LINE_RE.match(line)
    if not m:
        return None
    host, ts, request, status, nbytes = m.groups()
    t = TS_RE.match(ts)
    if not t or t.group(2) not in MONTHS:
        return None
    r = REQ_RE.match(request)
    if not r:
        return None
    if nbytes == "-":
        nbytes = 0
    elif nbytes.isdigit():
        nbytes = int(nbytes)
    else:
        return None
    day, mon, year, hour = t.group(1), t.group(2), t.group(3), t.group(4)
    return {
        "host": host,
        "timestamp": ts,
        "log_date": f"{year}-{MONTHS[mon]:02d}-{day}",
        "log_hour": int(hour),
        "http_method": r.group(1),
        "resource_path": r.group(2),
        "protocol_version": r.group(3),  # None when absent
        "status_code": int(status),
        "bytes_transferred": nbytes,
    }


def read_records(paths):
    """Yield raw lines from the input files in order (rule R0)."""
    for p in paths:
        with open(p, encoding="utf-8", errors="replace", newline="") as fh:
            for raw in fh:
                yield raw.rstrip("\r\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("inputs", nargs="+")
    ap.add_argument("--batch-size", type=int, required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    start = time.time()
    q1 = defaultdict(lambda: [0, 0])                 # (date, status) -> [count, bytes]
    q2 = defaultdict(lambda: [0, 0, set()])          # path -> [count, bytes, hosts]
    q3 = defaultdict(lambda: [0, 0, set()])          # (date, hour) -> [errors, total, err_hosts]
    batches = []                                     # [batch_id, records, malformed]
    total = malformed = 0

    for i, line in enumerate(read_records(args.inputs)):
        if i % args.batch_size == 0:
            batches.append([len(batches) + 1, 0, 0])
        batches[-1][1] += 1
        total += 1
        rec = parse(line)
        if rec is None:
            malformed += 1
            batches[-1][2] += 1
            continue
        a = q1[(rec["log_date"], rec["status_code"])]
        a[0] += 1
        a[1] += rec["bytes_transferred"]
        b = q2[rec["resource_path"]]
        b[0] += 1
        b[1] += rec["bytes_transferred"]
        b[2].add(rec["host"])
        c = q3[(rec["log_date"], rec["log_hour"])]
        c[1] += 1
        if 400 <= rec["status_code"] <= 599:
            c[0] += 1
            c[2].add(rec["host"])

    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "q1.tsv"), "w") as f:
        for (d, s), (n, by) in sorted(q1.items()):
            f.write(f"{d}\t{s}\t{n}\t{by}\n")
    top = sorted(q2.items(), key=lambda kv: (-kv[1][0], kv[0]))[:20]
    with open(os.path.join(args.out, "q2.tsv"), "w") as f:
        for path, (n, by, hosts) in top:
            f.write(f"{path}\t{n}\t{by}\t{len(hosts)}\n")
    with open(os.path.join(args.out, "q3.tsv"), "w") as f:
        for (d, h), (err, tot, hosts) in sorted(q3.items()):
            f.write(f"{d}\t{h}\t{err}\t{tot}\t{err / tot!r}\t{len(hosts)}\n")

    with open(os.path.join(args.out, "batch_stats.tsv"), "w") as f:
        for b, n, m in batches:
            f.write(f"{b}\t{n}\t{m}\n")

    stats = {
        "pipeline": "reference",
        "input_files": [os.path.basename(p) for p in args.inputs],
        "batch_size": args.batch_size,
        "total_records": total,
        "valid_records": total - malformed,
        "malformed_records": malformed,
        "num_batches": len(batches),
        "avg_batch_size": total / len(batches) if batches else 0,
        "batches": [{"batch_id": b, "record_count": n, "malformed_count": m} for b, n, m in batches],
        "runtime_sec": round(time.time() - start, 3),
    }
    with open(os.path.join(args.out, "stats.json"), "w") as f:
        json.dump(stats, f, indent=2)
    print(json.dumps({k: v for k, v in stats.items() if k != "batches"}, indent=2))


if __name__ == "__main__":
    main()
