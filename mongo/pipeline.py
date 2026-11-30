#!/usr/bin/env python3
"""MongoDB pipeline: batched ETL + Q1-Q3, done entirely by MongoDB aggregation.

Python only (a) inserts each batch's raw lines unchanged into MongoDB and
(b) writes the aggregation results to TSV files. All parsing, cleaning,
malformed detection, grouping and aggregation run inside MongoDB.

    python mongo/pipeline.py --run-id ID --batches work/ID/batches --out out/ID

Flow per batch k (batch_000k.log):
    raw lines --insert_many--> raw_logs {batch_id, line}
    raw_logs  --aggregate($match batch k, $regexFind ..., $merge)--> parsed_logs
After all batches:
    parsed_logs --aggregate--> Q1, Q2, Q3, batch_stats  --> out/ID/*.tsv
"""
import argparse
import glob
import json
import os
import re
import sys
import time

from pymongo import ASCENDING, MongoClient

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.environ.get("MONGO_DB", "nasa_etl")

# Rules R1-R3 (spec/parsing_rules.md). MongoDB's PCRE uses ASCII \s and \S, the same as Java.
LINE_RE = r'^(\S+) \S+ \S+ \[([^\]]+)\] "(.*)" (\d{3}) (\S+)$'
TS_RE = r'^(\d{2})/([A-Za-z]{3})/(\d{4}):(\d{2}):(\d{2}):(\d{2}) ([+-]\d{4})$'
REQ_RE = r'^\s*(\S+)\s+(\S+)(?:\s+(\S+))?.*$'
MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

AGG_OPTS = {"allowDiskUse": True}


def cap(match_field, i):
    """i-th capture group of a $regexFind result (null if no match / group not matched)."""
    return {"$arrayElemAt": [f"${match_field}.captures", i]}


def is_null(expr):
    return {"$eq": [{"$ifNull": [expr, None]}, None]}


def parse_stages(batch_id):
    """Aggregation that parses one batch of raw lines and merges it into parsed_logs."""
    return [
        {"$match": {"batch_id": batch_id}},
        # R1: split the line into host, timestamp, request, status, bytes
        {"$set": {"_m": {"$regexFind": {"input": "$line", "regex": LINE_RE}}}},
        {"$set": {
            "host": cap("_m", 0),
            "timestamp": cap("_m", 1),
            "_req": cap("_m", 2),
            "_status": cap("_m", 3),
            "_bytes": cap("_m", 4),
        }},
        # R2 + R3: timestamp parts and request tokens
        {"$set": {
            "_t": {"$regexFind": {"input": "$timestamp", "regex": TS_RE}},
            "_r": {"$regexFind": {"input": "$_req", "regex": REQ_RE}},
        }},
        {"$set": {
            "_mon": {"$add": [{"$indexOfArray": [MONTHS, cap("_t", 1)]}, 1]},   # 0 if unknown month
            "_bytes_ok": {"$or": [
                {"$eq": ["$_bytes", "-"]},
                {"$regexMatch": {"input": {"$ifNull": ["$_bytes", ""]}, "regex": r"^\d+$"}},
            ]},
        }},
        # R5: malformed if any step failed
        {"$set": {"malformed": {"$or": [
            is_null("$_m"), is_null("$_t"), {"$lte": ["$_mon", 0]},
            is_null("$_r"), {"$not": ["$_bytes_ok"]},
        ]}}},
        {"$project": {
            "_id": 1,
            "batch_id": 1,
            "malformed": 1,
            "host": 1,
            "timestamp": 1,
            # R2: string extraction, no timezone conversion
            "log_date": {"$cond": ["$malformed", None, {"$concat": [
                cap("_t", 2), "-",
                {"$cond": [{"$lt": ["$_mon", 10]},
                           {"$concat": ["0", {"$toString": "$_mon"}]},
                           {"$toString": "$_mon"}]},
                "-", cap("_t", 0)]}]},
            "log_hour": {"$cond": ["$malformed", None, {"$toInt": cap("_t", 3)}]},
            "http_method": cap("_r", 0),
            "resource_path": cap("_r", 1),
            "protocol_version": cap("_r", 2),
            "status_code": {"$cond": ["$malformed", None, {"$toInt": "$_status"}]},
            # R4: '-' -> 0
            "bytes_transferred": {"$cond": ["$malformed", None, {"$cond": [
                {"$eq": ["$_bytes", "-"]}, {"$toLong": 0}, {"$toLong": "$_bytes"}]}]},
        }},
        {"$merge": {"into": "parsed_logs", "on": "_id",
                    "whenMatched": "replace", "whenNotMatched": "insert"}},
    ]


VALID = {"$match": {"malformed": False}}

Q1 = [
    VALID,
    {"$group": {"_id": {"d": "$log_date", "s": "$status_code"},
                "request_count": {"$sum": 1},
                "total_bytes": {"$sum": "$bytes_transferred"}}},
    {"$sort": {"_id.d": 1, "_id.s": 1}},
]

# Distinct hosts without $addToSet: group by (path, host) first, then count those groups.
Q2 = [
    VALID,
    {"$group": {"_id": {"p": "$resource_path", "h": "$host"},
                "n": {"$sum": 1}, "b": {"$sum": "$bytes_transferred"}}},
    {"$group": {"_id": "$_id.p",
                "request_count": {"$sum": "$n"},
                "total_bytes": {"$sum": "$b"},
                "distinct_host_count": {"$sum": 1}}},
    {"$sort": {"request_count": -1, "_id": 1}},
    {"$limit": 20},
]

Q3 = [
    VALID,
    {"$set": {"_err": {"$and": [{"$gte": ["$status_code", 400]},
                                {"$lte": ["$status_code", 599]}]}}},
    {"$group": {"_id": {"d": "$log_date", "h": "$log_hour", "host": "$host"},
                "total": {"$sum": 1},
                "errors": {"$sum": {"$cond": ["$_err", 1, 0]}}}},
    {"$group": {"_id": {"d": "$_id.d", "h": "$_id.h"},
                "total_request_count": {"$sum": "$total"},
                "error_request_count": {"$sum": "$errors"},
                "distinct_error_hosts": {"$sum": {"$cond": [{"$gt": ["$errors", 0]}, 1, 0]}}}},
    {"$set": {"error_rate": {"$divide": ["$error_request_count", "$total_request_count"]}}},
    {"$sort": {"_id.d": 1, "_id.h": 1}},
]

BATCH_STATS = [
    {"$group": {"_id": "$batch_id",
                "record_count": {"$sum": 1},
                "malformed_count": {"$sum": {"$cond": ["$malformed", 1, 0]}}}},
    {"$sort": {"_id": 1}},
]


def batch_files(batch_dir):
    files = sorted(glob.glob(os.path.join(batch_dir, "batch_*.log")))
    if not files:
        sys.exit(f"no batch files in {batch_dir}")
    return [(int(re.search(r"batch_(\d+)\.log$", f).group(1)), f) for f in files]


def write_tsv(path, rows):
    with open(path, "w", encoding="utf-8") as fh:
        for r in rows:
            fh.write("\t".join("" if v is None else str(v) for v in r) + "\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--batches", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    db = MongoClient(MONGO_URI)[MONGO_DB]
    # Staging collections are recreated per run, so they only hold the current run.
    db.raw_logs.drop()
    db.parsed_logs.drop()
    db.raw_logs.create_index([("batch_id", ASCENDING)])
    timings = {"ingest_sec": 0.0, "parse_sec": 0.0}

    for batch_id, path in batch_files(args.batches):
        t0 = time.time()
        with open(path, encoding="utf-8", errors="replace", newline="") as fh:   # rule R0
            docs = [{"batch_id": batch_id, "line": raw.rstrip("\r\n")} for raw in fh]
        if docs:
            db.raw_logs.insert_many(docs, ordered=False)
        t1 = time.time()
        db.raw_logs.aggregate(parse_stages(batch_id), **AGG_OPTS)
        t2 = time.time()
        timings["ingest_sec"] += t1 - t0
        timings["parse_sec"] += t2 - t1
        print(f"[mongodb] batch {batch_id}: {len(docs)} records "
              f"(insert {t1 - t0:.2f}s, parse {t2 - t1:.2f}s)", file=sys.stderr)

    os.makedirs(args.out, exist_ok=True)
    t0 = time.time()
    p = db.parsed_logs
    write_tsv(os.path.join(args.out, "q1.tsv"),
              ((r["_id"]["d"], r["_id"]["s"], r["request_count"], r["total_bytes"])
               for r in p.aggregate(Q1, **AGG_OPTS)))
    write_tsv(os.path.join(args.out, "q2.tsv"),
              ((r["_id"], r["request_count"], r["total_bytes"], r["distinct_host_count"])
               for r in p.aggregate(Q2, **AGG_OPTS)))
    write_tsv(os.path.join(args.out, "q3.tsv"),
              ((r["_id"]["d"], r["_id"]["h"], r["error_request_count"], r["total_request_count"],
                repr(float(r["error_rate"])), r["distinct_error_hosts"])
               for r in p.aggregate(Q3, **AGG_OPTS)))
    write_tsv(os.path.join(args.out, "batch_stats.tsv"),
              ((r["_id"], r["record_count"], r["malformed_count"])
               for r in p.aggregate(BATCH_STATS, **AGG_OPTS)))
    timings["query_sec"] = time.time() - t0
    with open(os.path.join(args.out, "timings.json"), "w") as fh:
        json.dump({k: round(v, 3) for k, v in timings.items()}, fh, indent=2)
    print(f"[mongodb] queries done in {timings['query_sec']:.2f}s", file=sys.stderr)


if __name__ == "__main__":
    main()
