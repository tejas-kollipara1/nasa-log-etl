#!/usr/bin/env python3
"""Check that a pipeline's output matches the reference output.

Usage:
    python3 -I spec/compare.py out/reference_sample out/<run_id>

Each of q1/q2/q3 may be a single file (q1.tsv) or a directory of part files
(q1/part-r-00000 ...), which is what Pig/Hive/MapReduce write.
Exit code 0 = all match, 1 = differences found.
"""
import glob
import os
import sys

TOL = 1e-6  # error_rate is compared with this tolerance (rule Q3)


def load_rows(base, name):
    f = os.path.join(base, name + ".tsv")
    if os.path.isfile(f):
        files = [f]
    else:
        files = sorted(p for p in glob.glob(os.path.join(base, name, "*"))
                       if os.path.basename(p).startswith("part-"))
    if not files:
        raise SystemExit(f"missing {name} output in {base}")
    rows = []
    for p in files:
        with open(p, encoding="utf-8", errors="replace") as fh:
            rows += [line.rstrip("\n").split("\t") for line in fh if line.strip()]
    return rows


def same(a, b, float_cols):
    if len(a) != len(b):
        return False
    for i, (x, y) in enumerate(zip(a, b)):
        if i in float_cols:
            if abs(float(x) - float(y)) > TOL:
                return False
        elif x.strip() != y.strip():
            return False
    return True


def compare(ref, got, name, key_cols, float_cols, ordered):
    r, g = load_rows(ref, name), load_rows(got, name)
    if not ordered:
        r = sorted(r, key=lambda row: tuple(row[i] for i in key_cols))
        g = sorted(g, key=lambda row: tuple(row[i] for i in key_cols))
    bad = [(a, b) for a, b in zip(r, g) if not same(a, b, float_cols)]
    ok = len(r) == len(g) and not bad
    print(f"{name}: {'OK' if ok else 'MISMATCH'}  (reference {len(r)} rows, pipeline {len(g)} rows)")
    for a, b in bad[:5]:
        print(f"   ref: {a}\n   got: {b}")
    return ok


def main():
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    ref, got = sys.argv[1], sys.argv[2]
    ok = compare(ref, got, "q1", key_cols=(0, 1), float_cols=(), ordered=False)
    # Q2 order matters: count desc, path asc
    ok &= compare(ref, got, "q2", key_cols=(), float_cols=(), ordered=True)
    ok &= compare(ref, got, "q3", key_cols=(0, 1), float_cols=(4,), ordered=False)

    # batch_stats rows: batch_id, record_count, malformed_count
    ok &= compare(ref, got, "batch_stats", key_cols=(0,), float_cols=(), ordered=False)
    for base, label in ((ref, "reference"), (got, "pipeline")):
        rows = load_rows(base, "batch_stats")
        print(f"  {label}: total_records={sum(int(r[1]) for r in rows)} "
              f"malformed={sum(int(r[2]) for r in rows)} batches={len(rows)}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
