#!/usr/bin/env python3
"""Dev helper: write batch files the same way the controller does, without running a pipeline.

    python controller/make_batches.py --batch-size 5000 --out work/test/batches data/sample.log

Then run a pipeline on them directly, e.g.
    pig -x local -param batches=$PWD/work/test/batches -param out=$PWD/out/test pig/etl.pig
"""
import argparse
import os
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from run import write_batches  # noqa: E402  (same batching code as the real tool)

ap = argparse.ArgumentParser()
ap.add_argument("inputs", nargs="+")
ap.add_argument("--batch-size", type=int, required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()
shutil.rmtree(a.out, ignore_errors=True)
counts = write_batches(a.inputs, a.batch_size, a.out)
print(f"{sum(counts)} records -> {len(counts)} batches in {a.out}")
