#!/usr/bin/env python3
"""Multi-pipeline ETL tool: pick a pipeline, run the batched ETL, load results into PostgreSQL.

    python controller/run.py                                   # interactive menu
    python controller/run.py --pipeline mongodb --batch-size 100000
    python controller/run.py --pipeline pig --batch-size 5000 --input data/sample.log --report

Runtime = from the moment the input files are opened until the PostgreSQL COMMIT succeeds
(the report rendering afterwards is not timed).
"""
import argparse
import fcntl
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "report"))
import loader  # noqa: E402

DEFAULT_INPUT = [os.path.join(ROOT, "data", "NASA_access_log_Jul95"),
                 os.path.join(ROOT, "data", "NASA_access_log_Aug95")]
PIPELINES = ["mongodb", "pig", "hive", "mapreduce"]


def pipeline_command(pipeline, run_id, batch_dir, out_dir):
    """Command line that runs the chosen pipeline (spec/output_contract.md, section 2)."""
    if pipeline == "mongodb":
        return [sys.executable, os.path.join(ROOT, "mongo", "pipeline.py"),
                "--run-id", run_id, "--batches", batch_dir, "--out", out_dir]
    if pipeline == "pig":
        return ["pig", "-x", os.environ.get("PIG_MODE", "local"),
                "-param", f"batches={batch_dir}", "-param", f"out={out_dir}",
                os.path.join(ROOT, "pig", "etl.pig")]
    if pipeline == "hive":
        if shutil.which("hive") is None:
            return None  # Hive not on PATH (see hive/README.md for setup)
        return ["bash", os.path.join(ROOT, "hive", "run_hive.sh"), batch_dir, out_dir]
    if pipeline == "mapreduce":
        return ["bash", os.path.join(ROOT, "mapreduce", "run_mr.sh"), batch_dir, out_dir]
    raise ValueError(pipeline)


def choose_pipeline():
    print("\nSelect execution pipeline:")
    for i, p in enumerate(PIPELINES, 1):
        ready = pipeline_command(p, "x", "x", "x") is not None
        print(f"  {i}. {p:<10}{'' if ready else ' (engine not installed on this machine)'}")
    while True:
        choice = input("Enter 1-4: ").strip()
        if choice in {"1", "2", "3", "4"}:
            return PIPELINES[int(choice) - 1]


def write_batches(input_files, batch_size, batch_dir):
    """Copy raw lines, byte-for-byte unchanged, into batch_000001.log, batch_000002.log, ...

    Returns the record count of every batch. No parsing or cleaning happens here.
    """
    os.makedirs(batch_dir)
    counts, out = [], None
    for path in input_files:
        with open(path, "rb") as fh:
            for line in fh:
                if not counts or counts[-1] == batch_size:
                    if out:
                        out.close()
                    counts.append(0)
                    out = open(os.path.join(batch_dir, f"batch_{len(counts):06d}.log"), "wb")
                if not line.endswith(b"\n"):
                    # Jul95's last line has no newline. Add only the line terminator so it doesn't
                    # merge with the next file's first line; the record's content is unchanged.
                    line += b"\n"
                out.write(line)
                counts[-1] += 1
    if out:
        out.close()
    return counts


def main():
    ap = argparse.ArgumentParser(description="Multi-pipeline ETL tool for NASA HTTP logs")
    ap.add_argument("--pipeline", choices=PIPELINES, help="omit for an interactive menu")
    ap.add_argument("--batch-size", type=int, help="input log records per batch")
    ap.add_argument("--input", nargs="+", default=DEFAULT_INPUT, help="raw log file(s), in order")
    ap.add_argument("--keep-work", action="store_true", help="keep work/<run_id>/batches afterwards")
    ap.add_argument("--report", action="store_true", help="print the report after the run (not timed)")
    args = ap.parse_args()
    sys.stdout.reconfigure(line_buffering=True)   # keep our output in order with the pipeline's

    pipeline = args.pipeline or choose_pipeline()
    if pipeline_command(pipeline, "x", "x", "x") is None:
        sys.exit(f"Pipeline '{pipeline}' cannot run: its engine is not installed (see {pipeline}/README.md).")
    batch_size = args.batch_size
    if batch_size is None:
        batch_size = int(input("Batch size (records per batch) [100000]: ").strip() or 100000)
    if batch_size <= 0:
        sys.exit("batch size must be positive")
    input_files = [os.path.abspath(f) for f in args.input]
    for f in input_files:
        if not os.path.isfile(f):
            sys.exit(f"input file not found: {f}")

    # One run at a time on this machine (CLI and web UI alike): concurrent runs would share MongoDB's
    # staging collections and distort each other's runtimes. The lock is released when this process exits.
    os.makedirs(os.path.join(ROOT, "work"), exist_ok=True)
    lock = open(os.path.join(ROOT, "work", ".run.lock"), "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit("Another pipeline run is in progress on this machine; wait for it to finish.")

    started_at = datetime.now()
    # Claim a unique work/<run_id> folder atomically, so two runs started in the same second
    # (e.g. from two terminals) never share or delete each other's batch files.
    base_id = run_id = f"{pipeline}_{started_at:%Y%m%d_%H%M%S}"
    n = 1
    while True:
        try:
            os.makedirs(os.path.join(ROOT, "work", run_id))
            break
        except FileExistsError:
            n += 1
            run_id = f"{base_id}_{n}"
    batch_dir = os.path.join(ROOT, "work", run_id, "batches")
    out_dir = os.path.join(ROOT, "out", run_id)
    print(f"\nRun {run_id}: pipeline={pipeline}, batch size={batch_size}, "
          f"input={', '.join(os.path.basename(f) for f in input_files)}")

    # ---------------- timed section starts ----------------
    t_start = time.time()
    try:
        counts = write_batches(input_files, batch_size, batch_dir)
        t_batched = time.time()
        print(f"Batching: {sum(counts)} records -> {len(counts)} batches ({t_batched - t_start:.2f}s)")

        cmd = pipeline_command(pipeline, run_id, batch_dir, out_dir)
        print(f"Running {pipeline} pipeline ...")
        if pipeline in ("pig", "hive", "mapreduce"):
            # Hadoop-based engines print hundreds of INFO lines: keep them in a log file instead.
            os.makedirs(out_dir, exist_ok=True)
            log_path = os.path.join(out_dir, f"{pipeline}.log")
            with open(log_path, "w") as log:
                proc = subprocess.run(cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
            with open(log_path, errors="replace") as log:
                lines = log.read().splitlines()
            if proc.returncode != 0:
                print("\n".join(lines[-25:]))
                raise subprocess.CalledProcessError(proc.returncode, cmd)
            done = [l for l in lines if "Success!" in l or "script completed" in l]
            print(f"[{pipeline}] {done[-1].split(' - ')[-1] if done else 'finished'}  (full log: {os.path.relpath(log_path, ROOT)})")
        else:
            subprocess.run(cmd, check=True, cwd=ROOT)
        t_pipeline = time.time()

        stats = loader.load_run(run_id, pipeline, out_dir, input_files, batch_size, started_at)
        t_end = time.time()                       # COMMIT has succeeded
    except Exception as e:                        # pipeline crash, missing output, DB error ...
        runtime = time.time() - t_start
        try:
            loader.record_failure(run_id, pipeline, input_files, batch_size, started_at, runtime)
        except Exception as db_err:                # noqa: BLE001
            print(f"(could not record failure in DB: {db_err})", file=sys.stderr)
        if not args.keep_work:
            shutil.rmtree(os.path.join(ROOT, "work", run_id), ignore_errors=True)
        sys.exit(f"\nRun {run_id} FAILED after {runtime:.2f}s: {e}")
    # ---------------- timed section ends ----------------

    runtime = t_end - t_start
    loader.set_runtime(run_id, runtime)
    if not args.keep_work:
        shutil.rmtree(os.path.join(ROOT, "work", run_id), ignore_errors=True)

    if stats["batch_record_counts"] != counts:
        print("WARNING: pipeline batch counts differ from the batches the controller wrote!",
              file=sys.stderr)

    print(f"\nRun {run_id} completed successfully")
    print(f"  records processed : {stats['total_records']} "
          f"(valid {stats['valid_records']}, malformed {stats['malformed_records']})")
    print(f"  batches           : {stats['num_batches']} (IDs 1..{stats['last_batch_id']}), "
          f"batch size {batch_size}, avg batch size {stats['avg_batch_size']}")
    print(f"  runtime           : {runtime:.2f}s  (batching {t_batched - t_start:.2f}s, "
          f"pipeline {t_pipeline - t_batched:.2f}s, load {t_end - t_pipeline:.2f}s)")
    print(f"  view results      : python report/report.py --run-id {run_id}")

    if args.report:
        subprocess.run([sys.executable, os.path.join(ROOT, "report", "report.py"),
                        "--run-id", run_id], check=False)


if __name__ == "__main__":
    main()
