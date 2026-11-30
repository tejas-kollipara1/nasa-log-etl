#!/usr/bin/env bash
# Runtime experiment: every pipeline, the same full input, the same batch sizes, one after another
# (never in parallel, so they don't compete for CPU/disk). Results go to PostgreSQL like any run.
#   bash controller/run_experiments.sh [batch sizes...]      default: 50000 100000 500000
# Afterwards:  python report/report.py --runtimes   and   python report/report.py --compare
set -uo pipefail
cd "$(dirname "$0")/.."
source demo_env.sh >/dev/null
PY=${PY:-.venv/bin/python}
SIZES=${*:-50000 100000 500000}
mkdir -p out
LOG=out/experiments_$(date +%Y%m%d_%H%M%S).log
for bs in $SIZES; do
  for p in mongodb pig hive mapreduce; do
    echo "=== $p  batch_size=$bs  $(date +%T)" | tee -a "$LOG"
    $PY controller/run.py --pipeline "$p" --batch-size "$bs" 2>&1 | grep -E "runtime|FAILED|records processed|batches " | tee -a "$LOG"
  done
done
$PY report/report.py --runtimes | tee -a "$LOG"
$PY report/report.py --compare  | tee -a "$LOG"
