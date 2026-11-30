#!/usr/bin/env bash
# Runs the Hive pipeline on the edge + sample answer keys. From project root: bash hive/test_hive.sh
set -uo pipefail
cd "$(dirname "$0")/.."
PY=${PY:-.venv/bin/python}
[ -x "$PY" ] || PY=python3

run() {  # name batch_size input
  rm -rf "work/hive_$1" "out/hive_$1"
  $PY controller/make_batches.py --batch-size "$2" --out "work/hive_$1/batches" "$3" >/dev/null
  bash hive/run_hive.sh "work/hive_$1/batches" "out/hive_$1" > "out/hive_$1.log" 2>&1 \
    || { echo "HIVE FAILED on $1, see out/hive_$1.log"; tail -30 "out/hive_$1.log"; return 1; }
  echo "== $1"; python3 -I spec/compare.py "spec/expected/$1" "out/hive_$1"
}
mkdir -p out
run edge 10 spec/edge_cases.log
run sample 5000 data/sample.log
