#!/usr/bin/env bash
# Runs etl.pig on the edge + sample answer keys. From the project root:  bash pig/test_pig.sh
set -uo pipefail
cd "$(dirname "$0")/.."
PY=${PY:-.venv/bin/python}
[ -x "$PY" ] || PY=python3

run() {  # name batch_size input
  rm -rf "work/$1" "out/$1"
  $PY controller/make_batches.py --batch-size "$2" --out "work/$1/batches" "$3" >/dev/null
  pig -x local -param batches="$PWD/work/$1/batches" -param out="$PWD/out/$1" pig/etl.pig \
      > "out/pig_$1.log" 2>&1 || { echo "PIG FAILED on $1 — see out/pig_$1.log"; tail -30 "out/pig_$1.log"; return 1; }
  echo "== $1"; python3 -I spec/compare.py "spec/expected/$1" "out/$1"
}
mkdir -p out
run edge 10 spec/edge_cases.log
run sample 5000 data/sample.log
