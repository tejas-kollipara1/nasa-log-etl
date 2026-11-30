#!/usr/bin/env bash
# Step-by-step live demo for the Phase 2 video. Run from the repository root:
#   bash demo.sh          start at step 1
#   bash demo.sh 6        start at step 6
#   bash demo.sh --list   print the steps only
# Each step prints its command, waits for Enter (s = skip, q = quit), then runs it.
# The web UI runs in a second terminal:  bash webui/start.sh   ->  http://127.0.0.1:8839
cd "$(dirname "$0")" || exit 1
PY=.venv/bin/python
SQL_RUNS="SELECT run_id, pipeline, batch_size, num_batches, avg_batch_size, total_records, malformed_records, runtime_sec, status FROM runs ORDER BY started_at DESC LIMIT 6;"
SQL_Q2="SELECT pipeline, run_id, batch_id, executed_at, rank_no, resource_path, request_count, total_bytes, distinct_host_count FROM q2_top_resources WHERE run_id = (SELECT run_id FROM runs WHERE status='success' ORDER BY started_at DESC LIMIT 1) ORDER BY rank_no LIMIT 5;"
SQL_BATCHES="SELECT run_id, batch_id, record_count, malformed_count FROM batches WHERE run_id = (SELECT run_id FROM runs WHERE status='success' ORDER BY started_at DESC LIMIT 1) ORDER BY batch_id DESC LIMIT 3;"
MONGO_PEEK="from pymongo import MongoClient as M; d=M().nasa_etl; print('raw   :', d.raw_logs.find_one({},{'_id':0})); print('parsed:', d.parsed_logs.find_one({},{'_id':0}))"

STEPS=(
  "Check the environment: engines on PATH, MongoDB and PostgreSQL up|source demo_env.sh"
  "Stored runs so far (full-data runs of all 4 pipelines)|$PY report/report.py --list"
  "Pipeline-selection menu: pick 4 (MapReduce), batch size 5000, 20k-line sample|$PY controller/run.py --input data/sample.log --report"
  "Same input, Hive|$PY controller/run.py --pipeline hive --batch-size 5000 --input data/sample.log --report"
  "Same input, Pig|$PY controller/run.py --pipeline pig --batch-size 5000 --input data/sample.log --report"
  "Same input, MongoDB|$PY controller/run.py --pipeline mongodb --batch-size 5000 --input data/sample.log --report"
  "MongoDB: one raw document and one parsed document|$PY -c \"$MONGO_PEEK\""
  "Engine switch proven: the 4 sample runs compared row by row in SQL|$PY report/report.py --compare --input sample.log"
  "LIVE full data (3,461,613 records), MapReduce, batch 100000: about 60-90 s|$PY controller/run.py --pipeline mapreduce --batch-size 100000 --report"
  "PostgreSQL: runs table (pipeline, batch size, avg batch size, runtime)|psql -d nasa_logs -c \"$SQL_RUNS\""
  "PostgreSQL: batches of the latest run (final batch is smaller, still counted)|psql -d nasa_logs -c \"$SQL_BATCHES\""
  "PostgreSQL: Q2 rows carry pipeline, run_id, batch_id, executed_at|psql -d nasa_logs -c \"$SQL_Q2\""
  "Report of the latest run: metadata + Q1/Q2/Q3|$PY report/report.py --latest"
  "All 4 pipelines on the full data: IDENTICAL in SQL|$PY report/report.py --compare"
  "Answer-key check of the run just made|python3 -I spec/compare.py spec/expected/full \$(ls -td out/mapreduce_* | head -1)"
  "Runtime experiment: batch size x pipeline|$PY report/report.py --runtimes"
)

if [ "$1" = "--list" ]; then
  for i in "${!STEPS[@]}"; do printf "%2d. %s\n    %s\n" $((i+1)) "${STEPS[$i]%%|*}" "${STEPS[$i]#*|}"; done
  exit 0
fi
START=${1:-1}
# demo_env.sh sets PATH for every later step, so always load it (quietly) when starting mid-way
[ "$START" -gt 1 ] && source demo_env.sh >/dev/null

for i in "${!STEPS[@]}"; do
  n=$((i+1)); [ "$n" -lt "$START" ] && continue
  title=${STEPS[$i]%%|*}; cmd=${STEPS[$i]#*|}
  printf "\n\033[1;34m[%d/%d] %s\033[0m\n\033[0;32m$ %s\033[0m\n" "$n" "${#STEPS[@]}" "$title" "$cmd"
  read -r -p "Enter = run, s = skip, q = quit > " k
  case "$k" in q) exit 0 ;; s) continue ;; esac
  eval "$cmd"
done
printf "\n\033[1;34mDemo finished.\033[0m Web UI: bash webui/start.sh -> http://127.0.0.1:8839\n"
