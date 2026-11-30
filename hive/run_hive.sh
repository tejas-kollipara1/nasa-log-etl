#!/usr/bin/env bash
# Hive pipeline entry point (called by controller/run.py).
#   bash hive/run_hive.sh <batches_dir> <out_dir>
# Runs etl.hql in local mode, then renames Hive's 000000_0 files to part-* (output_contract §3).
set -euo pipefail
BATCHES=$(cd "$1" && pwd)
mkdir -p "$2"; OUT=$(cd "$2" && pwd)
ROOT=$(cd "$(dirname "$0")/.." && pwd)

mkdir -p "$OUT" "$ROOT/.hive"
# Local mode runs the MapReduce tasks inside the Hive CLI JVM: give it enough heap for the sort buffers.
export HADOOP_HEAPSIZE=${HADOOP_HEAPSIZE:-2048}
cd "$ROOT/.hive"            # embedded Derby metastore (metastore_db/) lives here

hive \
  --hiveconf fs.defaultFS=file:/// \
  --hiveconf mapreduce.framework.name=local \
  --hiveconf hive.exec.scratchdir="$ROOT/.hive/scratch" \
  --hiveconf hive.exec.local.scratchdir="$ROOT/.hive/scratch_local" \
  --hiveconf hive.metastore.warehouse.dir="$ROOT/.hive/warehouse" \
  --hivevar batches="$BATCHES" \
  --hivevar out="$OUT" \
  -f "$ROOT/hive/etl.hql"

for d in q1 q2 q3 batch_stats; do
  for f in "$OUT/$d"/*; do
    b=$(basename "$f")
    case "$b" in .*|part-*) ;; *) mv "$f" "$OUT/$d/part-$b" ;; esac
  done
done
echo "hive/etl.hql: 5 statements, script completed"
