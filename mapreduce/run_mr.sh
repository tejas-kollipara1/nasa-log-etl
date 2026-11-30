#!/usr/bin/env bash
# MapReduce pipeline entry point (called by controller/run.py).
#   bash mapreduce/run_mr.sh <batches_dir> <out_dir>
# Hadoop local mode (LocalJobRunner, local file system). Set MR_MODE=yarn to submit to a cluster instead.
set -euo pipefail
DIR=$(cd "$(dirname "$0")" && pwd)
BATCHES=$(cd "$1" && pwd)
mkdir -p "$2"; OUT=$(cd "$2" && pwd)
HADOOP=${HADOOP_HOME:+$HADOOP_HOME/bin/}hadoop

# rebuild when the source is newer than the jar
if [ ! -f "$DIR/nasa-mr.jar" ] || [ -n "$(find "$DIR/src" -newer "$DIR/nasa-mr.jar" -name '*.java')" ]; then
  bash "$DIR/build.sh"
fi

if [ "${MR_MODE:-local}" = local ]; then
  exec "$HADOOP" jar "$DIR/nasa-mr.jar" nasa.NasaLogETL \
    -D fs.defaultFS=file:/// -D mapreduce.framework.name=local \
    -D hadoop.tmp.dir="$(dirname "$BATCHES")/_hadoop_tmp" \
    "file://$BATCHES" "file://$OUT"
else
  exec "$HADOOP" jar "$DIR/nasa-mr.jar" nasa.NasaLogETL "$BATCHES" "$OUT"
fi
