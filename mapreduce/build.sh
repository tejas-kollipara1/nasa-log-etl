#!/usr/bin/env bash
# Compiles the MapReduce job against the local Hadoop install -> mapreduce/nasa-mr.jar
#   bash mapreduce/build.sh            (needs Java 8 JDK + HADOOP_HOME or `hadoop` on PATH)
set -euo pipefail
DIR=$(cd "$(dirname "$0")" && pwd)
HADOOP=${HADOOP_HOME:+$HADOOP_HOME/bin/}hadoop
rm -rf "$DIR/classes" && mkdir -p "$DIR/classes"
javac -source 8 -target 8 -nowarn -cp "$($HADOOP classpath)" -d "$DIR/classes" "$DIR"/src/nasa/*.java
jar cf "$DIR/nasa-mr.jar" -C "$DIR/classes" .
rm -rf "$DIR/classes"
echo "built $DIR/nasa-mr.jar"
