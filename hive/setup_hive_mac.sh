#!/usr/bin/env bash
# One-time Hive setup on macOS (Java 8 + Hadoop 3.4.x already installed for Pig / MapReduce).
#   bash hive/setup_hive_mac.sh        then: source demo_env.sh && bash hive/test_hive.sh
set -euo pipefail
HIVE_VER=3.1.3
ROOT=$(cd "$(dirname "$0")/.." && pwd)
export JAVA_HOME=${JAVA_HOME:-$(/usr/libexec/java_home -v 1.8)}
export HADOOP_HOME=${HADOOP_HOME:-$(ls -d ~/hadoop-3.* | head -1)}
mkdir -p ~/bigdata && cd ~/bigdata
if [ ! -d "apache-hive-$HIVE_VER-bin" ]; then
  curl -fL -O "https://archive.apache.org/dist/hive/hive-$HIVE_VER/apache-hive-$HIVE_VER-bin.tar.gz"
  tar -xzf "apache-hive-$HIVE_VER-bin.tar.gz" && rm "apache-hive-$HIVE_VER-bin.tar.gz"
fi
export HIVE_HOME=~/bigdata/apache-hive-$HIVE_VER-bin
# Known Hive 3.1.3 + Hadoop 3.3+/3.4 clash: replace Hive's guava 19 with Hadoop's.
rm -f "$HIVE_HOME"/lib/guava-19.0.jar
cp -n "$(ls "$HADOOP_HOME"/share/hadoop/common/lib/guava-*.jar | head -1)" "$HIVE_HOME/lib/" || true
# ... and the same for commons-lang3 (Hadoop 3.4 needs Range.of from lang3 >= 3.13).
rm -f "$HIVE_HOME"/lib/commons-lang3-3.9.jar
cp -n "$(ls "$HADOOP_HOME"/share/hadoop/common/lib/commons-lang3-*.jar | head -1)" "$HIVE_HOME/lib/" || true
# Hadoop 3.4 no longer ships commons-collections 3.x, which the Hive 3.1.3 metastore still needs.
[ -f "$HIVE_HOME/lib/commons-collections-3.2.2.jar" ] || curl -fsSL -o "$HIVE_HOME/lib/commons-collections-3.2.2.jar" \
  https://repo1.maven.org/maven2/commons-collections/commons-collections/3.2.2/commons-collections-3.2.2.jar
# Embedded Derby metastore, kept inside the project at .hive/ (git-ignored)
mkdir -p "$ROOT/.hive" && cd "$ROOT/.hive"
[ -d metastore_db ] || "$HIVE_HOME/bin/schematool" -dbType derby -initSchema
"$HIVE_HOME/bin/hive" --version | head -1
