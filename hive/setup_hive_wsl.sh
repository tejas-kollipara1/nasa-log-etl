#!/usr/bin/env bash
# One-time Hive setup in WSL. Run AFTER pig/setup_wsl.sh (reuses Java 8 + Hadoop).
#   bash hive/setup_hive_wsl.sh
set -euo pipefail
HIVE_VER=3.1.3
ROOT=$(cd "$(dirname "$0")/.." && pwd)
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
export HADOOP_HOME=${HADOOP_HOME:-$(ls -d ~/hadoop-3.* | head -1)}

cd ~
if [ ! -d "apache-hive-$HIVE_VER-bin" ]; then
  wget -q "https://archive.apache.org/dist/hive/hive-$HIVE_VER/apache-hive-$HIVE_VER-bin.tar.gz"
  tar -xzf "apache-hive-$HIVE_VER-bin.tar.gz" && rm "apache-hive-$HIVE_VER-bin.tar.gz"
fi
HIVE_HOME=~/apache-hive-$HIVE_VER-bin

# Known Hive 3.1.3 + Hadoop 3.3+/3.4 clash: swap Hive's old guava for Hadoop's.
HG=$(ls "$HADOOP_HOME"/share/hadoop/common/lib/guava-*.jar | head -1)
rm -f "$HIVE_HOME"/lib/guava-19.0.jar
cp -n "$HG" "$HIVE_HOME/lib/"
# Same for commons-lang3 (Hadoop 3.4 needs lang3 >= 3.13), and add commons-collections 3.2.2 (dropped by Hadoop 3.4).
rm -f "$HIVE_HOME"/lib/commons-lang3-3.9.jar
cp -n "$(ls "$HADOOP_HOME"/share/hadoop/common/lib/commons-lang3-*.jar | head -1)" "$HIVE_HOME/lib/" || true
[ -f "$HIVE_HOME/lib/commons-collections-3.2.2.jar" ] || wget -q -O "$HIVE_HOME/lib/commons-collections-3.2.2.jar" \
  https://repo1.maven.org/maven2/commons-collections/commons-collections/3.2.2/commons-collections-3.2.2.jar

if ! grep -q HIVE_HOME ~/.bashrc; then
  cat >> ~/.bashrc <<EOF
export HIVE_HOME=\$HOME/apache-hive-$HIVE_VER-bin
export PATH=\$HIVE_HOME/bin:\$PATH
EOF
fi
export PATH=$HIVE_HOME/bin:$PATH

# Embedded Derby metastore, kept inside the project at .hive/
mkdir -p "$ROOT/.hive" && cd "$ROOT/.hive"
[ -d metastore_db ] || schematool -dbType derby -initSchema
hive --version | head -1
echo "Hive ready. Test: bash hive/test_hive.sh"
