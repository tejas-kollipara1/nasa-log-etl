#!/usr/bin/env bash
# One-time Pig setup inside WSL Ubuntu (Windows). Run:  bash pig/setup_wsl.sh
# Installs Java 8, Hadoop 3.4.x binaries, Pig 0.17.0, Python venv deps, PostgreSQL.
set -euo pipefail

HADOOP_VER=3.4.1
PIG_VER=0.17.0

sudo apt-get update
sudo apt-get install -y openjdk-8-jdk python3-venv python3-pip postgresql wget

cd ~
if [ ! -d "hadoop-$HADOOP_VER" ]; then
  wget -q "https://archive.apache.org/dist/hadoop/common/hadoop-$HADOOP_VER/hadoop-$HADOOP_VER.tar.gz"
  tar -xzf "hadoop-$HADOOP_VER.tar.gz" && rm "hadoop-$HADOOP_VER.tar.gz"
fi
if [ ! -d "pig-$PIG_VER" ]; then
  wget -q "https://archive.apache.org/dist/pig/pig-$PIG_VER/pig-$PIG_VER.tar.gz"
  tar -xzf "pig-$PIG_VER.tar.gz" && rm "pig-$PIG_VER.tar.gz"
fi

if ! grep -q PIG_HOME ~/.bashrc; then
  cat >> ~/.bashrc <<EOF
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
export HADOOP_HOME=\$HOME/hadoop-$HADOOP_VER
export PIG_HOME=\$HOME/pig-$PIG_VER
export PATH=\$JAVA_HOME/bin:\$PIG_HOME/bin:\$HADOOP_HOME/bin:\$PATH
EOF
fi
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
export HADOOP_HOME=$HOME/hadoop-$HADOOP_VER
export PIG_HOME=$HOME/pig-$PIG_VER
export PATH=$JAVA_HOME/bin:$PIG_HOME/bin:$HADOOP_HOME/bin:$PATH

pig -version

# Postgres (needed for controller/loader/report)
sudo service postgresql start
sudo -u postgres psql -tc "SELECT 1 FROM pg_roles WHERE rolname='$USER'" | grep -q 1 \
  || sudo -u postgres createuser -s "$USER"
echo "Setup done. Open a new shell (or: source ~/.bashrc)."
