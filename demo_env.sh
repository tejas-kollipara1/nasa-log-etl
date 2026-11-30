# Source this before a demo on the Mac:   source demo_env.sh
# Sets Java 8 + Hadoop 3.4.3 (MapReduce) + Pig 0.17.0 + Hive 3.1.3 on PATH and starts MongoDB 8.0.4 if it is not running.
# Paths are this laptop's install locations; edit them if yours differ.

export JAVA_HOME=$(/usr/libexec/java_home -v 1.8 2>/dev/null)
export HADOOP_HOME="${HADOOP_HOME:-$HOME/hadoop-3.4.3}"
export PIG_HOME="$HOME/bigdata/pig-0.17.0"
export HIVE_HOME="$HOME/bigdata/apache-hive-3.1.3-bin"
export MONGO_BIN="$HOME/mongodb/mongodb-macos-aarch64-8.0.4/bin"
export PATH="$HADOOP_HOME/bin:$PIG_HOME/bin:$HIVE_HOME/bin:$MONGO_BIN:$PATH"

if ! pgrep -x mongod >/dev/null; then
  "$MONGO_BIN/mongod" --dbpath "$HOME/mongodb/data" --logpath "$HOME/mongodb/logs/mongod.log" \
      --bind_ip 127.0.0.1 --fork >/dev/null && echo "mongod started"
fi
# First use of a new clone (run from the repository root): create Hive's embedded metastore. Never part of a timed run.
if [ -f hive/run_hive.sh ] && [ ! -d .hive/metastore_db ] && command -v schematool >/dev/null; then
  mkdir -p .hive
  if (cd .hive && schematool -dbType derby -initSchema >schematool.log 2>&1); then
    echo "Hive metastore initialised (.hive/metastore_db)"
  else
    rm -rf .hive/metastore_db
    echo "Hive metastore setup failed: see .hive/schematool.log"
  fi
fi
pg_isready -q || echo "PostgreSQL is not running: brew services start postgresql@16"

echo "java: $(java -version 2>&1 | head -1)"
echo "pig:  $(pig -version 2>/dev/null | head -1)"
echo "hadoop: $(hadoop version 2>/dev/null | head -1)   hive: $(hive --version 2>/dev/null | head -1)"
echo "mongod running: $(pgrep -x mongod >/dev/null && echo yes || echo no)   postgres: $(pg_isready -q && echo yes || echo no)"
