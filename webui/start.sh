#!/usr/bin/env bash
# Start the web front end:  bash webui/start.sh  [--port 8839]   then open http://127.0.0.1:8839
# Sources demo_env.sh first so that pig / hive / hadoop are on PATH and mongod is running.
set -e
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
[ -f demo_env.sh ] && source demo_env.sh >/dev/null 2>&1 || true
PY="$ROOT/.venv/bin/python"; [ -x "$PY" ] || PY=python3
exec "$PY" "$ROOT/webui/server.py" "$@"
