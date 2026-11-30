#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

port="${MRC_NODE_ADDR##*:}"
pidfile="run/node-$port.pid"
if [ -f "$pidfile" ]; then
  pid=$(cat "$pidfile")
  [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
  rm -f "$pidfile"
fi
exit 0
