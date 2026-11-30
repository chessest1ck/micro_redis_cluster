#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

port=$((7100 + ${MRC_NODE_SEQ:-1}))
mkdir -p run
target/release/node --port "$port" >"run/node-$port.log" 2>&1 &
echo $! >> run/pids
echo $! >"run/node-$port.pid"

for _ in $(seq 1 50); do
  if nc -z 127.0.0.1 "$port" 2>/dev/null; then
    echo "127.0.0.1:$port"
    exit 0
  fi
  sleep 0.1
done
echo "node on port $port did not start" >&2
exit 1
