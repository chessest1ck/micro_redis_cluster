#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

cargo build --release
mkdir -p run
BIN=target/release

start() {
  local name=$1; shift
  "$@" >"run/$name.log" 2>&1 &
  echo $! >> run/pids
}

for port in 7001 7002 7003; do
  start "node-$port" "$BIN/node" --port "$port"
  echo $! >"run/node-$port.pid"
done
start coordinator "$BIN/coordinator" --port 7000 \
  --node 127.0.0.1:7001 --node 127.0.0.1:7002 --node 127.0.0.1:7003
for port in 6379 6380; do
  start "router-$port" "$BIN/router" --port "$port" --coordinator 127.0.0.1:7000 \
    --pid-file "run/router-$port.pid"
done

sleep 0.5
"$BIN/cluster-ctl" status
