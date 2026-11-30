#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

cargo build --release
mkdir -p run docs/experiments

cleanup() { scripts/stop-cluster.sh || true; }
trap cleanup EXIT

scripts/stop-cluster.sh || true
scripts/start-cluster.sh

for _ in $(seq 1 100); do
  if [ "$(redis-cli -p 6379 PING 2>/dev/null || true)" = "PONG" ] &&
     [ "$(redis-cli -p 6380 PING 2>/dev/null || true)" = "PONG" ]; then
    ready=1
    break
  fi
  sleep 0.1
done
[ "${ready:-0}" = 1 ] || { echo "routers did not answer PING within 10 s" >&2; exit 1; }

addr=$(MRC_NODE_SEQ=1 scripts/start-node.sh | tail -n 1)

target/release/latency-experiment \
  --router 127.0.0.1:6379 --router 127.0.0.1:6380 \
  --new-node "$addr" \
  --csv docs/experiments/latency.csv \
  --window-csv docs/experiments/latency-window.csv | tee docs/experiments/latency.md
