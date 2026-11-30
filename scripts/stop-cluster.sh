#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

if [ -f run/pids ]; then
  while read -r pid; do
    [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
  done < run/pids
  rm -f run/pids
fi
rm -f run/node-*.pid
