#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

cargo build --release
mkdir -p run docs/experiments
BIN=target/release
OUT=docs/experiments
RAW=run/bench-raw.csv
: >"$RAW"

PIDS=()
cleanup() {
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
  done
  PIDS=()
}
trap cleanup EXIT

spawn() { # logname cmd...
  local log=$1; shift
  "$@" >"run/bench-$log.log" 2>&1 &
  PIDS+=($!)
  disown
}

wait_ping() { # port
  for _ in $(seq 1 100); do
    [ "$(redis-cli -p "$1" PING 2>/dev/null || true)" = "PONG" ] && return 0
    sleep 0.1
  done
  echo "port $1 did not answer PING" >&2
  return 1
}

wait_set() { # port: SET probe 1 returns OK once nodes are configured
  for _ in $(seq 1 100); do
    [ "$(redis-cli -p "$1" SET probe 1 2>/dev/null || true)" = "OK" ] && return 0
    sleep 0.1
  done
  echo "router on port $1 never returned OK for SET" >&2
  return 1
}

bench() { # target port
  for run in 1 2 3; do
    redis-benchmark -h 127.0.0.1 -p "$2" -t set,get,lpush,rpush,lrange_100 -n 100000 -c 50 -r 100000 --csv 2>/dev/null |
      awk -v t="$1" -v r="$run" -F'","' '
        NR == 1 || /needed/ { next }
        { gsub(/"/, "", $0); split($0, f, ","); split(f[1], n, " ");
          print t "," n[1] "," r "," f[2] "," f[5] }' >>"$RAW"
  done
}

# direct
spawn direct "$BIN/micro-redis" --port 6390
wait_ping 6390
bench direct 6390
cleanup

# router -> 1 node
spawn node1 "$BIN/node" --port 7411
spawn coord1 "$BIN/coordinator" --port 7410 --node 127.0.0.1:7411
spawn router1 "$BIN/router" --port 6391 --coordinator 127.0.0.1:7410
wait_ping 6391
wait_set 6391
bench router1 6391
cleanup

# router -> 3 nodes
spawn node3a "$BIN/node" --port 7421
spawn node3b "$BIN/node" --port 7422
spawn node3c "$BIN/node" --port 7423
spawn coord3 "$BIN/coordinator" --port 7420 --node 127.0.0.1:7421 --node 127.0.0.1:7422 --node 127.0.0.1:7423
spawn router3 "$BIN/router" --port 6392 --coordinator 127.0.0.1:7420
wait_ping 6392
wait_set 6392
bench router3 6392
cleanup

python3 -I - "$RAW" "$OUT" <<'PY'
import csv, statistics, sys
raw, out = sys.argv[1], sys.argv[2]
rows = {}
for t, cmd, run, rps, p50 in csv.reader(open(raw)):
    rows.setdefault((t, cmd), []).append((float(rps), float(p50)))
cmds = ["SET", "GET", "LPUSH", "RPUSH", "LRANGE_100"]
targets = ["direct", "router1", "router3"]
res = {}
for k, v in rows.items():
    assert len(v) == 3, (k, v)
    res[k] = (statistics.median(x[0] for x in v), statistics.median(x[1] for x in v))
with open(out + "/router-overhead.csv", "w") as f:
    f.write("target,command,rps,p50_ms\n")
    for t in targets:
        for c in cmds:
            rps, p50 = res[(t, c)]
            f.write(f"{t},{c},{rps:.2f},{p50:.3f}\n")
with open(out + "/router-overhead.md", "w") as f:
    f.write("Command line (run 3 times per target, median taken):\n\n")
    f.write("```\nredis-benchmark -h 127.0.0.1 -p $P -t set,get,lpush,rpush,lrange_100 -n 100000 -c 50 -r 100000 --csv\n```\n\n")
    f.write("| command | direct rps | router→1 rps (% of direct) | router→3 rps (% of direct) | direct p50 ms | router→1 p50 ms | router→3 p50 ms |\n")
    f.write("|---------|-----------:|---------------------------:|---------------------------:|--------------:|----------------:|----------------:|\n")
    for c in cmds:
        d, r1, r3 = (res[(t, c)] for t in targets)
        f.write(f"| {c} | {d[0]:.0f} | {r1[0]:.0f} ({100*r1[0]/d[0]:.0f}%) | {r3[0]:.0f} ({100*r3[0]/d[0]:.0f}%) | {d[1]:.3f} | {r1[1]:.3f} | {r3[1]:.3f} |\n")
    f.write("\nNote: `lpush` and `lrange_100` use a single list key, so they hit one node even with 3 nodes.\n")
PY
cat "$OUT/router-overhead.md"
