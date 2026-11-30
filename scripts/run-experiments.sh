#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

cargo build --release
mkdir -p docs/experiments
target/release/ring-experiment --csv-dir docs/experiments > docs/experiments/ring.md
scripts/latency-experiment.sh
scripts/bench-router.sh
# no -I: matplotlib needs "packaging", which is only in the user site-packages that -I disables
python3 scripts/plot_experiments.py docs/experiments
