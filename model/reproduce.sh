#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
workers=${WORKERS:-6}
export MODEL_SITE_BPS=0
cargo build --release --locked --offline --features cli,simulations --bin simulations
python3 -B model/check_trials.py
python3 -B model/check_upstream.py
python3 -B model/check_isolation.py
python3 -B model/streaming.py smoke
python3 -B model/streaming.py suite --workers "$workers"
python3 -B model/check_clock.py
python3 -B model/repeat_trial.py
python3 -B model/stream_report.py pack
python3 -B model/stream_report.py report
python3 -B model/check_results.py | tee model/results/verification.txt
python3 -B model/stream_report.py checksums
