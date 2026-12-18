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
python3 -B model/streaming.py run --workers "$workers" --heights 512 --replay 25 --loads stream
for profile in "" "--nominal-consensus"; do
  python3 -B model/streaming.py run --workers "$workers" --heights 512 --replay 25 --loads stream --paces 20 1 --sends-per-block 248 512 960 $profile
done
python3 -B model/streaming.py run --workers "$workers"
for tick in 1 10; do
  python3 -B model/streaming.py run --workers "$workers" --tick-us "$tick" --paces 0.5 --replay 25 --seeds 307 --loads stream
done
MODEL_SITE_BPS=10000000000 python3 -B model/streaming.py run --workers "$workers" --paces 20 0.5 --heights 512 --replay 25 --loads stream
python3 -B model/check_clock.py
python3 -B model/repeat_trial.py
python3 -B model/stream_report.py pack
python3 -B model/stream_report.py report
python3 -B model/check_results.py | tee model/results/verification.txt
python3 -B model/site_report.py pack
