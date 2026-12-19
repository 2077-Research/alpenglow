# Alpenglow latency experiments

The study runs inside Quentin Kniep’s [simulations binary](../src/bin/simulations/main.rs). The fixture path supplies a frozen roster, routes and draws. Without an output directory it exports the single-slot experiment with corrected vote timing. With an output directory it runs the continuous single-committee baseline described in [STOCK.md](STOCK.md).

From the repository root, build the simulator, verify the one-slot results and run a 16-block trace. Choose a fresh output directory for each run.

```bash
cargo build --release --locked --features cli,simulations --bin simulations
python3 -B model/check_upstream.py
python3 -B model/check_trials.py
read -r base n observer < <(python3 -B model/inputs.py diverse 307)
target/release/simulations --fixture "$base" --offset 0
target/release/simulations --fixture "$base" --observer "$observer" --blocks 16 \
  --slot-ns 20000000 --replay-pct 25 --sends-per-block 512 --detail --output model/target/example
```

Choose a multiple of four from 4 through 1,020 sends per block. The default of 512 models 64 KiB of application data. Add `--nominal-consensus` for the simulator’s original vote and certificate sizes. Both profiles use one broadcast for notarization votes. [Vote and message-size audit](AUDIT.md)

The baseline trace is in `model/target/example/stock`. Times are nanoseconds. Multi-slot draws start on a four-slot boundary. The [frozen inputs](inputs/) include a four-validator smoke fixture, 504 validators with equal stake and 638 validators weighted by Solana epoch 1105 stake. The two geographic maps use both measured and proxy routes.

## Collision

Add `--paired` and a multiple of eight blocks to run the single committee and both checkpoint cadences on one calendar. Each counterfactual has separate network resources. The continuous Collision cases share one LAN stream. The [Collision changes](CHANGES.md) describe the transfer, replay and voting paths.

```bash
python3 -B model/streaming.py smoke
python3 -B model/check_isolation.py
WORKERS=10 bash model/reproduce.sh
```

[suite.py](suite.py) defines the published cases and archive order. The runner executes each distinct case once, including the 12 cases shared across two archives. Use `python3 -B model/streaming.py run --help` to choose a custom grid. The optional `--site-bps` cap is in bits per second. Zero leaves the individual sender limits in place.

Trials under `model/target/study` are reusable only for the same executable, fixture manifest and client sampling code. [stream_report.py](stream_report.py) rebuilds the tables from the archives. The independent [verification script](check_results.py) recomputes the client quantiles and delivery rates.

[Results](results/README.md) · [Workload comparison](results/workloads.csv) · [Measurement method](results/METHOD.md) · [Raw events](results/trials.zip)

## Refactor verification

On 19 December 2026, baseline `a0af879` and paired simulator `a30f4a9` agreed on all 18,272 validator rows in the two 16-height isolation checks. Using the harness through `77a8126`, the full sweep reproduced the four archives, tables and chart from `886b702` byte for byte. [run.json](results/run.json) retains the original run’s provenance.

```bash
python3 -B model/check_isolation.py ../alpenglow-baseline/target/release/simulations
WORKERS=9 nice -n 10 bash model/reproduce.sh
python3 -B model/plot_results.py
git diff --exit-code 886b702 -- model/results slot-sweep.png
```

Simulator resource use was measured separately with GNU time on one logical CPU. Four interleaved runs per build used the 504-validator map, seed 307, 128 blocks, 20 ms slots, 25% replay and 512 sends. The baseline comparison starts at `16131b5` and the paired comparison at `886b702`.

| Simulator | Median peak RSS before → after (KiB) | Median user + system CPU before → after (s) |
|---|---:|---:|
| Baseline | 23,678 → 21,634 | 0.39 → 0.39 |
| Paired | 52,098 → 46,250 | 1.035 → 1.025 |

These short samples support a memory reduction. Concurrent workloads and timer resolution limit conclusions about CPU speed.
