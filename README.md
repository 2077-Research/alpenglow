# Collision on Alpenglow

Collision gives clients a soft receipt from a local Alpenglow committee. A second, geographically distributed committee replays the certified blocks and finalizes them in checkpoints. This Rust event model compares that design with stock Alpenglow, which produces and finalizes blocks in one geographic committee. Each Collision tier has the same validator count and stake distribution as the stock committee. [Model](model/README.md) · [Changes from stock](model/CHANGES.md)

## Results at a 20 ms slot

With eight blocks per checkpoint, Collision delivered **5.0× the stock hard-finalized block rate** on the equal-stake map and reduced median client hard finality from **563 to 417 ms**. On the Solana-weighted map it delivered **1.8× the rate**, while stock returned a hard receipt sooner (**122 ms** versus **200 ms**).

| Validators per tier | System | Soft p50 (ms) | Hard p50 (ms) | Hard-finalized blocks/s |
|---|---|---:|---:|---:|
| 504 equal-stake | Stock Alpenglow | 302.1 | 562.7 | 10.0 |
| 504 equal-stake | Collision, 1 block | 15.0 | 9,561.7 | 16.9 |
| 504 equal-stake | Collision, 8 blocks | 15.0 | 417.2 | 50.0 |
| 638 Solana-weighted | Stock Alpenglow | 95.9 | 122.1 | 27.1 |
| 638 Solana-weighted | Collision, 1 block | 19.7 | 195.0 | 47.5 |
| 638 Solana-weighted | Collision, 8 blocks | 19.7 | 200.0 | 48.0 |

Latency runs from client submission to receipt. Stock soft finality is a signed leader promise. Collision soft finality is a LAN quorum receipt shared by both checkpoint cadences. Hard finality includes delivery of the block data and quorum proof. The rate counts source blocks whose hard receipts arrived during the middle half of production.

The 9.56 s median for one-block checkpoints on the equal-stake map reflects a growing queue. The LAN produced 48.5 blocks/s while the WAN finalized 16.9 blocks/s in that window. Each of the three runs ended the window with 164–168 more blocks awaiting hard finality than it started with. [Per-seed counts](model/results/seeds.csv)

## Slot-time sweep

![Client soft and hard finality and hard-finalized blocks per second for stock Alpenglow and Collision across eight slot settings on both validator maps](slot-sweep.png)

Each point combines three seeds with 512 continuously produced blocks per seed, 248 synthetic sends per block and a follower replay budget of 25% of the slot. The model assumes honest validators and reliable delivery. The latency axes use log scales. Slot settings are equally spaced on the chart. Hollow points flag a growing hard-finality backlog in at least two seeds. At 0 ms, production and replay take zero simulated time. Network and proof delivery still take time.

[Full sweep tables](model/results/README.md) · [Percentiles and sample counts](model/results/summary.csv) · [Raw events](model/results/trials.zip) · [Method and reproduction commands](model/results/METHOD.md)

To redraw the plot and print the 20 ms table from the published data, run `python3 -B model/plot_results.py` with Matplotlib installed. To rerun the simulations, use `bash model/reproduce.sh`.

## Native Alpenglow reference implementation

The following instructions run Quentin Kniep’s research reference implementation. [Original random-leader latency histogram](latency_histogram.png)

## Getting Started

A local cluster example can be run with the following command:

```bash
./run.sh
```

This spawns a local cluster with 2 nodes.
These nodes communicate via UDP on localhost.
Console output from the [`logforth`](https://docs.rs/logforth) crate shows the progress of all nodes.

Further, we provide the `simulations` binary target.
It provides various simulations of parts of the Alpenglow protocol,
specifically resilience of Rotor, as well as latency and bandwidth requirements of Alpenglow as a whole.
Currently, configuration is a bit cumbersome and is done via the `const` values in `src/bin/simulations/main.rs`.

Some of the simulations, specifically the latency simulation, requires first downloading a public ping dataset via this script:

```bash
./download_data.sh
```

After that, the simulations can be run like this:

```bash
RUST_LOG="simulations=debug" cargo run --release --bin=simulations
```

## Development

Common tasks (tests, lints, benches, fuzzing, coverage, ...) are exposed as
[`just`](https://just.systems) recipes. Bootstrap with `cargo install just`,
then install the rest of the toolchain:

```bash
just setup
```

Run `just` (no args) to list every recipe. The most useful ones:

```bash
just test          # fast test suite (default)
just test-slow     # the full suite, including ignored release-only tests
just test-ci       # same set CI runs: fast + doc + smoke + sequential
just check         # everything CI checks: fmt, clippy, build, doc, deny, machete, typos, fuzz, tests
just bench         # micro-benchmarks (divan)
just fuzz          # run every fuzz target for 30s
just coverage      # HTML coverage report
```

## Standalone node

There is a rudimentary implementation of a standalone node in the `node` binary. To use it, please do the following.

### Define the cluster
Since there is no gossip and stake manipulation in this prototype, you need to define all peers manually in advance. To do that, prepare a text file defining the socket addresses of the nodes that will be used in the test, e.g.
```csv
127.0.0.1:3000
127.0.0.1:3005
127.0.0.1:3010
127.0.0.1:3015
```
Obviously, you can use any IP addresses here, as long as they are reachable. Only first out of 5 needed ports is specified, the others are port+1, ..., port+4.

### Generate config files for the nodes

```► cargo run --release --bin node -- --generate-config-files ip_list --config-name ag_node```

will produce a config file starting with ```ag_node``` for each socket address found in ```ip_list``` file.

### Run the nodes
You may want to use multiple terminals or a script to start the nodes:
``` bash
cargo run --release --bin node -- --config-name ag_node_0.toml &
cargo run --release --bin node -- --config-name ag_node_1.toml &
cargo run --release --bin node -- --config-name ag_node_2.toml &
cargo run --release --bin node -- --config-name ag_node_3.toml
```

You should be able to take one node offline and bring it back up at will without cluster stopping.

## Security

For security related issues, please do not file a public issue on GitHub,
instead reach out directly via email to:

quentin (at) anza (dot) xyz

## License

Copyright (c) Anza Technology, Inc.

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for details.

## References

### Literature

- [Alpenglow Whitepaper](https://drive.google.com/file/d/1y_7ddr8oNOknTQYHzXeeMD2ProQ0WjMs/view?usp=sharing)
- [Kudzu](https://arxiv.org/pdf/2505.08771)
- [DispersedSimplex](https://iacr.steepath.eu/2023/1916-DispersedSimplexsimpleandefficientatomicbroadcast.pdf)
- [Simplex](https://eprint.iacr.org/2023/463.pdf)
- [Banyan](https://arxiv.org/pdf/2312.05869v3)
- [Solana (TowerBFT) Whitepaper](https://solana.com/solana-whitepaper.pdf)

### Other Resources

- [Alpenglow Presentation (YouTube)](https://www.youtube.com/watch?v=x1sxtm-dvyE)
- [Alpenglow Presentation (Slides)](https://disco.ethz.ch/members/wroger/AlpenglowPresentation.pdf)
- [Anza Blog Post](https://www.anza.xyz/blog/alpenglow-a-new-consensus-for-solana)
- [Helius Blog Post](https://www.helius.dev/blog/alpenglow)
- [Agave + Alpenglow Prototype](https://github.com/anza-xyz/alpenglow)
