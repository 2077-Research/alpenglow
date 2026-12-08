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

## Reproduce the results

Run the full sweep from the repository root with Bash, Rust (Cargo and rustc), and Python 3. The repository includes the validator rosters, network delays and leader schedules used for the published run. [Frozen inputs](model/inputs/) · [Toolchain versions and run parameters](model/results/run.json)

```bash
bash model/reproduce.sh
```

The script builds the event model, runs the stock and Collision trials, and verifies the reported client latency and hard-finalized block rates against the raw events. It writes the tables and traces to `model/results/`.

To check the results already in the repository, run the verifier directly. To also regenerate `slot-sweep.png` and print the 20 ms table, run the second command with Matplotlib installed.

```bash
python3 -B model/check_results.py
python3 -B model/plot_results.py
```

## Upstream

The model builds on Quentin Kniep’s Alpenglow research reference implementation. [Upstream documentation](https://github.com/qkniep/alpenglow/tree/b3328bde927a546e67ac3d6b7f7ab6f3688459de#readme) · [Alpenglow whitepaper](https://drive.google.com/file/d/1y_7ddr8oNOknTQYHzXeeMD2ProQ0WjMs/view?usp=sharing)

## License

Copyright (c) Anza Technology, Inc.

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for details.
