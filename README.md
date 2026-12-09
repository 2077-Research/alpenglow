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

With one-block checkpoints on the equal-stake map, the LAN produced 48.5 blocks/s and the WAN finalized 16.9. Over the measurement window, the backlog grew by 164–168 blocks per run and median hard finality reached 9.56 s. [Per-seed counts](model/results/seeds.csv)

## Slot-time sweep

![Client soft and hard finality and hard-finalized blocks per second for stock Alpenglow and Collision across eight slot settings on both validator maps](slot-sweep.png)

In both soft-finality panels, the white triangles (one block) sit on the cyan diamonds (eight blocks). Both settings give each transaction the same LAN receipt. WAN checkpoint frequency changes when the hard receipt arrives.

Each point combines three seeds with 512 continuously produced blocks per seed, 248 synthetic sends per block and a follower replay budget of 25% of the slot. The model assumes honest validators and reliable delivery. The latency axes use log scales. Slot settings are equally spaced on the chart. Hollow points flag a growing hard-finality backlog in at least two seeds. At 0 ms, production and replay take zero simulated time. Network and proof delivery still take time.

[Full sweep tables](model/results/README.md) · [Percentiles and sample counts](model/results/summary.csv) · [Raw events](model/results/trials.zip) · [Method and reproduction commands](model/results/METHOD.md)

## Collision soft finality

The one-block and eight-block columns show median time from **transaction submission** to the client’s soft receipt, in milliseconds. **Overhead** measures from **block opening** to that receipt, then subtracts one configured slot. The percentage expresses that extra time as a share of the slot. For example, at a 20 ms slot the median receipt arrived 23.81 ms after block opening on the 504-validator map (+19.1%) and 28.55 ms after opening on the 638-validator map (+42.7%). Transactions can arrive partway through a slot.

| Slot (ms) | 504 · 1 block | 504 · 8 blocks | 504 overhead | 638 · 1 block | 638 · 8 blocks | 638 overhead |
|---:|---:|---:|---:|---:|---:|---:|
| 200 | 117.7 | 117.7 | 15.06 ms (+7.5%) | 122.6 | 122.6 | 19.80 ms (+9.9%) |
| 100 | 60.7 | 60.7 | 8.81 ms (+8.8%) | 65.4 | 65.4 | 13.55 ms (+13.5%) |
| 50 | 32.2 | 32.2 | 5.69 ms (+11.4%) | 36.9 | 36.9 | 10.42 ms (+20.8%) |
| 20 | 15.0 | 15.0 | 3.81 ms (+19.1%) | 19.7 | 19.7 | 8.55 ms (+42.7%) |
| 10 | 9.4 | 9.4 | 3.19 ms (+31.9%) | 14.0 | 14.0 | 7.92 ms (+79.2%) |
| 1 | 4.3 | 4.3 | 2.75 ms (+275.2%) | 135.0 | 135.0 | 93.59 ms (+9,358.7%) |
| 0.5 | 4.5 | 4.5 | 3.10 ms (+620.7%) | 143.5 | 143.5 | 100.80 ms (+20,160.0%) |
| 0 | 6.0 | 6.0 | 4.13 ms (n/a) | 146.0 | 146.0 | 104.41 ms (n/a) |

At 0 ms, percentage overhead is undefined. The table pools tagged sends from the same three seeded runs as the plot. [Raw client and block events](model/results/trials.zip)

**Why did the 638-validator LAN slow down at short slots?** With a 1 ms slot, the median wait *after the block sealed* was 7.34 ms for an isolated block and 93.59 ms under continuous production. The validator sending the receipt shares its outbound link with votes, shreds and uploads. The model gives that validator 1 Gbit/s on the Solana-weighted map and 10 Gbit/s on the equal-stake map. WAN finalization is a later, separate step. [Bandwidth model](model/src/main.rs) · [Receipt delivery](model/src/source.rs)

## Reproduce the results

Run the full sweep from the repository root with Bash, Rust (Cargo and rustc), and Python 3. The repository includes the validator rosters, network delays and leader schedules used for the published run. [Frozen inputs](model/inputs/) · [Toolchain versions and run parameters](model/results/run.json)

```bash
bash model/reproduce.sh
```

The script builds the event model, runs the stock and Collision trials, and verifies the reported client latency and hard-finalized block rates against the raw events. It writes the tables and traces to `model/results/`.

To check the results already in the repository, run the verifier directly. To also regenerate `slot-sweep.png` and print both README tables, run the second command with Matplotlib installed.

```bash
python3 -B model/check_results.py
python3 -B model/plot_results.py
```

## Upstream

The model builds on Quentin Kniep’s Alpenglow research reference implementation. [Upstream documentation](https://github.com/qkniep/alpenglow/tree/b3328bde927a546e67ac3d6b7f7ab6f3688459de#readme) · [Alpenglow whitepaper](https://drive.google.com/file/d/1y_7ddr8oNOknTQYHzXeeMD2ProQ0WjMs/view?usp=sharing)

## License

Copyright (c) Anza Technology, Inc.

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for details.
