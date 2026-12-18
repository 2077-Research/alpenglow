# Collision on Alpenglow

This study extends [Quentin Kniep’s Alpenglow latency simulator](model/STOCK.md) to continuous production. The baseline uses one geographic committee. [Collision](model/CHANGES.md) adds an equally sized LAN committee that produces and certifies application blocks. The WAN committee replays them and finalizes one commitment per block or per eight blocks. A single event calendar drives the comparison. Upstream alone times one slot per latency trial.

## Client results at a 20 ms slot

Each row pools three 512-block simulations with 25% replay and 512 synthetic sends per block (64 KiB). Latencies are medians from submission to receipt. The rate counts unique source blocks delivered with hard proof during the middle half of production. Each LAN sender has an independent uplink in this table.

| Validators per tier | System | Soft p50 (ms) | Hard p50 (ms) | Hard-finalized blocks/s |
|---|---|---:|---:|---:|
| 504 equal-stake | Alpenglow baseline | 301.7 | 563.6 | 10.0 |
| 504 equal-stake | Collision, 1 block | 15.0 | 9,548.2 | 16.9 |
| 504 equal-stake | Collision, 8 blocks | 15.0 | 418.1 | 50.0 |
| 638 Solana-weighted | Alpenglow baseline | 96.6 | 124.9 | 27.1 |
| 638 Solana-weighted | Collision, 1 block | 19.1 | 196.7 | 46.6 |
| 638 Solana-weighted | Collision, 8 blocks | 19.1 | 206.4 | 48.0 |

The baseline soft receipt is a leader promise. Both Collision modes share the same LAN quorum receipt. On the equal-stake map, one-block checkpoints fell behind by 164–168 blocks per window. Eight-block checkpoints delivered earlier work during the window, which explains a rate above the 48.5 blocks/s production rate. On the Solana-weighted map, eight-block checkpoints raised the hard delivery rate but increased median hard latency.

**A shared uplink changes the result.** With a single [10 Gbit/s site link](model/results/site.csv), eight-block Collision delivered 36.9 and 29.3 blocks/s respectively. The backlog grew by 56–64 and 96–104 blocks per window. These rates do not represent sustained capacity. Every LAN validator uploads a complete certified block to its WAN partner regardless of checkpoint cadence.

**Vote timing and block size.** The [audit](model/AUDIT.md) compares upstream’s two scheduled broadcasts with the validator’s single notarization vote stream. These results use one broadcast for the 60% and 80% thresholds. [Workload controls](model/results/workloads.csv) cover 31, 64 and 120 KiB and compare measured message sizes with upstream’s nominal sizes.

### Effect of block size

Eight-block checkpoints on the 638-validator map with independent uplinks illustrate the effect on the client. Shorter slots put more pressure on sender bandwidth.

| Data per block | Sends | 20 ms slot soft / hard p50 | 1 ms slot soft / hard p50 |
|---|---:|---:|---:|
| 31 KiB | 248 | 18.4 / 202.7 ms | 55.3 / 223.4 ms |
| 64 KiB | 512 | 19.1 / 206.4 ms | 102.1 / 224.1 ms |
| 120 KiB | 960 | 20.4 / 210.1 ms | 176.7 / 271.1 ms |

At 1 ms the backlog grew in some trials. These medians describe 512-block runs. [Per-profile rates and queue growth](model/results/workloads.csv) · [Raw events](model/results/workloads.zip)

## Slot-time sweep

![Client p50 finality and hard-finalized source blocks per second across both maps](slot-sweep.png)

Hollow markers flag growing outstanding work in at least two seeds. Latency axes are logarithmic. At zero slot time only network service, handoffs and proof delivery remain. These are honest, reliable-delivery simulations with modeled replay and sender reservations. They do not measure a live validator deployment.

[All slot times](model/results/README.md) · [Quantiles and counts](model/results/summary.csv) · [Raw traces](model/results/trials.zip) · [Method](model/results/METHOD.md) · [Build and controls](model/README.md)

## Reproduce

```bash
WORKERS=10 bash model/reproduce.sh
python3 -B model/plot_results.py
```

## Upstream

The model builds on Quentin Kniep’s Alpenglow research reference implementation. [Upstream documentation](https://github.com/qkniep/alpenglow/tree/b3328bde927a546e67ac3d6b7f7ab6f3688459de#readme) · [Alpenglow whitepaper](https://drive.google.com/file/d/1y_7ddr8oNOknTQYHzXeeMD2ProQ0WjMs/view?usp=sharing)

## License

Copyright (c) Anza Technology, Inc.

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for details.
