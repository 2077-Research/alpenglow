# Collision on Alpenglow

This study extends [Quentin Kniep’s Alpenglow latency simulator](model/STOCK.md) to continuous production. The baseline uses one geographic committee. [Collision](model/CHANGES.md) adds an equally sized LAN committee that produces and certifies application blocks. The WAN committee replays them and finalizes one commitment per block or per eight blocks. A single event calendar drives the comparison. Upstream alone times one slot per latency trial.

## Client results at a 20 ms slot

Each row pools three 512-block simulations with 25% replay. Latencies are medians from submission to receipt. The rate counts unique source blocks delivered with hard proof during the middle half of production. The default gives each LAN sender an independent uplink.

| Validators per tier | Mode | Soft ms | Hard ms | Hard blocks/s |
|---|---|---:|---:|---:|
| 504 equal stake | Alpenglow baseline | 302.1 | 641.1 | 10.0 |
| 504 equal stake | Collision every block | 16.1 | 9,656.9 | 17.1 |
| 504 equal stake | Collision every 8 blocks | 16.1 | 483.5 | 49.4 |
| 638 Solana weights | Alpenglow baseline | 97.0 | 127.3 | 26.9 |
| 638 Solana weights | Collision every block | 23.9 | 229.7 | 47.1 |
| 638 Solana weights | Collision every 8 blocks | 23.9 | 213.4 | 47.9 |

The baseline soft receipt is a leader promise. Both Collision modes share the same LAN quorum receipt. On the equal-stake map, one-block checkpoints fell behind by 164–168 blocks per window. Batching let the WAN keep up over the observed interval. Its 49.4 blocks/s includes earlier receipts catching up against 48.4 blocks/s of production. On the Solana-weighted map, batching raised the hard delivery rate over the baseline but added 86.1 ms to median hard latency.

**The upload assumption matters.** With one [shared 10 Gbit/s site uplink](model/results/site.csv), the eight-block rate fell to 18.2 and 15.1 blocks/s respectively, with growing queues on both maps. Every LAN validator uploads a full 128 KiB block plus proof to one WAN partner, even when voting once per eight blocks.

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
