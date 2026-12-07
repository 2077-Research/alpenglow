# Alpenglow and Collision event-model results

Stock and Collision LAN retain the original slot deadline at a leader handoff. The last shred group is released once both the deadline and matching parent evidence are present. Every source block carries 248 synthetic sends. Soft and hard latency include modeled delivery to the subscriber. [Earlier results with the timer restart](https://github.com/2077-Research/alpenglow/tree/9370b786a2d85f276148cdae5c69c024b8fa3054/model/results)

The tables show pooled client p50 in milliseconds and unique hard-finalized application blocks/s during each mode’s middle half of production. Each setting uses three seeded rosters, 512 source blocks per seed and 25% replay. A dagger marks a growing outstanding count in at least two seeds. A delivery rate can exceed the production rate for a finite window when previously produced blocks receive their proofs. The summary also gives rates for an identical post-start wall-clock interval where one exists. [Shared 10 Gbit/s site control](site.csv)

The observer’s client return leg is 0.5 ms on the LAN. For stock and WAN it is 1.000 ms on the equal-stake map and 3.192 ms on the Solana-weighted map. Stock soft is a modeled signed leader response. Collision soft is the LAN quorum response. Both return application data to the same subscribing client. During sustained production both Collision modes share the same LAN soft receipts. Stock hard and Collision hard require a hash-bound quorum proof. Each LAN replica pushes its complete certified block to its WAN partner, which begins replay once the block and parent state are available. [Method](METHOD.md)

## 504 equal-stake validators per tier

| Slot ms | Stock soft ms | Collision soft ms | Stock hard ms | One-block hard ms | Eight-block hard ms | Stock blocks/s | One-block blocks/s | Eight-block blocks/s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 200 | 294.7 | 117.7 | 565.7 | 510.4 | 1,191.9 | 3.9 | 4.9 | 4.9 |
| 100 | 258.5 | 60.7 | 526.5 | 457.4 | 754.8 | 6.3 | 9.8 | 9.8 |
| 50 | 271.9 | 32.2 | 535.8 | 1,989.3† | 535.4 | 8.2 | 17.5 | 19.6 |
| 20 | 302.1 | 15.0 | 562.7 | 9,561.7† | 417.2 | 10.0 | 16.9 | 50.0 |
| 10 | 315.2 | 9.4 | 577.9 | 12,105.9† | 406.6 | 10.7 | 17.9 | 92.7 |
| 1 | 331.6 | 4.3 | 594.1 | 14,434.0† | 1,652.2† | 11.3 | 15.3 | 91.7 |
| 0.5 | 332.7 | 4.5 | 594.9 | 14,663.7† | 1,759.9† | 11.3 | 11.4 | 56.8 |
| 0 | 333.8 | 6.0 | 596.3 | 14,893.0† | 1,785.3† | 11.3 | 6.4 | 50.8 |

## 638 Solana-weighted validators per tier

| Slot ms | Stock soft ms | Collision soft ms | Stock hard ms | One-block hard ms | Eight-block hard ms | Stock blocks/s | One-block blocks/s | Eight-block blocks/s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 200 | 167.8 | 122.6 | 207.5 | 245.3 | 1,001.9 | 4.6 | 4.9 | 4.9 |
| 100 | 104.4 | 65.4 | 138.0 | 153.2 | 563.9 | 8.5 | 9.8 | 9.7 |
| 50 | 76.8 | 36.9 | 107.6 | 110.8 | 345.6 | 14.9 | 19.5 | 19.6 |
| 20 | 95.9 | 19.7 | 122.1 | 195.0 | 200.0 | 27.1 | 47.5 | 48.0 |
| 10 | 104.1 | 14.0 | 131.2 | 1,361.3† | 164.4 | 37.1 | 66.9 | 93.8 |
| 1 | 121.7 | 135.0 | 152.1 | 2,450.9† | 235.2 | 49.2 | 66.3 | 142.0 |
| 0.5 | 123.0 | 143.5 | 153.0 | 2,466.5† | 241.6 | 49.5 | 66.6 | 143.1 |
| 0 | 125.3 | 146.0 | 155.1 | 2,518.9† | 245.0 | 50.2 | 66.2 | 146.4 |

## Isolated client at zero blocktime

A client submits to an idle system. Production time and replay CPU are both zero. The eight-block checkpoint covers the tagged send in its first block. These p50 milliseconds still include network service and proof delivery. Each cell uses 48 observations.

| Map | Stock soft | Stock hard | One-block soft | One-block hard | Eight-block soft | Eight-block hard |
|---|---:|---:|---:|---:|---:|---:|
| 504 equal stake | 145.9 | 424.3 | 3.5 | 327.2 | 3.5 | 331.7 |
| 638 Solana weights | 19.0 | 52.2 | 8.3 | 46.3 | 9.4 | 76.4 |

## What changes the result

A one-block checkpoint needs one WAN decision for each source block. Eight-block checkpoints share that work across eight blocks and introduce a batch-fill wait. The hard latency therefore depends on both checkpoint cadence and how quickly the source produces blocks.

On the equal-stake map at 20 ms, the eight-block checkpoint delivered 4.99× the stock hard-finalized block rate during the measurement window. Median client hard latency was 562.7 ms for stock and 417.2 ms for the eight-block checkpoint. The change in outstanding blocks across individual seed windows was -8.

On the equal-stake map at 20 ms, the LAN produced 48.5 blocks/s. One-block checkpoints finalized 16.9 blocks/s during that window, versus 50.0 with eight-block checkpoints. The change in outstanding blocks with one-block checkpoints was +164 to +168. Its client hard p50 was 2,500.0 ms in the 128-block run and 9,561.7 ms over 512 blocks.

On the Solana-weighted map at 20 ms, the eight-block checkpoint delivered 1.78× the stock hard-finalized block rate during the measurement window. Median client hard latency was 122.1 ms for stock and 200.0 ms for the eight-block checkpoint. The change in outstanding blocks across individual seed windows was +0 to +8.

On the Solana-weighted map at 20 ms, the LAN produced 48.6 blocks/s. One-block checkpoints finalized 47.5 blocks/s during that window, versus 48.0 with eight-block checkpoints. The change in outstanding blocks with one-block checkpoints was +0 to +9. Its client hard p50 was 173.4 ms in the 128-block run and 195.0 ms over 512 blocks.

A zero-duration slot also gives zero modeled replay CPU. The remaining times include shred serialization, propagation, leader handoff, Votor votes, proof delivery and any outstanding work. Each step still uses its configured link and queue.

### Replay sensitivity at a 20 ms slot

The entries are continuous client hard p50 milliseconds for the eight-block checkpoint, with 128 source blocks per seed. The isolated rows and the full slot sweep for every replay budget are in the summary CSV.

| Map | 0% replay | 25% replay | 50% replay |
|---|---:|---:|---:|
| 504 equal stake | 416.5 | 423.4 | 429.8 |
| 638 Solana weights | 175.9 | 183.9 | 190.9 |

### Event clock check

At a 0.5 ms slot, rounding delivery to coarse ticks changed both the order of queued events and which tagged sends fell inside the sampling window. This control fixes the 504-validator map, seed 307, 128 source blocks, 25% replay and an eight-block checkpoint.

| Event resolution | Client samples | Hard p50 ms |
|---|---:|---:|
| 10 µs | 11 | 706.6 |
| 1 µs | 11 | 706.6 |
| 1 ns, used throughout the sweep | 11 | 706.5 |

[Method and reproduction commands](METHOD.md) · [All quantiles, counts and service rates](summary.csv) · [Shared 10 Gbit/s site control](site.csv) · [Seed variation and outstanding prefix](seeds.csv) · [Raw client and block events](trials.zip) · [Four-pair event trace](smoke.zip) · [Clock resolution control](precision.csv)
