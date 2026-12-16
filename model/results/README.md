# Alpenglow and Collision event-model results

**Baseline** is the single-committee extension of [Quentin Kniep’s latency simulator](../STOCK.md). Upstream times one slot. All continuous results use the added schedule, replay and client delivery model. Collision uses two committees, each as large as the baseline. The two modes share one LAN stream during continuous production.

The tables show pooled client p50 in milliseconds and unique hard-finalized application blocks/s during each mode’s middle half of production. Each setting uses three seeded rosters, 512 source blocks per seed and 25% replay. A dagger marks a growing outstanding count in at least two seeds. A delivery rate can exceed the production rate for a finite window when previously produced blocks receive their proofs. The summary also gives rates for an identical post-start wall-clock interval where one exists. [Shared 10 Gbit/s site control](site.csv)

The observer’s client return leg is 0.5 ms on the LAN. For the baseline and WAN it is 1.000 ms on the equal-stake map and 3.192 ms on the Solana-weighted map. Baseline soft is a modeled signed leader response. Collision soft is the LAN quorum response. Both return application data to the same subscribing client. During sustained production both Collision modes share the same LAN soft receipts. Baseline hard and Collision hard require a modeled quorum proof. Each LAN replica pushes its complete certified block to its WAN partner, which begins replay once the block and parent state are available. [Method](METHOD.md)

## 504 equal-stake validators per tier

| Slot ms | Baseline soft ms | Collision soft ms | Baseline hard ms | One-block hard ms | Eight-block hard ms | Baseline blocks/s | One-block blocks/s | Eight-block blocks/s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 200 | 295.1 | 118.5 | 643.6 | 578.4 | 1,257.5 | 3.9 | 4.9 | 4.9 |
| 100 | 258.8 | 61.6 | 603.4 | 525.3 | 820.0 | 6.3 | 9.8 | 9.8 |
| 50 | 271.6 | 33.1 | 612.4 | 2,082.4† | 601.2 | 8.2 | 17.4 | 19.8 |
| 20 | 302.1 | 16.1 | 641.1 | 9,656.9† | 483.5 | 10.0 | 17.1 | 49.4 |
| 10 | 315.2 | 10.3 | 655.9 | 12,269.7† | 471.7 | 10.7 | 18.4 | 92.3 |
| 1 | 331.7 | 6.8 | 672.8 | 14,555.5† | 1,617.3† | 11.4 | 16.9 | 112.5 |
| 0.5 | 333.4 | 8.2 | 674.2 | 14,588.1† | 1,651.2† | 11.4 | 15.2 | 97.0 |
| 0 | 334.9 | 8.5 | 675.8 | 14,606.0† | 1,667.3† | 11.4 | 12.5 | 99.7 |

## 638 Solana-weighted validators per tier

| Slot ms | Baseline soft ms | Collision soft ms | Baseline hard ms | One-block hard ms | Eight-block hard ms | Baseline blocks/s | One-block blocks/s | Eight-block blocks/s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 200 | 168.2 | 126.5 | 212.3 | 251.2 | 1,015.8 | 4.5 | 4.9 | 4.9 |
| 100 | 105.0 | 69.5 | 143.2 | 159.2 | 578.3 | 8.5 | 9.8 | 9.7 |
| 50 | 77.8 | 41.1 | 113.3 | 119.8 | 359.3 | 14.8 | 19.5 | 19.6 |
| 20 | 97.0 | 23.9 | 127.3 | 229.7 | 213.4 | 26.9 | 47.1 | 47.9 |
| 10 | 105.6 | 19.5 | 136.1 | 1,817.4† | 180.5 | 36.5 | 59.5 | 91.1 |
| 1 | 132.3 | 277.3 | 162.5 | 2,328.0† | 355.3 | 43.8 | 60.4 | 104.3 |
| 0.5 | 133.7 | 280.6 | 164.6 | 2,331.8† | 358.4 | 43.8 | 60.5 | 104.3 |
| 0 | 135.5 | 283.9 | 166.5 | 2,333.9† | 361.8 | 43.9 | 60.5 | 104.4 |

## Isolated client at zero blocktime

A client submits to an idle system. Production time and replay CPU are both zero. The eight-block checkpoint covers the tagged send in its first block. These p50 milliseconds still include network service and proof delivery. Each cell uses 48 observations.

| Map | Baseline soft | Baseline hard | One-block soft | One-block hard | Eight-block soft | Eight-block hard |
|---|---:|---:|---:|---:|---:|---:|
| 504 equal stake | 146.1 | 502.4 | 4.5 | 388.5 | 4.5 | 399.7 |
| 638 Solana weights | 20.2 | 57.6 | 12.6 | 54.3 | 12.6 | 117.8 |

## What changes the result

A one-block checkpoint needs one WAN decision for each source block. Eight-block checkpoints share that work across eight blocks and introduce a batch-fill wait. The hard latency therefore depends on both checkpoint cadence and how quickly the source produces blocks.

On the equal-stake map at 20 ms, the eight-block checkpoint delivered 4.93× the baseline hard-finalized block rate during the measurement window. Median client hard latency was 641.1 ms for the baseline and 483.5 ms for the eight-block checkpoint. The change in outstanding blocks across individual seed windows was -16 to +0.

On the equal-stake map at 20 ms, the LAN produced 48.4 blocks/s. One-block checkpoints finalized 17.1 blocks/s during that window, versus 49.4 with eight-block checkpoints. The change in outstanding blocks with one-block checkpoints was +164 to +168. Its client hard p50 was 2,576.4 ms in the 128-block run and 9,656.9 ms over 512 blocks.

On the Solana-weighted map at 20 ms, the eight-block checkpoint delivered 1.78× the baseline hard-finalized block rate during the measurement window. Median client hard latency was 127.3 ms for the baseline and 213.4 ms for the eight-block checkpoint. The change in outstanding blocks across individual seed windows was +0 to +8.

On the Solana-weighted map at 20 ms, the LAN produced 48.4 blocks/s. One-block checkpoints finalized 47.1 blocks/s during that window, versus 47.9 with eight-block checkpoints. The change in outstanding blocks with one-block checkpoints was +3 to +10. Its client hard p50 was 221.3 ms in the 128-block run and 229.7 ms over 512 blocks.

A zero-duration slot also gives zero modeled replay CPU. The remaining times include shred serialization, propagation, leader handoff, Votor votes, proof delivery and any outstanding work. Each step still uses its configured link and queue.

### Replay sensitivity at a 20 ms slot

The entries are continuous client hard p50 milliseconds for the eight-block checkpoint, with 128 source blocks per seed. The isolated rows and the full slot sweep for every replay budget are in the summary CSV.

| Map | 0% replay | 25% replay | 50% replay |
|---|---:|---:|---:|
| 504 equal stake | 483.2 | 488.4 | 497.1 |
| 638 Solana weights | 190.6 | 195.4 | 203.8 |

### Event clock check

At a 0.5 ms slot, this control rounds event queue deadlines to coarser ticks. The per-validator calculations inside each matrix retain nanosecond precision. We fix the 504-validator map, seed 307, 128 source blocks, 25% replay and an eight-block checkpoint.

| Event resolution | Client samples | Hard p50 ms |
|---|---:|---:|
| 10 µs | 22 | 721.5 |
| 1 µs | 22 | 721.4 |
| 1 ns, used throughout the sweep | 22 | 721.4 |

[Method and reproduction commands](METHOD.md) · [All quantiles, counts and service rates](summary.csv) · [Shared 10 Gbit/s site control](site.csv) · [Seed variation and outstanding prefix](seeds.csv) · [Raw client and block events](trials.zip) · [Four-pair event trace](smoke.zip) · [Clock resolution control](precision.csv)
