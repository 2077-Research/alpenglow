# Alpenglow and Collision event-model results

**Baseline** is the single-committee extension of [Quentin Kniep’s latency simulator](../STOCK.md). Upstream times one slot. All continuous results use the added schedule, replay and client delivery model. Collision uses two committees, each as large as the baseline. The two modes share one LAN stream during continuous production.

The tables show pooled client p50 in milliseconds and unique hard-finalized application blocks/s during each mode’s middle half of production. Each setting uses three seeds on a fixed roster, 512 source blocks per seed and 25% replay. Blocks have 512 synthetic send positions (64 KiB). The [workload controls](workloads.csv) compare 248, 512 and 960 positions with measured and nominal consensus sizes. [Raw workload trials](workloads.zip) A dagger marks a growing outstanding count in at least two seeds. A delivery rate can exceed the production rate for a finite window when previously produced blocks receive their proofs. The summary also gives rates for an identical post-start wall-clock interval where one exists. [Shared 10 Gbit/s site control](site.csv)

The observer’s client return leg is 0.5 ms on the LAN. For the baseline and WAN it is 1.000 ms on the equal-stake map and 3.192 ms on the Solana-weighted map. Baseline soft is a modeled signed leader response. Collision soft is the LAN quorum response. Both return application data to the same subscribing client. During sustained production both Collision modes share the same LAN soft receipts. Baseline hard and Collision hard require a modeled quorum proof. Each LAN replica pushes its complete certified block to its WAN partner, which begins replay once the block and parent state are available. [Method](METHOD.md)

## 504 equal-stake validators per tier

| Slot ms | Baseline soft ms | Collision soft ms | Baseline hard ms | One-block hard ms | Eight-block hard ms | Baseline blocks/s | One-block blocks/s | Eight-block blocks/s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 200 | 294.8 | 117.8 | 566.7 | 510.9 | 1,192.6 | 3.9 | 4.9 | 4.9 |
| 100 | 258.5 | 60.8 | 527.3 | 457.7 | 755.3 | 6.3 | 9.8 | 9.8 |
| 50 | 271.6 | 32.2 | 536.4 | 1,971.6† | 536.6 | 8.2 | 17.5 | 19.6 |
| 20 | 301.7 | 15.0 | 563.6 | 9,548.2† | 418.1 | 10.0 | 16.9 | 50.0 |
| 10 | 315.3 | 9.2 | 578.7 | 12,086.7† | 406.0 | 10.7 | 17.9 | 92.5 |
| 1 | 331.5 | 4.7 | 594.7 | 14,485.6† | 1,634.6† | 11.3 | 14.4 | 115.3 |
| 0.5 | 332.3 | 5.4 | 595.8 | 14,556.6† | 1,702.9† | 11.3 | 13.5 | 108.3 |
| 0 | 333.6 | 6.2 | 597.2 | 14,640.5† | 1,720.1† | 11.3 | 14.2 | 103.8 |

## 638 Solana-weighted validators per tier

| Slot ms | Baseline soft ms | Collision soft ms | Baseline hard ms | One-block hard ms | Eight-block hard ms | Baseline blocks/s | One-block blocks/s | Eight-block blocks/s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 200 | 167.8 | 121.8 | 210.6 | 248.0 | 1,007.3 | 4.6 | 4.9 | 4.9 |
| 100 | 104.6 | 65.0 | 141.1 | 156.2 | 570.7 | 8.5 | 9.8 | 9.7 |
| 50 | 77.7 | 36.2 | 111.4 | 113.2 | 351.0 | 14.8 | 19.5 | 19.4 |
| 20 | 96.6 | 19.1 | 124.9 | 196.7 | 206.4 | 27.1 | 46.6 | 48.0 |
| 10 | 104.1 | 13.4 | 133.8 | 1,430.2† | 169.2 | 36.9 | 66.1 | 93.4 |
| 1 | 123.7 | 102.1 | 153.0 | 3,021.9† | 224.1† | 47.5 | 68.0 | 192.0 |
| 0.5 | 125.2 | 102.5 | 154.3 | 3,021.9† | 227.9† | 47.7 | 67.9 | 191.8 |
| 0 | 126.7 | 102.3 | 155.2 | 3,022.3† | 227.7† | 47.8 | 68.2 | 191.7 |

## Isolated client at zero blocktime

A client submits to an idle system. Production time and replay CPU are both zero. The eight-block checkpoint covers the tagged send in its first block. These p50 milliseconds still include network service and proof delivery. Each cell uses 48 observations.

| Map | Baseline soft | Baseline hard | One-block soft | One-block hard | Eight-block soft | Eight-block hard |
|---|---:|---:|---:|---:|---:|---:|
| 504 equal stake | 146.0 | 424.5 | 3.6 | 327.1 | 3.6 | 334.5 |
| 638 Solana weights | 19.6 | 55.7 | 7.8 | 52.8 | 7.8 | 80.6 |

## What changes the result

A one-block checkpoint needs one WAN decision for each source block. Eight-block checkpoints share that work across eight blocks and introduce a batch-fill wait. The hard latency therefore depends on both checkpoint cadence and how quickly the source produces blocks.

On the equal-stake map at 20 ms, the eight-block checkpoint delivered 4.99× the baseline hard-finalized block rate during the measurement window. Median client hard latency was 563.6 ms for the baseline and 418.1 ms for the eight-block checkpoint. The change in outstanding blocks across individual seed windows was -8.

On the equal-stake map at 20 ms, the LAN produced 48.5 blocks/s. One-block checkpoints finalized 16.9 blocks/s during that window, versus 50.0 with eight-block checkpoints. The change in outstanding blocks with one-block checkpoints was +164 to +168. Its client hard p50 was 2,497.7 ms in the 128-block run and 9,548.2 ms over 512 blocks.

On the Solana-weighted map at 20 ms, the eight-block checkpoint delivered 1.77× the baseline hard-finalized block rate during the measurement window. Median client hard latency was 124.9 ms for the baseline and 206.4 ms for the eight-block checkpoint. The change in outstanding blocks across individual seed windows was +0 to +8.

On the Solana-weighted map at 20 ms, the LAN produced 48.5 blocks/s. One-block checkpoints finalized 46.6 blocks/s during that window, versus 48.0 with eight-block checkpoints. The change in outstanding blocks with one-block checkpoints was +8 to +13. Its client hard p50 was 183.4 ms in the 128-block run and 196.7 ms over 512 blocks.

A zero-duration slot also gives zero modeled replay CPU. The remaining times include shred serialization, propagation, leader handoff, Votor votes, proof delivery and any outstanding work. Each step still uses its configured link and queue.

### Replay sensitivity at a 20 ms slot

The entries are continuous client hard p50 milliseconds for the eight-block checkpoint, with 128 source blocks per seed. The isolated rows and the full slot sweep for every replay budget are in the summary CSV.

| Map | 0% replay | 25% replay | 50% replay |
|---|---:|---:|---:|
| 504 equal stake | 417.0 | 422.4 | 431.8 |
| 638 Solana weights | 182.9 | 190.3 | 197.8 |

### Event clock check

At a 0.5 ms slot, this control rounds event queue deadlines to coarser ticks. The per-validator calculations inside each matrix retain nanosecond precision. We fix the 504-validator map, seed 307, 128 source blocks, 25% replay and an eight-block checkpoint.

| Event resolution | Client samples | Hard p50 ms |
|---|---:|---:|
| 10 µs | 15 | 692.3 |
| 1 µs | 15 | 692.3 |
| 1 ns, used throughout the sweep | 15 | 692.3 |

[Method and reproduction commands](METHOD.md) · [All quantiles, counts and service rates](summary.csv) · [Shared 10 Gbit/s site control](site.csv) · [Seed variation and outstanding prefix](seeds.csv) · [Raw client and block events](trials.zip) · [Four-pair event trace](smoke.zip) · [Clock resolution control](precision.csv)
