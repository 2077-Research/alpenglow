# Alpenglow and Collision event-model results

The tables below are the reference-timer run. The corrected original-deadline sweep is being rerun.

These tables come from the Rust port of the audited C++ scheduler. Every source block carries 248 synthetic sends. Soft and hard latency include modeled delivery to the subscriber. [Direct C++/Rust trace check](parity.json) · [Full comparison with the C++ archive](comparison.json)

The tables show pooled client p50 in milliseconds and unique hard-finalized application blocks/s during each mode’s middle half of production. Each setting uses three seeded rosters, 512 source blocks per seed and 25% replay. A dagger marks a growing outstanding count in at least two seeds. A delivery rate can exceed the production rate for a finite window when previously produced blocks receive their proofs. The summary also gives rates for an identical post-start wall-clock interval where one exists. [Shared 10 Gbit/s site control](site.csv)

The observer’s client return leg is 0.5 ms on the LAN. For stock and WAN it is 1.000 ms on the equal-stake map and 3.192 ms on the Solana-weighted map. Stock soft is a modeled signed leader response. Collision soft is the LAN quorum response. Both return application data to the same subscribing client. During sustained production both Collision modes share the same LAN soft receipts. Stock hard and Collision hard require a hash-bound quorum proof. Each LAN replica pushes its complete certified block to its WAN partner, which begins replay once the block and parent state are available. [Method](METHOD.md)

## 504 equal-stake validators per tier

| Slot ms | Stock soft ms | Collision soft ms | Stock hard ms | One-block hard ms | Eight-block hard ms | Stock blocks/s | One-block blocks/s | Eight-block blocks/s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 200 | 313.7 | 117.8 | 583.1 | 510.3 | 1,192.1 | 3.5 | 4.9 | 4.9 |
| 100 | 285.1 | 60.3 | 547.6 | 457.3 | 754.4 | 5.4 | 9.8 | 9.8 |
| 50 | 293.6 | 32.2 | 553.0 | 1,957.0† | 536.3 | 7.5 | 17.4 | 19.5 |
| 20 | 310.4 | 15.0 | 571.6 | 9,533.0† | 418.8 | 9.6 | 17.3 | 49.7 |
| 10 | 319.2 | 9.4 | 582.2 | 12,075.4† | 405.8 | 10.4 | 17.7 | 91.6 |
| 1 | 331.4 | 4.5 | 594.2 | 14,476.2† | 1,621.8† | 11.3 | 17.5 | 111.8 |
| 0.5 | 332.0 | 4.3 | 594.8 | 14,515.9† | 1,729.3† | 11.3 | 10.2 | 81.5 |
| 0 | 333.8 | 6.0 | 596.3 | 14,893.0† | 1,785.3† | 11.3 | 6.4 | 50.8 |

## 638 Solana-weighted validators per tier

| Slot ms | Stock soft ms | Collision soft ms | Stock hard ms | One-block hard ms | Eight-block hard ms | Stock blocks/s | One-block blocks/s | Eight-block blocks/s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 200 | 168.7 | 122.6 | 208.2 | 245.5 | 1,002.3 | 4.5 | 4.9 | 4.9 |
| 100 | 105.4 | 65.6 | 139.0 | 153.4 | 565.2 | 8.4 | 9.8 | 9.7 |
| 50 | 80.0 | 36.8 | 110.4 | 110.6 | 346.0 | 14.5 | 19.4 | 19.5 |
| 20 | 94.9 | 19.6 | 120.6 | 194.2 | 200.0 | 26.0 | 47.0 | 47.7 |
| 10 | 102.4 | 14.1 | 128.4 | 1,324.3† | 165.0 | 35.3 | 64.8 | 92.6 |
| 1 | 121.7 | 128.2 | 151.5 | 2,451.6† | 234.8 | 49.0 | 66.3 | 142.0 |
| 0.5 | 123.7 | 136.3 | 154.0 | 2,460.3† | 239.3 | 49.4 | 65.9 | 142.3 |
| 0 | 125.3 | 146.0 | 155.1 | 2,518.9† | 245.0 | 50.2 | 66.2 | 146.4 |

## Isolated client at zero blocktime

A client submits to an idle system. Production time and replay CPU are both zero. The eight-block checkpoint covers the tagged send in its first block. These p50 milliseconds still include network service and proof delivery. Each cell uses 48 observations.

| Map | Stock soft | Stock hard | One-block soft | One-block hard | Eight-block soft | Eight-block hard |
|---|---:|---:|---:|---:|---:|---:|
| 504 equal stake | 145.9 | 424.3 | 3.5 | 327.2 | 3.5 | 331.7 |
| 638 Solana weights | 19.0 | 52.2 | 8.3 | 46.3 | 9.4 | 76.4 |

## What changes the result

A one-block checkpoint needs one WAN decision for each source block. Eight-block checkpoints share that work across eight blocks and introduce a batch-fill wait. The hard latency therefore depends on both checkpoint cadence and how quickly the source produces blocks.

On the equal-stake map at 20 ms, the eight-block checkpoint delivered 5.20× the stock hard-finalized block rate during the measurement window. Median client hard latency was 571.6 ms for stock and 418.8 ms for the eight-block checkpoint. The change in outstanding blocks across individual seed windows was -8.

On the equal-stake map at 20 ms, the LAN produced 48.2 blocks/s. One-block checkpoints finalized 17.3 blocks/s during that window, versus 49.7 with eight-block checkpoints. The change in outstanding blocks with one-block checkpoints was +164. Its client hard p50 was 2,487.1 ms in the 128-block run and 9,533.0 ms over 512 blocks.

On the Solana-weighted map at 20 ms, the eight-block checkpoint delivered 1.83× the stock hard-finalized block rate during the measurement window. Median client hard latency was 120.6 ms for stock and 200.0 ms for the eight-block checkpoint. The change in outstanding blocks across individual seed windows was +0 to +8.

On the Solana-weighted map at 20 ms, the LAN produced 48.2 blocks/s. One-block checkpoints finalized 47.0 blocks/s during that window, versus 47.7 with eight-block checkpoints. The change in outstanding blocks with one-block checkpoints was +2 to +9. Its client hard p50 was 171.6 ms in the 128-block run and 194.2 ms over 512 blocks.

A zero-duration slot also gives zero modeled replay CPU. The remaining times include shred serialization, propagation, leader handoff, Votor votes, proof delivery and any outstanding work. Each step still uses its configured link and queue.

### Replay sensitivity at a 20 ms slot

The entries are continuous client hard p50 milliseconds for the eight-block checkpoint, with 128 source blocks per seed. The isolated rows and the full slot sweep for every replay budget are in the summary CSV.

| Map | 0% replay | 25% replay | 50% replay |
|---|---:|---:|---:|
| 504 equal stake | 417.0 | 424.2 | 430.2 |
| 638 Solana weights | 176.3 | 183.5 | 191.7 |

### Event clock check

At a 0.5 ms slot, rounding delivery to coarse ticks changed both the order of queued events and which tagged sends fell inside the sampling window. This control fixes the 504-validator map, seed 307, 128 source blocks, 25% replay and an eight-block checkpoint.

| Event resolution | Client samples | Hard p50 ms |
|---|---:|---:|
| 10 µs | 14 | 693.5 |
| 1 µs | 12 | 546.8 |
| 1 ns, used throughout the sweep | 12 | 546.8 |

[Method and reproduction commands](METHOD.md) · [All quantiles, counts and service rates](summary.csv) · [Shared 10 Gbit/s site control](site.csv) · [Seed variation and outstanding prefix](seeds.csv) · [Raw client and block events](trials.zip) · [Four-pair event trace](smoke.zip) · [Clock resolution control](precision.csv)
