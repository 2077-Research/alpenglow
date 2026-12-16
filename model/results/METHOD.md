# Reproducing the experiment

These are simulated client latencies and source-block delivery rates. The [extended baseline](../STOCK.md) and [Collision](../CHANGES.md) call the Rust Alpenglow latency stages. The one-slot export is the upstream control. The previous independent model and its results remain in Git at `25311a1`. Its wire assumptions and scheduling differ, so this series supersedes that comparison.

## Run

Use the Rust and Python versions in [run.json](run.json). The script uses offline Cargo with locked dependencies. On a new checkout, populate the dependency cache once with `cargo fetch --locked`. The study includes all route, stake and draw fixtures.

```bash
WORKERS=10 bash model/reproduce.sh
python3 -B model/plot_results.py
```

The second command requires Matplotlib. To check the archived evidence without a Rust build, run the following from the repository root.

```bash
(cd model/results && sha256sum -c checksums.sha256)
python3 -B model/check_results.py
```

[reproduce.sh](../reproduce.sh) lists every sweep and control command. [check_upstream.py](../check_upstream.py) compares 21 original one-slot timing matrices. [check_isolation.py](../check_isolation.py) compares 16 heights on each map with and without Collision, and accepts a second baseline binary for a cross-branch check. The [heap control](clock-check.txt) changes only the calendar implementation. The [repeat](repeat.txt) reruns a 512-block case in a fresh directory. [Verification](verification.txt) recomputes the pooled results from the raw observations.

## Data and timing

* Each source block has four 32-of-64 Rotor slices. Using upstream’s 1,024-byte shred unit gives a 128 KiB data budget and 256 KiB of coded shreds before forwarding. There are 248 synthetic send positions per block, 62 per slice. Upstream vote and certificate sizes are 192 and 448 bytes. The earlier independent model used smaller shreds and a 31 KiB payload.
* The baseline uses one geographic committee. Collision adds an equally sized co-located committee. All share the roster, stake, leader and relay draws. Frozen links include measured RTTs and proxies, documented for [504 validators](../inputs/diverse/coverage.json) and [638 validators](../inputs/solana/coverage.json).
* The Düsseldorf subscriber uses 0.5 ms LAN access. Geographic access also includes the leader or observer’s one-way route. The observer return leg is 1.000 ms on the equal-stake map and 3.192 ms on the Solana-weighted map. Sender serialization applies to the entire response.
* The [driver](../streaming.py) tags one send at a seeded random instant per 5 ms interval against a fixed full-block background. Tags occupy existing positions. They are joined to simulated slice deadlines after the run. Client fanout charges 1,024 ns per recipient in index order. A tag can enter the next eligible slice on reaching its leader. Idle trials start production when the tag arrives. Latency runs from submission to receipt. A leader promise and a LAN quorum proof give different guarantees.
* The scheduler processes **matrix events**, preserving per-validator arrival times. Earlier reservations take priority even when another stage later requests an overlapping interval. This makes contention an approximation. The same queue drives both tiers with no file handoff. CPU work for signatures, real application execution, malicious behavior, packet loss and retransmission are outside the experiment.
* Slots span 200, 100, 50, 20, 10, 1, 0.5 and 0 ms. The comparison uses three seeds, 512 heights each and 25% replay. Controls use 128 heights with replay at 0%, 25% and 50%, or 16 idle placements per seed. Zero slots also remove replay CPU. The [clock control](precision.csv) varies event rounding. The [site control](site.csv) adds one shared 10 Gbit/s upload link to the default independent links.

## Reading the tables

Headline latency pools tags submitted between the first and third quartile seal times in each trial and follows their receipts through drain. Percentiles use nearest rank. Hard throughput counts each source height once, by its receipt in the same production window, divided by elapsed simulated seconds pooled across seeds. A batch may deliver earlier production within that window. Finalizing a backlog can temporarily raise the rate above production.

[summary.csv](summary.csv) also reports a matched clock interval common to all modes where available and the rate between receipt quartiles. [seeds.csv](seeds.csv) gives production and outstanding heights at the start, midpoint and end. A dagger flags growth above the larger of two batches or 5% of production in at least two seeds. An unflagged finite run does not establish sustained capacity. Machine scheduling changes wall-clock runtime only.
