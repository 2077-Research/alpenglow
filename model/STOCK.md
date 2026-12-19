# Single-committee baseline

The `stock` trace names the **extended Alpenglow baseline**. Upstream [b3328bd](https://github.com/qkniep/alpenglow/tree/b3328bde927a546e67ac3d6b7f7ab6f3688459de) times one slot per latency trial. It cannot supply a sustained block rate on its own.

## What stays upstream

[51d1ca3](../src/bin/simulations/alpenglow/latency/study.rs) added the fixture adapter and raw timing export. It bypasses the location summary that needs named ping servers. The protocol timing calculations at that commit were unchanged. [check_upstream.py](check_upstream.py) verifies all 30,870 times through notarization against the original capture. With `--original`, it also checks the original seven-row digests and compares every timing before and after the correction. See [the audit](AUDIT.md).

The chain uses the existing [Rotor calculations](../src/bin/simulations/rotor/latency.rs) for direct delivery, forwarding and reconstruction. [Alpenglow’s own latency stages](../src/bin/simulations/alpenglow/latency.rs) compute notarization and both finality paths, using one shared notarization broadcast and a separate finalize vote. The study caches link offsets and selects the same weighted arrival threshold without sorting every row. The native validator pool fix in `572c232` is separate and does not enter these timings.

## What the study adds

1. [The pipeline](../src/bin/simulations/alpenglow/latency/study/pipeline.rs) streams four slices, each with 32 data and 32 coding shreds. The configured send count determines each shred’s serialized size. The leader produces through the slot. Followers replay slices in order with a configurable fraction of the slot as their total cost.
2. Each four-slot window starts after the incoming leader has the parent state. It can stream the first three slices immediately on schedule. Sealing waits for both its original deadline and the matching parent notarization. Within a window the next block opens at seal. Voting requires local execution and the previous vote within a window or parent evidence at a handoff.
3. A [single calendar](../src/bin/simulations/discrete_event_simulator.rs) runs timestamped matrix operations with insertion order for ties. Each operation computes a vector of individual validator times. Operations can book future transmissions. [Sender reservations](../src/bin/simulations/discrete_event_simulator/resources.rs) preserve upstream stage order within an operation. Later operations can fill free gaps, without preempting already booked sends. This differs from packet-by-packet FIFO under contention.
4. At seal the leader queues data and a 136-byte signed promise. The observer sends the data and a proof sized for the slow path after finality. These are modeled bytes and arrival times. Signatures and application code do not run. The network assumes honest participants and reliable links. Bandwidth scales from 10 Gbit/s at average stake with a 1 Gbit/s floor.

[Build and control commands](README.md)
