# Changes from the pinned reference

The base is Quentin Kniep’s Alpenglow at `9e5a804c61c02f20a16a3810a13394f4b6b4dcfe`. The porting source is the audited model at `b6260666c4a2977a91a38b5d3ffe81853a9ab95c`.

| Branch | Change | Where to review |
| --- | --- | --- |
| `baseline-alpenglow` | Retain the quorum-crossing vote when the native pool assembles its certificate. This repair has its own commit, `572c232`. | `src/consensus/pool/slot_state.rs` |
| `baseline-alpenglow` | Port the stable event queue and the modeled honest-chain voting, proof, stake and sender-bandwidth rules. | `model/src/clock.rs`, `model/src/consensus.rs` |
| `baseline-alpenglow` | Port the consecutive four-slot leader windows, pipelined streaming groups, local replay and modeled leader receipt. Import the exact same seeded geographic inputs and Rotor draws. | `model/src/source.rs`, `model/inputs/` |
| `collision-alpenglow` | Add a co-located LAN with the same roster and stake. Model one complete certified upload from each LAN validator to its paired WAN validator, with an optional shared site limit. | `model/src/checkpoint.rs` |
| `collision-alpenglow` | Replay immediately on authenticated whole-block and parent availability. Vote on one- or eight-block prefix commitments and include the covered blocks and evidence in the subscriber’s hard receipt. | `model/src/checkpoint.rs`, `model/src/source.rs` |
| `collision-alpenglow` | Use the original Python experiment and reporting code with the Rust executable. Retain per-trial receipts and block events for direct comparison. | `model/streaming.py`, `model/results/` |

The C++ model already contained the production schedule, streaming groups, link queues, optimistic handoffs and Collision dissemination strategy. Those are translations in this repository. Type sizes, event ordering, stake thresholds, sender reservations, receipt contents and measurement windows are part of the comparison contract.

Run `git diff baseline-alpenglow..collision-alpenglow -- model/src` to review the two-tier changes alone. The common voting and clock files are identical on both branches.
