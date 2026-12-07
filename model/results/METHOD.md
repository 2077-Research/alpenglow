# Experiment

The Rust executable uses the original slot deadline for source handoffs. It derives its other scheduling rules from the audited C++ model at `b6260666c4a2977a91a38b5d3ffe81853a9ab95c`. Validator time is simulated. Votes carry stake and modeled wire sizes. The model measures the arrival of sufficient evidence and its source preimage at a subscriber. It assumes honest validators and reliable delivery. It does not execute application code, run validator processes or charge CPU time for signatures.

Each source block contains 248 synthetic sends, split into four groups of 62. Each group uses 32 data and 32 coding shreds of 551 modeled wire bytes. The reference implementation generated the frozen leaders and relays. The producer streams groups during its slot. A new leader can start with the previous block’s replayed state. The first three groups stream from that start. Stock and Collision LAN release the final group at the later of the slot’s original deadline and the incoming leader’s receipt of matching parent evidence. The WAN proposes a checkpoint as soon as its existing replay and consensus conditions permit. All modes charge sender serialization across successive slots. The default rate is 10 Gbit/s times the validator’s stake relative to average, with a 1 Gbit/s floor. The previous ready leader window supplies the starting parent.

Stock uses one geographic committee. Collision pairs an equally sized LAN committee with the WAN committee. Each LAN node uploads the complete certified block to its partner immediately after it has the evidence. The normal experiment gives each sender its own uplink. A separate run imposes a shared 10 Gbit/s site uplink. WAN replicas begin replay after the full authenticated block arrives and the preceding state is ready. One- and eight-block commitments are 192 bytes. WAN voting uses the same modeled stake rules and never builds a second application block.

Stock soft is a leader's signed inclusion promise. Collision soft is the LAN quorum receipt. Hard requires fast evidence or a matching notarization and final certificate, including authenticated lineage for earlier source blocks. Each response includes its modeled proof and application preimage. The subscriber is in Düsseldorf. The geographic inputs include measured RTTs and explicitly identified historical proxies. LAN propagation between distinct nodes is 0.5 ms. The LAN observer returns its receipt over a 0.5 ms client link. Stock and WAN observers use 0.5 ms plus their one-way geographic link to the client. This totals 1.000 ms on the equal-stake map and 3.192 ms on the Solana-weighted map for every seed. The benchmark derives these values from the frozen routes. The optional CLI argument `RECEIPT_RETURN_NS` overrides only the observer return leg.

In each WAN `blocks.csv` row, `executed_ns` is the observer’s replay completion for the last source block in that checkpoint. `checkpoint_ready_ns` is when it has both that state and the checkpoint proposal. In the historical C++ trace, `executed_ns` held this latter timestamp. The throughput and finality tables use source seals and client receipts.

The headline uses three frozen seeds, 512 source heights per seed, 25% replay and slot times of 200, 100, 50, 20, 10, 1, 0.5 and 0 ms. Sensitivity runs use 128 heights and replay budgets of 0%, 25% and 50%. Isolated trials use 16 leader placements per seed. Shorter slots also reduce modeled replay CPU. At zero the network still charges bytes and propagation. Tagged submissions sample a fixed background of full blocks. Throughput counts unique source heights receiving a hard receipt during the middle half of production. The seed table also gives identical-clock windows, queue growth and empty common intervals. Growth in the outstanding prefix means that a longer observation window is needed to establish sustained capacity.

Run the full experiment with `bash model/reproduce.sh` from the repository root. The individual sweep commands are below. This rerun used `WORKERS=12`. The [run manifest](run.json) records the executable hash, input revision, compiler, machine, and commands used for these results.

```bash
cargo build --release --locked --manifest-path model/Cargo.toml
python3 -B model/streaming.py smoke
python3 -B model/streaming.py run --workers 12
python3 -B model/streaming.py run --workers 12 --heights 512 --replay 25 --loads stream
python3 -B model/streaming.py run --workers 12 --tick-us 1 --paces 0.5 --replay 25 --seeds 307 --loads stream
python3 -B model/streaming.py run --workers 12 --tick-us 10 --paces 0.5 --replay 25 --seeds 307 --loads stream
MODEL_SITE_BPS=10000000000 python3 -B model/streaming.py run --workers 12 --paces 20 0.5 --heights 512 --replay 25 --loads stream
python3 -B model/stream_report.py pack
python3 -B model/stream_report.py report
python3 -B model/site_report.py pack
python3 -B model/site_report.py
```

The full experiment selects `MODEL_HANDOFF=deadline`. To reproduce the earlier timer restart for a single trial or sweep, set `MODEL_HANDOFF=reference` when running the model or `streaming.py run`. The two rules use separate trial caches. [Previous reference-timer results](https://github.com/2077-Research/alpenglow/tree/9370b786a2d85f276148cdae5c69c024b8fa3054/model/results)

The direct C++ comparison selects the reference timer automatically. Run `python3 -B model/parity.py /path/to/paired-stream`. To reproduce the archived full comparison, run `python3 -B model/compare_results.py /path/to/cpp/results/paired --rust-results /path/to/previous/rust/results` with the reference-timer results directory linked above. The current sweep has its own independent checks. [Direct reference check](parity.json) · [Historical archive comparison](comparison.json) · [Deadline-sweep verification](verification.txt)

The direct executable comparison checks the observer’s WAN replay time against an independent reconstruction from the original LAN deliveries. It compares checkpoint readiness against the historical block timestamp and requires all other block fields, client rows and binary paired uploads to agree. The four-node case also checks every consensus, replay and replica trace.
