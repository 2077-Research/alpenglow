# Alpenglow event model

[Changes to stock Alpenglow](STOCK.md)

This branch ports the stock path from `harness/consensus.hpp` and `harness/stream.cpp` at model revision `b6260666c4a2977a91a38b5d3ffe81853a9ab95c`. The repository starts at Quentin Kniep’s `9e5a804`. The separate native certificate-assembly fix applies to the upstream reference implementation. The event model represents valid votes and certificates by kind, stake, byte count and arrival time.

The Rust scheduler uses the original four-slot leader windows, four streaming groups of 62 sends, 32-of-64 reconstruction, parent-state replay gates, weighted votes, client routes, finite sender links and stable nanosecond event ordering. The frozen input files contain the reference leader and relay draws. The 504-validator map has equal stake. The 638-validator map uses the Solana epoch 1105 stake distribution. Both use the original measured and proxy link delays.

At a four-slot handoff, production opens after replay of the sealed parent. The first three shred groups stream on schedule. The last group seals once the original slot deadline has elapsed and the incoming leader has matching parent evidence. The default is `MODEL_HANDOFF=deadline`. Set `MODEL_HANDOFF=reference` to reproduce the previous full-timer restart. The historical digest checks select that rule explicitly.

Build and run a stock trial from the repository root.

```bash
cargo build --release --locked --manifest-path model/Cargo.toml
read -r base n observer < <(python3 model/inputs.py diverse 307)
mkdir -p model/target/example
echo 0 > model/target/example/submissions
model/target/release/alpenglow-model stock "$n" "$observer" 20000000 25 1 16 1 \
  "$base/weights.txt" "$base/matrix.bin" "$base/draws" 0 model/target/example/submissions \
  model/target/example - 1
```

The draw offset must start on a four-slot boundary for runs spanning multiple slots. Use a fresh output directory for each trial. The return leg from a geographic observer to the client is 0.5 ms plus its one-way route in `client.bin`: 1.000 ms on the equal-stake map and 3.192 ms on the Solana-weighted map. An explicit optional `RECEIPT_RETURN_NS` after `TICK_NS` overrides this return leg. Leader submission and signed leader response paths use the leader's own route.

The output includes per-block and client receipt timing. The final argument enables replica and consensus traces. The roster sources and link coverage are under `inputs/diverse/` and `inputs/solana/`. Run `python3 -B model/check_stock.py` to reproduce the stock-output digests. The stock comparison in `checks/stock.json` records workstation seconds for identical 16-height C++ and Rust trials. Every emitted file was compared byte for byte, including detailed traces in the four-node control.
