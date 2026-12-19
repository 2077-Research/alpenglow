# Vote timing and serialized sizes

## One broadcast, two thresholds

[SIMD-0326](https://github.com/solana-foundation/solana-improvement-documents/blob/main/proposals/0326-alpenglow.md) specifies two thresholds on notarization votes for a block, 60% for notarization and 80% for fast finalization. [Alpenglow’s validator](../src/consensus/pool/slot_state.rs) uses the same notarization vote set. Agave at `a6fda88` checks [both certificates against one accumulator](https://github.com/anza-xyz/agave/blob/a6fda88f0e8bf06a3a7756d138471a4cff74be6a/votor/src/consensus_pool/vote_pool.rs) and verifies [the same signed vote payload](https://github.com/anza-xyz/agave/blob/a6fda88f0e8bf06a3a7756d138471a4cff74be6a/votor-messages/src/unverified_vote_message.rs). Its [thresholds](https://github.com/anza-xyz/agave/blob/a6fda88f0e8bf06a3a7756d138471a4cff74be6a/votor-messages/src/certificate.rs) are 60% and 80%.

The [original analytical simulator](https://github.com/qkniep/alpenglow/blob/98fa4f852e0bf0ba3d1fd4f1055df39fb8e5eabf/src/bin/simulations/alpenglow/latency.rs) calls the broadcasting threshold function twice. With finite bandwidth the second reservation can sit behind certificate traffic. The corrected simulator records each sender’s actual start time once. Both thresholds use that row and still count each validator at most once per recipient. Finalize votes, the 60% slow threshold and certificate broadcasts remain distinct. No signature checks or validator voting rules change.

In the five-validator regression the first recipient receives the third vote at 3 seconds plus link delay and the fourth at 4 seconds plus link delay. Each sender takes a full second per copy to make contention visible. The old code reported 20.667 seconds plus link delay for the fourth vote. The same test passes on the patched parent. The deliberately slow test links do not enter the sweep.

## Wire audit

The [serializer regression](../src/consensus/cert.rs) serializes concrete signed votes and certificates inside the same `ConsensusMessage` envelope as the network. Both the study revision and upstream `98fa4f8` produced these byte counts excluding IP and transport headers.

| Message | 504 validators | 638 validators |
|---|---:|---:|
| Notarization vote | 152 | 152 |
| Finalize vote | 120 | 120 |
| Notarization or fast certificate | 232 | 248 |
| Finalize certificate | 200 | 216 |
| Notarization fallback certificate | 234 | 250 |
| Notarization plus finalize proofs | 432 | 464 |

The measured profile uses the two vote sizes and a signer bitmap of eight bytes per 64 validators, rounded up. The upstream model merges locally fast and slow outcomes into one certificate broadcast stage. We charge that broadcast at the fast certificate size, up to 32 bytes more than a finalize certificate. For full-block transfer and receipt we budget for both slow proofs even on a fast outcome. The nominal control retains 192 bytes per vote and 448 bytes per certificate or delivered proof. Neither profile charges signature CPU or packet loss.

Application sends are synthetic 128-byte positions. Four slices each carry a nine-byte serialized header and one also carries a 40-byte parent. Regular Reed–Solomon padding rounds each slice to the next 64-byte boundary before splitting it into 32 data shreds. Each serialized shred adds 301 bytes of overhead. The upstream 1,024-byte constant limits fragment data. It does not include that overhead.

| Sends per block | Application data | Serialized slice payloads combined | Bytes per shred |
|---:|---:|---:|---:|
| 248 | 31 KiB | 31,820 | 551 |
| 512 | 64 KiB | 65,612 | 815 |
| 960 | 120 KiB | 122,956 | 1,263 |

The study still models the signed leader promise at 136 bytes and the WAN commitment at 192 bytes. These are estimates for study-specific messages. The study does not serialize real transactions.

## Reproduce

```bash
cargo test --locked --features cli,simulations --lib study_wire_sizes -- --nocapture
cargo test --locked --features cli,simulations --bin simulations notarization_and_fast_finality_share_one_broadcast
```

The second test uses the parent repository’s ping fixture from `./download_data.sh`. For a full comparison run the following from a checkout with the study history, after building the current release binary.

```bash
base=$(mktemp -d)
git archive 51d1ca3 Cargo.toml Cargo.lock README.md .cargo src benches | tar -x -C "$base"
(cd "$base" && cargo build --release --locked --features cli,simulations --bin simulations)
python3 -B model/check_upstream.py --original "$base/target/release/simulations"
```

The 21 one-slot cases contain 72,030 original timestamps. All 30,870 through notarization are identical. The remaining 41,160 are earlier with the correction. These checks use original message sizing on both paths and do not establish full protocol safety or multi-slot parity.

Holding the original single-slot parameters constant isolates the vote correction. Pooling the final event at each validator across nine draws per map gives the following medians. They exclude client traffic and are unweighted across observers.

| Map | Validator observations | Original ms | Corrected ms |
|---|---:|---:|---:|
| 504 equal stake | 4,536 | 461.3930 | 384.6615 |
| 638 Solana weights | 5,742 | 66.5655 | 66.4891 |
