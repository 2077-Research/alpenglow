# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Compare the Rust scheduler with a supplied historical C++ executable."""
import argparse
import filecmp
import hashlib
import json
import os
from pathlib import Path
import struct
import tempfile
import time
from unittest.mock import patch

import streaming
from compare_results import check_wan_blocks, is_wan_block
from inputs import BINARY, ROOT, load_inputs

def compare(reference):
    rows = []
    cases = [("smoke", 307, 64, 1, 20, 0, True),
             ("diverse", 307, 16, 1, 20, 0, False),
             ("solana", 331, 16, 1, 0.5, 0, False),
             ("diverse", 359, 16, 1000, 0, 10_000_000_000, False)]
    for name, seed, heights, tick, slot, site, detail in cases:
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, MODEL_SITE_BPS=str(site), MODEL_HANDOFF="reference"):
            root = Path(tmp)
            submissions = root / "submissions"
            submissions.write_text("".join(f"{i*3000000}\n" for i in range(3000)))
            for variant, binary in [("cpp",reference),("rust",BINARY)]:
                output = root / variant
                output.mkdir()
                start = time.monotonic()
                with patch.object(streaming, "BINARY", binary):
                    inputs = load_inputs(name, seed)
                    def run(role, batch, pairs="-"):
                        return streaming.execute(output, inputs, role, slot,25,batch,heights,0,
                                                 submissions,pairs,detail,tick,receipt_return_ns=0 if variant=="cpp" else None)
                    run("stock", 1)
                    lan = run("lan", 1)
                    for batch in (1,8):
                        run("wan", batch, lan/"pairs.bin")
                rows.append(dict(map=name,seed=seed,heights=heights,slot_ms=slot,tick_ns=tick,
                                 site_bps=site,program=variant,seconds=round(time.monotonic()-start,4)))
            old = root / "cpp"
            new = root / "rust"
            files = sorted(p.relative_to(old) for p in old.rglob("*") if p.is_file())
            assert files == sorted(p.relative_to(new) for p in new.rglob("*") if p.is_file())
            # Reconstruct the observer's serial replay directly from the C++ LAN deliveries.
            _, n, observer, _ = inputs
            pairs = (old/"lan1/pairs.bin").read_bytes()
            ends = []
            previous = 0
            for h in range(heights):
                arrival, = struct.unpack_from("<q", pairs, 16 * (h * n + observer))
                previous = max(previous, arrival) + int(slot * streaming.MS) * 25 // 100
                ends.append(previous)
            updated = []
            for p in files:
                if is_wan_block(p):
                    batch = int(p.parent.name[3:])
                    check_wan_blocks((old/p).read_bytes(), (new/p).read_bytes(), ends[batch-1::batch])
                    updated.append(str(p))
                elif not filecmp.cmp(old/p,new/p,shallow=False):
                    raise ValueError(f"{name}, {slot} ms, {p} differs")
            rows[-1]["identical_files"] = len(files) - len(updated)
            rows[-1]["verified_wan_block_traces"] = updated
            rows[-1]["sha256"] = {str(p):hashlib.sha256((new/p).read_bytes()).hexdigest() for p in files}
    return rows

if __name__ == "__main__":
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("reference", type=Path)
    ap.add_argument("--output",type=Path)
    args=ap.parse_args()
    result=dict(reference_sha256=hashlib.sha256(args.reference.read_bytes()).hexdigest(),
                trials=compare(args.reference.resolve()))
    text=json.dumps(result,indent=2)+"\n"
    if args.output: args.output.write_text(text)
    print(text,end="")
