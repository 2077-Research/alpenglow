# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Check the continuous stock path against the observable handoff and replay gates."""
import csv
from pathlib import Path
import subprocess
import tempfile

from inputs import BINARY, load_inputs


def records(path):
    with path.open() as stream:
        return [{k: int(v) for k, v in row.items()} for row in csv.DictReader(stream)]


def check_stock(folder, slot_ns):
    blocks = records(folder / "blocks.csv")
    nodes = {(r["slot"],r["node"]):r for r in records(folder / "replicas.csv")}
    for h,b in enumerate(blocks):
        leader = b["leader"]
        start = 0 if h == 0 else blocks[h-1]["seal_ns"]
        evidence = 0
        if h and h % 4 == 0:
            parent = nodes[h-1,leader]
            start = max(start, parent["executed_ns"])
            evidence = parent["notar_ns"]
        assert b["start_ns"] == start
        assert b["seal_ns"] == max(start + slot_ns, evidence)
        assert b["seal_ns"] <= b["soft_ns"]
        assert b["executed_ns"] <= b["final_ns"] <= b["receipt_ns"]
        for v in range(4):
            node = nodes[h,v]
            assert b["seal_ns"] <= node["executed_ns"] <= node["vote_ns"] <= node["final_ns"]
            if h:
                parent = nodes[h-1,v]
                assert node["executed_ns"] >= parent["executed_ns"]
                assert node["vote_ns"] >= parent["notar_ns" if h % 4 == 0 else "vote_ns"]


def check_wire(path, tmp):
    # Four validators. Each of four slices has 64 direct sends and four copies per relay.
    for sends, shred in [(4, 307), (248, 551), (512, 815), (960, 1263), (1020, 1323)]:
        for nominal in (False, True):
            out = Path(tmp) / f"bytes-{sends}-{nominal}"
            args = [BINARY, "--fixture", path, "--output", out, "--sends-per-block", str(sends)]
            if nominal:
                args.append("--nominal-consensus")
            subprocess.run(args, check=True)
            block = 128 * sends + 76
            votes, cert, proof = (384, 448, 448) if nominal else (272, 176, 320)
            data = 4 * 64 * 5 * shred
            consensus = 4 * 4 * (votes + 2 * cert)
            receipts = 2 * block + 136 + proof
            assert records(out / "stock/blocks.csv")[0]["bytes"] == data + consensus + receipts


def main():
    path, _, observer, _ = load_inputs("smoke",307)
    with tempfile.TemporaryDirectory() as tmp:
        check_wire(path, tmp)
        for duration in (0,20_000_000,400_000_000):
            out=Path(tmp)/str(duration)
            cmd=[BINARY,"--fixture",path,"--output",out,"--detail","--observer",str(observer),
                 "--slot-ns",str(duration),"--blocks","16"]
            subprocess.run(cmd,check=True)
            check_stock(out/"stock",duration)
            for flag, value, error in [("--offset","3","multiple of four"),("--observer","4","invalid dimensions"),
                                       ("--sends-per-block","5","multiple of 4"),
                                       ("--sends-per-block","1024","multiple of 4"),
                                       ("--tick-ns","0","invalid dimensions"),(None,None,"already exists")]:
                bad = cmd.copy()
                if flag in bad:
                    bad[bad.index(flag)+1] = value
                elif flag:
                    bad.extend([flag,value])
                run = subprocess.run(bad,capture_output=True,text=True)
                assert run.returncode != 0 and error in run.stderr, run.stderr
    print("Stock handoff, execution, voting and receipt checks passed")


if __name__=="__main__":
    main()
