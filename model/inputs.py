# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Unpack the frozen rosters, link matrices and upstream Rotor draws for one trial."""
import gzip
import hashlib
import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent
INDEX = json.loads((ROOT / "inputs/index.json").read_text())

BINARY = ROOT / "target/release/alpenglow-model"

def load_inputs(name, seed):
    key = f"{name}-{seed}"
    info = INDEX[key]
    base = ROOT / "target/inputs" / key
    base.mkdir(parents=True, exist_ok=True)
    for filename, digest in info["sha256"].items():
        path = base / filename
        if path.exists() and hashlib.sha256(path.read_bytes()).hexdigest() == digest:
            continue
        raw = gzip.decompress((ROOT / "inputs" / key / (filename + ".gz")).read_bytes())
        if hashlib.sha256(raw).hexdigest() != digest:
            raise ValueError(f"bad input checksum for {key}/{filename}")
        tmp = path.with_suffix(f".{os.getpid()}.tmp")
        tmp.write_bytes(raw)
        tmp.replace(path)
    return base, info["n"], info["observer"], base / "draws"


def model_command(inputs, role, submissions, output, *, blocks, slot_ns=20_000_000,
                  replay_pct=25, batch=1, tick_ns=1, offset=0, pairs="-", detail=False,
                  binary=BINARY, weights=None, return_ns=None):
    """Translate named trial parameters into the executable's positional arguments."""
    base, count, observer, draws = inputs
    args = [binary, role, count, observer, slot_ns, replay_pct, batch, blocks, tick_ns]
    if return_ns is not None:
        args.append(return_ns)
    args.extend([weights or base / "weights.txt", base / "matrix.bin", draws, offset,
                 submissions, output, pairs, int(detail)])
    return list(map(str, args))


if __name__ == "__main__":
    import sys
    base, n, obs, _ = load_inputs(sys.argv[1], int(sys.argv[2]))
    print(base, n, obs)
