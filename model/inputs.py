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

BINARY = ROOT.parent / "target/release/simulations"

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


if __name__ == "__main__":
    import sys
    base, n, obs, _ = load_inputs(sys.argv[1], int(sys.argv[2]))
    print(base, n, obs)
