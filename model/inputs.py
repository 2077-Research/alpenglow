# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Unpack the frozen rosters, link matrices and upstream Rotor draws for one trial."""
import gzip
import hashlib
import json
import os
from functools import lru_cache
from pathlib import Path

ROOT = Path(__file__).resolve().parent
INDEX = json.loads((ROOT / "inputs/index.json").read_text())

BINARY = ROOT / "target/release/alpenglow-model"
MAPS = ("diverse", "solana")

@lru_cache(None)
def binary_digest():
    return hashlib.sha256(BINARY.read_bytes()).hexdigest()[:16]

def cache():
    if os.environ.get("MODEL_HANDOFF", "deadline") != "deadline":
        raise ValueError("only MODEL_HANDOFF=deadline is supported")
    rate = os.environ.get("MODEL_SITE_BPS", "0")
    if not rate.isascii() or not rate.isdecimal() or int(rate) >= 2**64:
        raise ValueError("MODEL_SITE_BPS must be a nonnegative integer within u64")
    directory = ROOT / "target/study" / binary_digest() / f"site-{int(rate)}"
    directory.mkdir(parents=True, exist_ok=True)
    return directory

@lru_cache(None)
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
