# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Compare original and corrected one-slot stages on the frozen inputs."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
from statistics import median

from inputs import BINARY, INDEX, ROOT, load_inputs


def trace(binary, path, offset, count):
    raw = subprocess.check_output([binary, "--fixture", path, "--offset", str(offset)])
    lines = raw.splitlines(keepends=True)
    if len(lines) != 1 + 7 * count:
        raise ValueError("incomplete one-slot trace")
    return raw, lines


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--original", type=Path, help="fixture adapter built at 51d1ca3")
    args = parser.parse_args()
    checks = ROOT / "checks"
    upstream = json.loads((checks / "upstream.json").read_text())
    prefix = json.loads((checks / "through-notar.json").read_text())
    verified = earlier = 0
    finality = {}
    for key, info in INDEX.items():
        name, seed = key.split("-")
        path, n, _, _ = load_inputs(name, int(seed))
        for offset in (0, 4, 12):
            trial = f"{key}-{offset}"
            _, rows = trace(BINARY, path, offset, n)
            assert digest(b"".join(rows[:1+3*n])) == prefix[trial], trial
            verified += 3*n
            if args.original:
                raw, old = trace(args.original, path, offset, n)
                assert digest(raw) == upstream[trial], trial
                for before, after in zip(old[1:], rows[1:], strict=True):
                    tag, t = before.rsplit(b",", 1)
                    key_after, u = after.rsplit(b",", 1)
                    assert tag == key_after and int(u) <= int(t), (trial, before, after)
                    if tag.startswith(b"final,"):
                        finality.setdefault(name, []).append((int(t), int(u)))
                    earlier += int(u) < int(t)
    print(f"{verified} original block, local notarization and notarization times match")
    if args.original:
        for name, samples in finality.items():
            old, new = (median(values) / 1e6 for values in zip(*samples))
            print(f"{name} final event ({len(samples)} validator observations), median {old:.4f} -> {new:.4f} ms")
        assert earlier > 0
        print(f"{verified // 3 * 7} original times verified, {earlier} earlier after correction")


if __name__ == "__main__":
    main()
